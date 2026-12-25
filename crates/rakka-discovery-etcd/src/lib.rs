#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! etcd-backed external-arbiter discovery for Rakka clusters.
//!
//! This adapter promotes dynamic, autoscaling-friendly cluster membership to a
//! supported provider. Each node registers itself in etcd under a leased key
//! (`<prefix><node-id>`) and keeps the lease alive; peers are learned by ranging
//! the prefix. A scaled-in or crashed node's key disappears when its lease lapses
//! (or is revoked on graceful shutdown), so membership grows and shrinks at
//! runtime with no configured replica count.
//!
//! etcd is the strongly-consistent **membership arbiter**: every node converges on
//! the same up-set, which — with `DeterministicModuloShardAllocationStrategy` —
//! yields the same shard ownership without any internal consensus. See
//! `docs/rakka-cluster-coordination-strategy.md` and
//! `docs/rakka-v1-reliability-boundaries.md`.
//!
//! # Shape
//!
//! [`connect`] returns a cache-backed [`EtcdDiscovery`] (a synchronous
//! [`DiscoveryProvider`] that reads the latest snapshot) and an
//! [`EtcdDiscoverySession`] that performs the async I/O. Drive the session with
//! [`EtcdDiscoverySession::run`], or call [`EtcdDiscoverySession::refresh`]
//! yourself; feed the provider into the cluster runtime's discovery polling as
//! usual.
//!
//! # Login and TLS
//!
//! [`EtcdDiscoveryConfig::with_login`] signs in with a username and password,
//! so the node can use a login whose role reaches only its own prefix. With the
//! `tls` feature, `EtcdDiscoveryConfig::with_tls` connects over TLS
//! (`https://` endpoints) with a CA certificate and, optionally, a client
//! certificate and key. Neither the password nor the client key is ever
//! printed by `Debug`, and no getter returns them.
//!
//! When etcd stops accepting the session's token, a session with a login signs
//! in again and retries that call once. etcd refuses a token after it restarts,
//! when a simple token's TTL passes unused, and when a JWT expires or the auth
//! store changes. A failed sign-in, or a second failure, is returned, and the
//! next [`EtcdDiscoverySession::refresh`] tries again.
//! [`EtcdDiscoverySession::sign_ins`] counts the sign-ins. A changed password
//! needs a new [`connect`]. `docs/rakka-cluster-coordination-strategy.md`
//! gives what each case does, as the live tests found it.
//!
//! [`EtcdDiscoverySession::leave`] revokes the lease so peers drop this node
//! immediately — the **actuator** for peer-reachability self-fencing
//! (`rakka_cluster::SelfFenceDetector` decides; this revokes).

use std::sync::{Arc, RwLock};
use std::time::Duration;

use etcd_client::{Client, ConnectOptions, GetOptions, PutOptions};
use rakka_cluster::{
    ClusterError, ClusterNode, ClusterResult, DiscoveryProvider, DiscoverySnapshot,
};
use tokio::sync::Notify;

/// Provider label used in snapshots and diagnostics.
const PROVIDER: &str = "etcd";

type MemberCache = Arc<RwLock<Vec<ClusterNode>>>;

/// Runs one etcd call on a `SignedInClient`. When etcd refuses the token and a
/// login is configured, signs in again and runs the call once more; a failed
/// sign-in, or a second failure, is the result.
///
/// A macro rather than a method that takes a closure: an async closure over
/// `&mut Client` gives futures the compiler cannot prove `Send`, and a
/// discovery loop runs `refresh` in a spawned task.
macro_rules! signed_in {
    ($etcd:expr, |$client:ident| $call:expr) => {{
        let etcd: &mut SignedInClient = $etcd;
        let first = {
            let $client = &mut etcd.client;
            $call.await
        };
        match first {
            Err(error) => match etcd.sign_in_after(error).await {
                Ok(()) => {
                    let $client = &mut etcd.client;
                    $call.await
                }
                Err(error) => Err(error),
            },
            done => done,
        }
    }};
}

/// Configuration for [`connect`].
///
/// Its `Debug` output shows the username but never the password, and never a
/// TLS client key.
#[derive(Clone)]
pub struct EtcdDiscoveryConfig {
    endpoints: Vec<String>,
    prefix: String,
    lease_ttl_seconds: i64,
    provider_name: String,
    login: Option<EtcdLogin>,
    #[cfg(feature = "tls")]
    tls: Option<EtcdTls>,
}

/// A username and password for etcd's authentication.
#[derive(Clone)]
struct EtcdLogin {
    username: String,
    password: String,
}

impl std::fmt::Debug for EtcdLogin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdLogin")
            .field("username", &self.username)
            .field("password", &Redacted)
            .finish()
    }
}

/// Prints `<redacted>` in place of a secret.
struct Redacted;

impl std::fmt::Debug for Redacted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

impl std::fmt::Debug for EtcdDiscoveryConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = f.debug_struct("EtcdDiscoveryConfig");
        out.field("endpoints", &self.endpoints)
            .field("prefix", &self.prefix)
            .field("lease_ttl_seconds", &self.lease_ttl_seconds)
            .field("provider_name", &self.provider_name)
            .field("login", &self.login);
        #[cfg(feature = "tls")]
        out.field("tls", &self.tls);
        out.finish()
    }
}

/// TLS settings for [`EtcdDiscoveryConfig::with_tls`]: the CA certificate that
/// signs etcd's server certificate and, optionally, a client certificate and
/// key.
///
/// With a client certificate and etcd's `--client-cert-auth`, etcd can take
/// the certificate's common name as the user, so no password is needed. Its
/// `Debug` output shows the PEM sizes and never the key.
#[cfg(feature = "tls")]
#[derive(Clone)]
pub struct EtcdTls {
    ca_certificate_pem: Vec<u8>,
    client_identity: Option<(Vec<u8>, Vec<u8>)>,
    domain_name: Option<String>,
}

#[cfg(feature = "tls")]
impl EtcdTls {
    /// Creates TLS settings that trust the CA certificate given as PEM.
    #[must_use]
    pub fn new(ca_certificate_pem: impl Into<Vec<u8>>) -> Self {
        Self {
            ca_certificate_pem: ca_certificate_pem.into(),
            client_identity: None,
            domain_name: None,
        }
    }

    /// Presents a client certificate and its private key, both PEM.
    #[must_use]
    pub fn with_client_identity(
        mut self,
        certificate_pem: impl Into<Vec<u8>>,
        key_pem: impl Into<Vec<u8>>,
    ) -> Self {
        self.client_identity = Some((certificate_pem.into(), key_pem.into()));
        self
    }

    /// Checks the server certificate against this name instead of the
    /// endpoint's host.
    #[must_use]
    pub fn with_domain_name(mut self, name: impl Into<String>) -> Self {
        self.domain_name = Some(name.into());
        self
    }

    fn options(&self) -> etcd_client::TlsOptions {
        let mut options = etcd_client::TlsOptions::new()
            .ca_certificate(etcd_client::Certificate::from_pem(&self.ca_certificate_pem));
        if let Some((certificate, key)) = &self.client_identity {
            options = options.identity(etcd_client::Identity::from_pem(certificate, key));
        }
        if let Some(name) = &self.domain_name {
            options = options.domain_name(name.clone());
        }
        options
    }
}

/// Prints a PEM's size, not its content.
#[cfg(feature = "tls")]
struct PemSize(usize);

#[cfg(feature = "tls")]
impl std::fmt::Debug for PemSize {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "<{} bytes>", self.0)
    }
}

#[cfg(feature = "tls")]
impl std::fmt::Debug for EtcdTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        struct Identity<'a>(&'a [u8]);
        impl std::fmt::Debug for Identity<'_> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct("ClientIdentity")
                    .field("certificate", &PemSize(self.0.len()))
                    .field("key", &Redacted)
                    .finish()
            }
        }
        f.debug_struct("EtcdTls")
            .field("ca_certificate", &PemSize(self.ca_certificate_pem.len()))
            .field(
                "client_identity",
                &self
                    .client_identity
                    .as_ref()
                    .map(|(certificate, _)| Identity(certificate)),
            )
            .field("domain_name", &self.domain_name)
            .finish()
    }
}

impl EtcdDiscoveryConfig {
    /// Default key prefix members register under.
    pub const DEFAULT_PREFIX: &'static str = "/rakka/members/";
    /// Default lease TTL (seconds) for a member registration.
    pub const DEFAULT_LEASE_TTL_SECONDS: i64 = 10;

    /// Creates a configuration from one or more etcd endpoints.
    #[must_use]
    pub fn new(endpoints: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            endpoints: endpoints.into_iter().map(Into::into).collect(),
            prefix: Self::DEFAULT_PREFIX.to_string(),
            lease_ttl_seconds: Self::DEFAULT_LEASE_TTL_SECONDS,
            provider_name: PROVIDER.to_string(),
            login: None,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// Signs in to etcd with this username and password.
    ///
    /// The session signs in again by itself when etcd stops accepting its
    /// token. A changed password needs a new [`connect`].
    #[must_use]
    pub fn with_login(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.login = Some(EtcdLogin {
            username: username.into(),
            password: password.into(),
        });
        self
    }

    /// Connects over TLS with these settings. The endpoints must be
    /// `https://`.
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn with_tls(mut self, tls: EtcdTls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Sets the key prefix members register under (must be cluster-unique).
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// Sets the member-registration lease TTL in seconds.
    #[must_use]
    pub const fn with_lease_ttl_seconds(mut self, lease_ttl_seconds: i64) -> Self {
        self.lease_ttl_seconds = lease_ttl_seconds;
        self
    }

    /// Renames the provider for diagnostics (the snapshot's provider label).
    #[must_use]
    pub fn with_provider_name(mut self, provider_name: impl Into<String>) -> Self {
        self.provider_name = provider_name.into();
        self
    }

    /// Configured etcd endpoints.
    #[must_use]
    pub fn endpoints(&self) -> &[String] {
        &self.endpoints
    }

    /// Key prefix members register under.
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Member-registration lease TTL in seconds.
    #[must_use]
    pub const fn lease_ttl_seconds(&self) -> i64 {
        self.lease_ttl_seconds
    }

    /// Provider label used in snapshots.
    #[must_use]
    pub fn provider_name(&self) -> &str {
        &self.provider_name
    }

    /// The username this configuration signs in with, if any. The password
    /// has no getter.
    #[must_use]
    pub fn login_username(&self) -> Option<&str> {
        self.login.as_ref().map(|login| login.username.as_str())
    }

    /// etcd-client's connect options. They print the password through their
    /// own `Debug`, so they are built here and never stored or printed.
    fn connect_options(&self) -> Option<ConnectOptions> {
        let mut options = None;
        if let Some(login) = &self.login {
            options = Some(
                ConnectOptions::default().with_user(login.username.clone(), login.password.clone()),
            );
        }
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            options = Some(options.unwrap_or_default().with_tls(tls.options()));
        }
        options
    }
}

/// Cache-backed [`DiscoveryProvider`] reading the latest etcd membership snapshot.
///
/// Cloneable and cheap to read; the backing snapshot is refreshed by the paired
/// [`EtcdDiscoverySession`]. `discover` never performs I/O.
#[derive(Clone)]
pub struct EtcdDiscovery {
    provider_name: Arc<str>,
    cache: MemberCache,
}

impl EtcdDiscovery {
    fn from_parts(provider_name: &str, cache: MemberCache) -> Self {
        Self {
            provider_name: Arc::from(provider_name),
            cache,
        }
    }

    /// Returns the most recently observed members without performing I/O.
    #[must_use]
    pub fn cached_members(&self) -> Vec<ClusterNode> {
        self.cache
            .read()
            .map(|members| members.clone())
            .unwrap_or_default()
    }
}

impl std::fmt::Debug for EtcdDiscovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdDiscovery")
            .field("provider_name", &self.provider_name)
            .finish_non_exhaustive()
    }
}

impl DiscoveryProvider for EtcdDiscovery {
    fn provider_name(&self) -> &str {
        &self.provider_name
    }

    fn discover(&self, observed_at_millis: u64) -> ClusterResult<DiscoverySnapshot> {
        let members = self
            .cache
            .read()
            .map_err(|error| discovery_error(format!("membership cache poisoned: {error}")))?
            .clone();
        Ok(DiscoverySnapshot::new(
            self.provider_name.to_string(),
            observed_at_millis,
            members,
        ))
    }
}

/// Async driver that registers this node, keeps its lease alive, and refreshes
/// the membership snapshot read by [`EtcdDiscovery`].
pub struct EtcdDiscoverySession {
    etcd: SignedInClient,
    lease_id: i64,
    key: String,
    value: Vec<u8>,
    prefix: String,
    lease_ttl_seconds: i64,
    cache: MemberCache,
}

impl EtcdDiscoverySession {
    /// How many times this session has signed in again since [`connect`].
    #[must_use]
    pub fn sign_ins(&self) -> u64 {
        self.etcd.sign_ins
    }

    /// Renews the lease and refreshes the cached membership snapshot.
    pub async fn refresh(&mut self) -> ClusterResult<()> {
        self.renew_lease().await?;
        let members = range_members(&mut self.etcd, &self.prefix).await?;
        *self
            .cache
            .write()
            .map_err(|error| discovery_error(format!("membership cache poisoned: {error}")))? =
            members;
        Ok(())
    }

    /// Revokes this node's lease so peers drop it immediately.
    ///
    /// This is the actuator for peer-reachability self-fencing and for graceful
    /// shutdown. After leaving, the session should be dropped.
    pub async fn leave(&mut self) -> ClusterResult<()> {
        let lease_id = self.lease_id;
        signed_in!(&mut self.etcd, |client| client.lease_revoke(lease_id))
            .map_err(|error| discovery_error(format!("lease revoke failed: {error}")))?;
        Ok(())
    }

    /// Runs the discovery loop until `shutdown` is signalled, refreshing every
    /// `poll_interval`, then revokes the lease.
    ///
    /// Transient refresh errors are tolerated (the snapshot stays last-known until
    /// the next tick); call [`refresh`](Self::refresh) directly if you need error
    /// visibility.
    pub async fn run(mut self, poll_interval: Duration, shutdown: Arc<Notify>) {
        let mut interval = tokio::time::interval(poll_interval);
        loop {
            tokio::select! {
                () = shutdown.notified() => {
                    let _ = self.leave().await;
                    break;
                }
                _ = interval.tick() => {
                    let _ = self.refresh().await;
                }
            }
        }
    }

    async fn renew_lease(&mut self) -> ClusterResult<()> {
        // Try a keepalive first; if the lease has lapsed, grant a new one and
        // re-register so this node stays in membership.
        let lease_id = self.lease_id;
        let kept = signed_in!(&mut self.etcd, |client| keep_alive_once(client, lease_id));
        if kept.is_ok() {
            return Ok(());
        }
        let ttl = self.lease_ttl_seconds;
        let grant = signed_in!(&mut self.etcd, |client| client.lease_grant(ttl, None))
            .map_err(|error| discovery_error(format!("lease grant failed: {error}")))?;
        register(&mut self.etcd, &self.key, &self.value, grant.id())
            .await
            .map_err(|error| discovery_error(format!("member re-register failed: {error}")))?;
        // Adopt the new lease only once the member key is on it. After a
        // failed put the session stays on the old lease: if that lease still
        // lives the key is on it, and if not, the next keepalive is refused
        // and the grant and put run again. The unused lease expires.
        self.lease_id = grant.id();
        Ok(())
    }
}

impl std::fmt::Debug for EtcdDiscoverySession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdDiscoverySession")
            .field("key", &self.key)
            .field("lease_id", &self.lease_id)
            .field("sign_ins", &self.etcd.sign_ins)
            .finish_non_exhaustive()
    }
}

/// Connects to etcd, registers `local_node` under a fresh lease, reads the first
/// membership snapshot, and returns the provider plus its async session.
pub async fn connect(
    config: EtcdDiscoveryConfig,
    local_node: &ClusterNode,
) -> ClusterResult<(EtcdDiscovery, EtcdDiscoverySession)> {
    let client = Client::connect(&config.endpoints, config.connect_options())
        .await
        .map_err(|error| discovery_error(format!("connect failed: {error}")))?;
    let mut etcd = SignedInClient {
        client,
        has_login: config.login.is_some(),
        sign_ins: 0,
    };
    let ttl = config.lease_ttl_seconds;
    let grant = signed_in!(&mut etcd, |client| client.lease_grant(ttl, None))
        .map_err(|error| discovery_error(format!("lease grant failed: {error}")))?;
    let lease_id = grant.id();
    let key = member_key(&config.prefix, local_node);
    let value = serde_json::to_vec(local_node)
        .map_err(|error| discovery_error(format!("encode member failed: {error}")))?;
    register(&mut etcd, &key, &value, lease_id)
        .await
        .map_err(|error| discovery_error(format!("member register failed: {error}")))?;

    let members = range_members(&mut etcd, &config.prefix).await?;
    let cache: MemberCache = Arc::new(RwLock::new(members));
    let discovery = EtcdDiscovery::from_parts(&config.provider_name, cache.clone());
    let session = EtcdDiscoverySession {
        etcd,
        lease_id,
        key,
        value,
        prefix: config.prefix,
        lease_ttl_seconds: config.lease_ttl_seconds,
        cache,
    };
    Ok((discovery, session))
}

/// An etcd client that signs in again, once, when etcd refuses its token.
struct SignedInClient {
    client: Client,
    /// Only a client with a login can sign in again.
    has_login: bool,
    /// How many times this client has signed in again.
    sign_ins: u64,
}

impl SignedInClient {
    /// Takes a failed call's error. If etcd refused the token and a login is
    /// configured, signs in again and returns `Ok`, so the caller runs the call
    /// once more (`signed_in!` does). Otherwise returns the error.
    async fn sign_in_after(&mut self, error: etcd_client::Error) -> Result<(), etcd_client::Error> {
        if !(self.has_login && needs_sign_in(&error)) {
            return Err(error);
        }
        self.client.refresh_token().await?;
        self.sign_ins += 1;
        Ok(())
    }
}

/// Sends one keepalive for the lease and reads etcd's answer.
async fn keep_alive_once(client: &mut Client, lease_id: i64) -> Result<(), etcd_client::Error> {
    let (mut keeper, _stream) = client.lease_keep_alive(lease_id).await?;
    keeper.keep_alive().await
}

/// Whether etcd refused the call because it no longer accepts the token, so
/// signing in again could make it succeed.
fn needs_sign_in(error: &etcd_client::Error) -> bool {
    match error {
        etcd_client::Error::GRpcStatus(status) => {
            refusal_needs_sign_in(i32::from(status.code()), status.message())
        }
        _ => false,
    }
}

/// The refusals etcd's own Go client signs in again for (`shouldRefreshToken`
/// in `clientv3`): an invalid or expired token, a token older than the auth
/// store's revision, and a request that arrived with no user.
fn refusal_needs_sign_in(code: i32, message: &str) -> bool {
    const UNAUTHENTICATED: i32 = 16;
    const INVALID_ARGUMENT: i32 = 3;
    code == UNAUTHENTICATED
        || message == "etcdserver: invalid auth token"
        || (code == INVALID_ARGUMENT
            && matches!(
                message,
                "etcdserver: revision of auth store is old" | "etcdserver: user name is empty"
            ))
}

/// Writes the member key under the lease.
async fn register(
    etcd: &mut SignedInClient,
    key: &str,
    value: &[u8],
    lease_id: i64,
) -> Result<(), etcd_client::Error> {
    signed_in!(etcd, |client| client.put(
        key,
        value,
        Some(PutOptions::new().with_lease(lease_id))
    ))
    .map(|_| ())
}

async fn range_members(etcd: &mut SignedInClient, prefix: &str) -> ClusterResult<Vec<ClusterNode>> {
    let response = signed_in!(etcd, |client| client
        .get(prefix, Some(GetOptions::new().with_prefix())))
    .map_err(|error| discovery_error(format!("range members failed: {error}")))?;
    Ok(response
        .kvs()
        .iter()
        .filter_map(|kv| decode_member(kv.value()))
        .collect())
}

fn decode_member(value: &[u8]) -> Option<ClusterNode> {
    serde_json::from_slice(value).ok()
}

fn member_key(prefix: &str, local_node: &ClusterNode) -> String {
    format!("{prefix}{}", local_node.id())
}

fn discovery_error(message: String) -> ClusterError {
    ClusterError::Discovery {
        provider: PROVIDER.to_string(),
        message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rakka_cluster::{ClusterNode, NodeAddress, NodeId};

    fn node(logical: &str) -> ClusterNode {
        ClusterNode::new(
            NodeId::new(logical, format!("uid-{logical}")),
            NodeAddress::new(format!("{logical}.rakka.svc"), 2552),
        )
    }

    #[test]
    fn provider_reads_cached_snapshot() {
        let cache: MemberCache = Arc::new(RwLock::new(vec![node("a"), node("b")]));
        let discovery = EtcdDiscovery::from_parts("etcd", cache.clone());

        assert_eq!(discovery.provider_name(), "etcd");
        let snapshot = discovery.discover(42).unwrap();
        assert_eq!(snapshot.provider(), "etcd");
        assert_eq!(snapshot.observed_at_millis(), 42);
        assert_eq!(snapshot.nodes().len(), 2);

        // The provider tracks later refreshes through the shared cache.
        *cache.write().unwrap() = vec![node("a")];
        assert_eq!(discovery.discover(43).unwrap().nodes().len(), 1);
    }

    #[test]
    fn member_value_round_trips_through_etcd_encoding() {
        let original = node("rakka-0");
        let encoded = serde_json::to_vec(&original).unwrap();
        let decoded = decode_member(&encoded).expect("valid member value decodes");
        assert_eq!(decoded.id(), original.id());
        // Non-member bytes are ignored rather than failing the whole range.
        assert!(decode_member(b"not json").is_none());
    }

    #[test]
    fn debug_never_shows_the_password() {
        let config =
            EtcdDiscoveryConfig::new(["http://127.0.0.1:2379"]).with_login("env-a", "s3cret-pass");
        for printed in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(printed.contains("env-a"), "{printed}");
            assert!(printed.contains("<redacted>"), "{printed}");
            assert!(!printed.contains("s3cret-pass"), "{printed}");
        }
    }

    #[test]
    fn the_username_is_readable_and_a_clone_keeps_the_login() {
        let config = EtcdDiscoveryConfig::new(["http://127.0.0.1:2379"]);
        assert_eq!(config.login_username(), None);
        let config = config.with_login("env-a", "s3cret-pass");
        assert_eq!(config.clone().login_username(), Some("env-a"));
    }

    #[cfg(feature = "tls")]
    #[test]
    fn debug_never_shows_the_client_key() {
        let tls = EtcdTls::new(b"CA-PEM".to_vec())
            .with_client_identity(b"CERT-PEM".to_vec(), b"KEY-MATERIAL-XYZ".to_vec())
            .with_domain_name("etcd.local");
        let config = EtcdDiscoveryConfig::new(["https://127.0.0.1:2379"]).with_tls(tls.clone());
        for printed in [format!("{tls:?}"), format!("{config:#?}")] {
            assert!(printed.contains("<redacted>"), "{printed}");
            assert!(!printed.contains("KEY-MATERIAL-XYZ"), "{printed}");
        }
    }

    #[test]
    fn signs_in_again_only_for_the_refusals_etcd_names() {
        assert!(refusal_needs_sign_in(16, "etcdserver: invalid auth token"));
        assert!(refusal_needs_sign_in(16, "anything"));
        assert!(refusal_needs_sign_in(2, "etcdserver: invalid auth token"));
        assert!(refusal_needs_sign_in(
            3,
            "etcdserver: revision of auth store is old"
        ));
        assert!(refusal_needs_sign_in(3, "etcdserver: user name is empty"));
        assert!(!refusal_needs_sign_in(
            3,
            "etcdserver: authentication failed, invalid user ID or password"
        ));
        assert!(!refusal_needs_sign_in(7, "etcdserver: permission denied"));
        assert!(!refusal_needs_sign_in(14, "transport error"));
    }

    #[test]
    fn member_key_is_prefixed_node_id() {
        let key = member_key("/rakka/members/", &node("rakka-7"));
        assert!(key.starts_with("/rakka/members/"));
        assert!(key.contains("rakka-7"));
    }
}
