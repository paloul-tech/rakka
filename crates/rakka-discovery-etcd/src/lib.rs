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
//! in again and retries that call, once per call. etcd refuses a token after it restarts,
//! when a simple token's TTL passes unused, and when a JWT expires or the auth
//! store changes. A failed sign-in, or a second failure, is returned, and the
//! next [`EtcdDiscoverySession::refresh`] tries again.
//! [`EtcdDiscoverySession::sign_ins`] counts the sign-ins. A changed password
//! needs a new [`connect`]. `docs/rakka-cluster-coordination-strategy.md`
//! gives what each case does, as the live tests found it.
//!
//! # The member key
//!
//! [`EtcdDiscoverySession::refresh`] answers `Ok(())` only when the member read
//! it just made found this node's key under the session's lease with the
//! session's value, or after it wrote the key back. Something may delete the
//! key, or a put from a `refresh` its caller cut short may land late and move
//! the key to a lease nobody renews; the next `refresh` puts it back, and
//! [`EtcdDiscoverySession::re_registrations`] counts every re-write. Deleting a
//! running node's key therefore does not keep it out: stop it, or call
//! [`EtcdDiscoverySession::leave`] and stop refreshing, since a `refresh`
//! after `leave` registers the node again.
//!
//! # Several endpoints
//!
//! A session talks to one etcd member at a time, starting with the first
//! listed endpoint that answers. A call whose member refuses or breaks the
//! connection, answers that etcd is unavailable, or runs past
//! [`EtcdDiscoveryConfig::with_call_timeout`] (default 2 seconds) reconnects
//! to the next endpoint, signing in there with a login, and runs again: at
//! most two rounds over the endpoints. A call the caller dropped, as with
//! `tokio::time::timeout` around `refresh`, makes the next call reconnect
//! before it starts. [`EtcdDiscoverySession::endpoint`] names the member in
//! use, and [`EtcdDiscoverySession::reconnects`] counts the reconnects. Every
//! call runs under a tokio timer, so the runtime needs its time driver.
//! `docs/rakka-cluster-coordination-strategy.md` gives how long a call can
//! take, and how to set the call timeout against a bound around `refresh`.
//!
//! [`EtcdDiscoverySession::leave`] revokes the lease so peers drop this node
//! immediately — the **actuator** for peer-reachability self-fencing
//! (`rakka_cluster::SelfFenceDetector` decides; this revokes).

use std::future::Future;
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

/// Runs one etcd call on an `EtcdConnection`, under its call timeout.
///
/// When etcd refuses the token and a login is configured, signs in again and
/// runs the call once more. When the member cannot answer (a refused or broken
/// connection, the call timeout, or etcd saying it is unavailable), reconnects
/// to the next endpoint and runs the call again; a call goes round the
/// endpoints at most [`ROUNDS`] times. The last error is the result.
///
/// A macro rather than a method that takes a closure: an async closure over
/// `&mut Client` gives futures the compiler cannot prove `Send`, and a
/// discovery loop runs `refresh` in a spawned task.
macro_rules! call_etcd {
    ($etcd:expr, |$client:ident| $call:expr) => {{
        let etcd: &mut EtcdConnection = $etcd;
        let mut attempt = CallAttempt::default();
        etcd.begin_call(&mut attempt).await;
        let outcome = loop {
            let timeout = etcd.call_timeout;
            let outcome = {
                let $client = &mut etcd.client;
                within(timeout, $call).await
            };
            match outcome {
                Ok(value) => break Ok(value),
                Err(error) => {
                    if let Err(error) = etcd.recover(error, &mut attempt).await {
                        break Err(error);
                    }
                }
            }
        };
        etcd.call_in_flight = false;
        outcome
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
    call_timeout: Duration,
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
            .field("login", &self.login)
            .field("call_timeout", &self.call_timeout);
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

    /// Refuses PEM settings etcd-client would take and fail on only at the
    /// handshake, or with no reason. Names the setting, never its bytes.
    fn check(&self) -> Result<(), &'static str> {
        if !holds_pem(&self.ca_certificate_pem, "CERTIFICATE") {
            return Err("the TLS CA certificate holds no PEM certificate");
        }
        if let Some((certificate, key)) = &self.client_identity {
            if !holds_pem(certificate, "CERTIFICATE") {
                return Err("the TLS client certificate holds no PEM certificate");
            }
            if !holds_pem(key, "PRIVATE KEY") {
                return Err("the TLS client key holds no PEM private key");
            }
        }
        Ok(())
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
    /// Default bound on each etcd call, and on each connect to a member with
    /// its sign-in: etcdctl's dial timeout. A healthy member answers in
    /// milliseconds. With the default 10-second lease and `refresh` called
    /// every few seconds, a call that waits on a hung member gives up, moves
    /// and renews inside one refresh.
    pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(2);

    /// Creates a configuration from one or more etcd endpoints.
    #[must_use]
    pub fn new(endpoints: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            endpoints: endpoints.into_iter().map(Into::into).collect(),
            prefix: Self::DEFAULT_PREFIX.to_string(),
            lease_ttl_seconds: Self::DEFAULT_LEASE_TTL_SECONDS,
            provider_name: PROVIDER.to_string(),
            login: None,
            call_timeout: Self::DEFAULT_CALL_TIMEOUT,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// Bounds each etcd call, including signing in and connecting to a
    /// member. A call that gets no answer in time counts as a member that
    /// cannot answer: the session moves to the next endpoint and runs the call
    /// again there. It must be more than zero. Default
    /// [`DEFAULT_CALL_TIMEOUT`](Self::DEFAULT_CALL_TIMEOUT).
    #[must_use]
    pub const fn with_call_timeout(mut self, call_timeout: Duration) -> Self {
        self.call_timeout = call_timeout;
        self
    }

    /// The bound on each etcd call.
    #[must_use]
    pub const fn call_timeout(&self) -> Duration {
        self.call_timeout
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
        let options = self.connect_options_without_login();
        match &self.login {
            Some(login) => Some(
                options
                    .unwrap_or_default()
                    .with_user(login.username.clone(), login.password.clone()),
            ),
            None => options,
        }
    }

    /// The connect options with no login. etcd-client signs in while it
    /// connects only when given a user, so with these it does no I/O.
    fn connect_options_without_login(&self) -> Option<ConnectOptions> {
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            return Some(ConnectOptions::default().with_tls(tls.options()));
        }
        None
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
    etcd: EtcdConnection,
    lease_id: i64,
    key: String,
    value: Vec<u8>,
    prefix: String,
    lease_ttl_seconds: i64,
    cache: MemberCache,
    re_registrations: u64,
}

impl EtcdDiscoverySession {
    /// How many times this session has signed in again since [`connect`].
    #[must_use]
    pub fn sign_ins(&self) -> u64 {
        self.etcd.sign_ins
    }

    /// How many times this session has reconnected since [`connect`]: to the
    /// next endpoint when a member could not answer or a call was cut short,
    /// or, with a single endpoint, to the same one. With a login, each
    /// reconnect signs in on the new connection.
    #[must_use]
    pub fn reconnects(&self) -> u64 {
        self.etcd.reconnects
    }

    /// How many times this session has written its member key again since
    /// [`connect`]: after its lease lapsed, or after a [`refresh`](Self::refresh)
    /// found the key missing, on another lease, or holding another value.
    #[must_use]
    pub fn re_registrations(&self) -> u64 {
        self.re_registrations
    }

    /// The endpoint this session talks to now.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        &self.etcd.config.endpoints[self.etcd.current]
    }

    /// Renews the lease and refreshes the cached membership snapshot.
    ///
    /// Answers `Ok(())` only when the member read it just made found this
    /// node's key under this session's lease with this session's value, or
    /// after it wrote the key back. A failed write is an error, and the cached
    /// snapshot stays as it was. The key goes missing when something deletes
    /// it, and moves to another lease when a put from a refresh its caller cut
    /// short lands late; each repair counts in
    /// [`re_registrations`](Self::re_registrations).
    pub async fn refresh(&mut self) -> ClusterResult<()> {
        self.renew_lease().await?;
        let read = range_members(&mut self.etcd, &self.prefix, &self.key).await?;
        let found = read
            .own
            .as_ref()
            .map(|(lease, value)| (*lease, value.as_slice()));
        if !key_is_ours(found, self.lease_id, &self.value) {
            register(&mut self.etcd, &self.key, &self.value, self.lease_id)
                .await
                .map_err(|error| discovery_error(format!("member re-register failed: {error}")))?;
            self.re_registrations += 1;
        }
        let members = read.members(decode_member(&self.value));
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
    /// shutdown. After leaving, the session should be dropped. A lease etcd
    /// no longer has counts as left: its member key went with it.
    pub async fn leave(&mut self) -> ClusterResult<()> {
        let lease_id = self.lease_id;
        match call_etcd!(&mut self.etcd, |client| client.lease_revoke(lease_id)) {
            Ok(_) => Ok(()),
            Err(error) if lease_already_gone(&error) => Ok(()),
            Err(error) => Err(discovery_error(format!("lease revoke failed: {error}"))),
        }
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
        match call_etcd!(&mut self.etcd, |client| keep_alive_once(client, lease_id)) {
            Ok(()) => return Ok(()),
            Err(error) if lease_lapsed(&error) => {}
            Err(error) => {
                return Err(discovery_error(format!("lease keepalive failed: {error}")));
            }
        }
        let ttl = self.lease_ttl_seconds;
        let grant = call_etcd!(&mut self.etcd, |client| client.lease_grant(ttl, None))
            .map_err(|error| discovery_error(format!("lease grant failed: {error}")))?;
        register(&mut self.etcd, &self.key, &self.value, grant.id())
            .await
            .map_err(|error| discovery_error(format!("member re-register failed: {error}")))?;
        self.re_registrations += 1;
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
            .field("endpoint", &self.endpoint())
            .field("sign_ins", &self.etcd.sign_ins)
            .field("reconnects", &self.etcd.reconnects)
            .field("re_registrations", &self.re_registrations)
            .finish_non_exhaustive()
    }
}

/// Connects to etcd, registers `local_node` under a fresh lease, reads the first
/// membership snapshot, and returns the provider plus its async session.
pub async fn connect(
    config: EtcdDiscoveryConfig,
    local_node: &ClusterNode,
) -> ClusterResult<(EtcdDiscovery, EtcdDiscoverySession)> {
    if config.call_timeout.is_zero() {
        return Err(discovery_error(
            "connect failed: the call timeout must be more than zero".to_string(),
        ));
    }
    #[cfg(feature = "tls")]
    if let Some(tls) = &config.tls {
        tls.check()
            .map_err(|reason| discovery_error(format!("connect failed: {reason}")))?;
    }
    // The session reaches the later endpoints only when an earlier one cannot
    // answer, so each is checked here, as etcd-client would have: a client for
    // it with no login does no I/O.
    for endpoint in &config.endpoints {
        within(
            config.call_timeout,
            Client::connect([endpoint.as_str()], config.connect_options_without_login()),
        )
        .await
        .map_err(|error| {
            discovery_error(format!(
                "connect failed: endpoint {endpoint}: {}",
                error_text(&error)
            ))
        })?;
    }
    let mut etcd = EtcdConnection::connect(config.clone())
        .await
        .map_err(|error| discovery_error(format!("connect failed: {}", error_text(&error))))?;
    let ttl = config.lease_ttl_seconds;
    let grant = call_etcd!(&mut etcd, |client| client.lease_grant(ttl, None))
        .map_err(|error| discovery_error(format!("lease grant failed: {error}")))?;
    let lease_id = grant.id();
    let key = member_key(&config.prefix, local_node);
    let value = serde_json::to_vec(local_node)
        .map_err(|error| discovery_error(format!("encode member failed: {error}")))?;
    register(&mut etcd, &key, &value, lease_id)
        .await
        .map_err(|error| discovery_error(format!("member register failed: {error}")))?;

    let read = range_members(&mut etcd, &config.prefix, &key).await?;
    let as_read = read
        .own
        .as_ref()
        .and_then(|(_, value)| decode_member(value));
    let members = read.members(as_read);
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
        re_registrations: 0,
    };
    Ok((discovery, session))
}

/// The session's link to etcd: one etcd-client `Client` for one endpoint at
/// a time. It signs in again when etcd refuses its token, and reconnects to
/// the next endpoint when the member cannot answer (`call_etcd!`).
struct EtcdConnection {
    /// Talks to `config.endpoints[current]` only.
    client: Client,
    /// The settings a reconnect builds its client from. Its `Debug` hides the
    /// password, and this type has no `Debug`.
    config: EtcdDiscoveryConfig,
    current: usize,
    /// The endpoint the next reconnect tries.
    cursor: usize,
    call_timeout: Duration,
    /// Only a client with a login can sign in again.
    has_login: bool,
    /// How many times this connection has signed in again after a refused
    /// token.
    sign_ins: u64,
    /// How many times it has reconnected.
    reconnects: u64,
    /// Set while a call runs. Still set when the next call begins, it means
    /// the last call was dropped partway, as by a caller's time budget.
    call_in_flight: bool,
}

/// How many times a call goes round the listed members before it gives up.
/// The pause comes once, where the first round ends; a third round would need
/// its own.
/// A member can be refused for a moment while etcd moves its leader ("leader
/// changed"), or hold requests while it elects one; a second round gets
/// through once that is over.
const ROUNDS: usize = 2;

/// The pause before a call's second round.
const PAUSE_BETWEEN_ROUNDS: Duration = Duration::from_millis(500);

/// What one call has spent of its retries.
#[derive(Default)]
struct CallAttempt {
    signed_in: bool,
    reconnects: usize,
}

impl EtcdConnection {
    /// Connects to the first endpoint, in the order given, that answers,
    /// going round them at most [`ROUNDS`] times. Without a login etcd-client
    /// connects lazily, so the first call is what shows a member cannot
    /// answer, and it reconnects then.
    async fn connect(config: EtcdDiscoveryConfig) -> Result<Self, etcd_client::Error> {
        let mut last = None;
        for round in 0..ROUNDS {
            if round > 0 && !config.endpoints.is_empty() {
                tokio::time::sleep(PAUSE_BETWEEN_ROUNDS).await;
            }
            for (index, endpoint) in config.endpoints.iter().enumerate() {
                match open(endpoint, &config).await {
                    Ok(client) => {
                        return Ok(Self {
                            client,
                            current: index,
                            cursor: (index + 1) % config.endpoints.len(),
                            call_timeout: config.call_timeout,
                            has_login: config.login.is_some(),
                            sign_ins: 0,
                            reconnects: 0,
                            call_in_flight: false,
                            config,
                        });
                    }
                    Err(error) if cannot_answer(&error) => last = Some(error),
                    Err(error) => return Err(error),
                }
            }
        }
        Err(last.unwrap_or_else(|| {
            etcd_client::Error::InvalidArgs("no etcd endpoints configured".to_string())
        }))
    }

    /// Starts a call. If the last call started on its member and never
    /// finished, that member may be hung, so this reconnects first. A false
    /// alarm moves the session to the next member unchecked.
    async fn begin_call(&mut self, attempt: &mut CallAttempt) {
        if self.call_in_flight {
            let _ = self.reconnect(attempt).await;
        }
        self.call_in_flight = true;
    }

    /// Takes a failed call's error and returns `Ok` when the call should run
    /// again: after signing in again on a refused token (once per call), or
    /// after reconnecting when the member cannot answer. Otherwise returns the
    /// error to report.
    async fn recover(
        &mut self,
        error: etcd_client::Error,
        attempt: &mut CallAttempt,
    ) -> Result<(), etcd_client::Error> {
        let error = if self.has_login && !attempt.signed_in && needs_sign_in(&error) {
            attempt.signed_in = true;
            match within(self.call_timeout, self.client.refresh_token()).await {
                Ok(()) => {
                    self.sign_ins += 1;
                    return Ok(());
                }
                Err(sign_in_error) => sign_in_error,
            }
        } else {
            error
        };
        if !cannot_answer(&error) {
            return Err(error);
        }
        match self.reconnect(attempt).await {
            Ok(()) => {
                // A call now running on a member it has just connected to is
                // no evidence against that member if it is dropped; only a
                // call that started on a member and never finished is.
                self.call_in_flight = false;
                Ok(())
            }
            Err(None) => Err(error),
            Err(Some(reconnect_error)) => Err(reconnect_error),
        }
    }

    /// Reconnects to the next endpoint that answers, the current one last
    /// in each round. A call gets [`ROUNDS`] rounds, one try per endpoint in
    /// each, with a pause between them. `Err(None)` means none was left to
    /// try.
    async fn reconnect(
        &mut self,
        attempt: &mut CallAttempt,
    ) -> Result<(), Option<etcd_client::Error>> {
        let mut last = None;
        let endpoints = self.config.endpoints.len();
        while attempt.reconnects < ROUNDS * endpoints {
            if attempt.reconnects == endpoints {
                tokio::time::sleep(PAUSE_BETWEEN_ROUNDS).await;
            }
            attempt.reconnects += 1;
            let index = self.cursor;
            // Moved before awaiting, so a reconnect cut short still moves on.
            self.cursor = (index + 1) % self.config.endpoints.len();
            match open(&self.config.endpoints[index], &self.config).await {
                Ok(client) => {
                    self.client = client;
                    self.current = index;
                    self.reconnects += 1;
                    return Ok(());
                }
                Err(error) if cannot_answer(&error) => last = Some(error),
                Err(error) => return Err(Some(error)),
            }
        }
        Err(last)
    }
}

/// An etcd-client `Client` for one endpoint, within the call timeout. With a
/// login, etcd-client signs in while it connects.
async fn open(endpoint: &str, config: &EtcdDiscoveryConfig) -> Result<Client, etcd_client::Error> {
    within(
        config.call_timeout,
        Client::connect([endpoint], config.connect_options()),
    )
    .await
}

/// Runs an etcd call, or fails it as timed out after `timeout`.
async fn within<T>(
    timeout: Duration,
    call: impl Future<Output = Result<T, etcd_client::Error>>,
) -> Result<T, etcd_client::Error> {
    tokio::time::timeout(timeout, call)
        .await
        .unwrap_or_else(|_| {
            Err(etcd_client::Error::IoError(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("etcd gave no answer within {timeout:?}"),
            )))
        })
}

/// Renews the lease once. etcd-client sends a keepalive and reads etcd's
/// answer; an answer with no time left is "lease not found".
async fn keep_alive_once(client: &mut Client, lease_id: i64) -> Result<(), etcd_client::Error> {
    client.lease_keep_alive(lease_id).await.map(|_| ())
}

/// Whether the keepalive found the lease gone, so a new one is needed.
/// etcd-client raises this error kind, "lease not found", for an answer with
/// no time left; its only other source on this path is a send on a channel
/// whose receiver it still holds. The kind is matched, not the message, so a
/// reworded message cannot stop the session granting a new lease.
fn lease_lapsed(error: &etcd_client::Error) -> bool {
    matches!(error, etcd_client::Error::LeaseKeepAliveError(_))
}

/// Whether a revoke found the lease already gone.
fn lease_already_gone(error: &etcd_client::Error) -> bool {
    matches!(
        error,
        etcd_client::Error::GRpcStatus(status)
            if status.message() == "etcdserver: requested lease not found"
    )
}

/// Whether the member could not answer the call, so another member might.
fn cannot_answer(error: &etcd_client::Error) -> bool {
    match error {
        etcd_client::Error::GRpcStatus(status) => {
            member_cannot_answer(i32::from(status.code()), status.message())
        }
        etcd_client::Error::IoError(error) => error.kind() == std::io::ErrorKind::TimedOut,
        _ => false,
    }
}

/// The gRPC answers that mean this member could not handle the call: a
/// refused or broken connection (Unavailable, or Unknown from the transport),
/// a deadline, and etcd's own Unavailable ("no leader", "request timed out",
/// "leader changed"). An Unknown that etcd wrote ("etcdserver: ...") is an
/// answer another member would give too. Code Internal (an HTTP/2 reset) and
/// ResourceExhausted do not move either: the call fails, and if the member is
/// gone, the next one meets a refused connection.
fn member_cannot_answer(code: i32, message: &str) -> bool {
    const CANCELLED: i32 = 1;
    const UNKNOWN: i32 = 2;
    const DEADLINE_EXCEEDED: i32 = 4;
    const UNAVAILABLE: i32 = 14;
    match code {
        CANCELLED | DEADLINE_EXCEEDED | UNAVAILABLE => true,
        UNKNOWN => !message.starts_with("etcdserver:"),
        _ => false,
    }
}

/// An error's message, and for a transport error (whose message names only
/// its kind) each cause it carries. tonic's causes name what was wrong, never
/// a key's bytes.
fn error_text(error: &etcd_client::Error) -> String {
    let mut text = error.to_string();
    if let etcd_client::Error::TransportError(transport) = error {
        let mut cause = std::error::Error::source(transport);
        while let Some(reason) = cause {
            text.push_str(": ");
            text.push_str(&reason.to_string());
            cause = reason.source();
        }
    }
    text
}

/// Whether `bytes` hold a PEM block whose label ends with `label`, such as
/// `CERTIFICATE` or `PRIVATE KEY` (`EC PRIVATE KEY` too).
#[cfg(feature = "tls")]
fn holds_pem(bytes: &[u8], label: &str) -> bool {
    String::from_utf8_lossy(bytes).lines().any(|line| {
        line.trim()
            .strip_prefix("-----BEGIN ")
            .and_then(|rest| rest.strip_suffix("-----"))
            .is_some_and(|found| found.ends_with(label))
    })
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
    etcd: &mut EtcdConnection,
    key: &str,
    value: &[u8],
    lease_id: i64,
) -> Result<(), etcd_client::Error> {
    call_etcd!(etcd, |client| client.put(
        key,
        value,
        Some(PutOptions::new().with_lease(lease_id))
    ))
    .map(|_| ())
}

/// One range read of the member prefix.
struct MemberRead {
    /// The members decoded from every key but this node's, in key order.
    peers: Vec<ClusterNode>,
    /// How many of `peers` sort before this node's key.
    own_position: usize,
    /// This node's own key as etcd holds it: its lease and its value.
    own: Option<(i64, Vec<u8>)>,
}

impl MemberRead {
    /// The member list, with `own` at its key's place.
    fn members(mut self, own: Option<ClusterNode>) -> Vec<ClusterNode> {
        if let Some(own) = own {
            self.peers.insert(self.own_position, own);
        }
        self.peers
    }
}

async fn range_members(
    etcd: &mut EtcdConnection,
    prefix: &str,
    own_key: &str,
) -> ClusterResult<MemberRead> {
    let response = call_etcd!(etcd, |client| client
        .get(prefix, Some(GetOptions::new().with_prefix())))
    .map_err(|error| discovery_error(format!("range members failed: {error}")))?;
    let own_key = own_key.as_bytes();
    let mut read = MemberRead {
        peers: Vec::new(),
        own_position: 0,
        own: None,
    };
    for kv in response.kvs() {
        if kv.key() == own_key {
            read.own = Some((kv.lease(), kv.value().to_vec()));
        } else if let Some(member) = decode_member(kv.value()) {
            if kv.key() < own_key {
                read.own_position += 1;
            }
            read.peers.push(member);
        }
    }
    Ok(read)
}

/// Whether this node's key, as a member read found it, is the one this
/// session would write: under its lease, with its value.
fn key_is_ours(found: Option<(i64, &[u8])>, lease_id: i64, value: &[u8]) -> bool {
    found.is_some_and(|(lease, bytes)| lease == lease_id && bytes == value)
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
        for printed in [
            format!("{tls:?}"),
            format!("{tls:#?}"),
            format!("{config:?}"),
            format!("{config:#?}"),
        ] {
            assert!(printed.contains("<redacted>"), "{printed}");
            assert!(!printed.contains("KEY-MATERIAL-XYZ"), "{printed}");
        }
    }

    fn timed_out() -> etcd_client::Error {
        etcd_client::Error::IoError(std::io::Error::new(std::io::ErrorKind::TimedOut, "test"))
    }

    /// Two endpoints where nothing listens. With no login, etcd-client builds
    /// a connection lazily, so connecting and moving between them do no I/O.
    async fn two_lazy_members() -> EtcdConnection {
        EtcdConnection::connect(EtcdDiscoveryConfig::new([
            "http://127.0.0.1:1",
            "http://127.0.0.1:2",
        ]))
        .await
        .expect("a lazy connection")
    }

    #[tokio::test]
    async fn a_call_dropped_on_the_member_it_started_on_moves_the_next_call() {
        let mut etcd = two_lazy_members().await;
        etcd.begin_call(&mut CallAttempt::default()).await;
        // Dropped here, waiting on member 0.
        etcd.begin_call(&mut CallAttempt::default()).await;
        assert_eq!((etcd.current, etcd.reconnects), (1, 1));
    }

    #[tokio::test]
    async fn a_call_dropped_after_it_moved_does_not_blame_the_new_member() {
        let mut etcd = two_lazy_members().await;
        let mut attempt = CallAttempt::default();
        etcd.begin_call(&mut attempt).await;
        etcd.recover(timed_out(), &mut attempt)
            .await
            .expect("moved to member 1");
        assert_eq!((etcd.current, etcd.reconnects), (1, 1));
        // Dropped here, on member 1, which the call has just connected to.
        etcd.begin_call(&mut CallAttempt::default()).await;
        assert_eq!(
            (etcd.current, etcd.reconnects),
            (1, 1),
            "the next call left the member the last one moved to"
        );
    }

    #[test]
    fn any_keepalive_error_of_its_own_kind_means_the_lease_is_gone() {
        // etcd-client raises it for an answer with no time left; a reworded
        // message in a patch release must not stop the session granting.
        for message in ["lease not found", "lease expired"] {
            let error = etcd_client::Error::LeaseKeepAliveError(message.to_string());
            assert!(lease_lapsed(&error), "{message}");
        }
        assert!(!lease_lapsed(&timed_out()));
        assert!(!lease_lapsed(&etcd_client::Error::WatchError(
            "failed to create lease keeper".to_string()
        )));
    }

    #[test]
    fn moves_to_another_member_only_when_this_one_cannot_answer() {
        // A refused connection, and etcd's "no leader", "request timed out"
        // and "leader changed", all come as Unavailable.
        assert!(member_cannot_answer(14, "tcp connect error"));
        assert!(member_cannot_answer(14, "etcdserver: no leader"));
        assert!(member_cannot_answer(14, "etcdserver: request timed out"));
        // A broken pipe on the old connection after a restart.
        assert!(member_cannot_answer(2, "transport error"));
        assert!(member_cannot_answer(4, "deadline exceeded"));
        assert!(member_cannot_answer(1, "Timeout expired"));
        // etcd answered: another member would answer the same.
        assert!(!member_cannot_answer(2, "etcdserver: something unknown"));
        assert!(!member_cannot_answer(16, "etcdserver: invalid auth token"));
        assert!(!member_cannot_answer(7, "etcdserver: permission denied"));
        assert!(!member_cannot_answer(
            3,
            "etcdserver: authentication failed, invalid user ID or password"
        ));
        assert!(!member_cannot_answer(
            5,
            "etcdserver: requested lease not found"
        ));
    }

    #[test]
    fn the_call_timeout_is_set_read_and_printed() {
        let config = EtcdDiscoveryConfig::new(["http://127.0.0.1:2379"]);
        assert_eq!(
            config.call_timeout(),
            EtcdDiscoveryConfig::DEFAULT_CALL_TIMEOUT
        );
        assert_eq!(
            EtcdDiscoveryConfig::DEFAULT_CALL_TIMEOUT,
            Duration::from_secs(2)
        );
        let config = config.with_call_timeout(Duration::from_millis(1500));
        assert_eq!(config.call_timeout(), Duration::from_millis(1500));
        assert!(format!("{config:?}").contains("call_timeout: 1.5s"));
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

    #[test]
    fn only_this_sessions_lease_and_value_count_as_registered() {
        let value = b"{\"me\":1}".as_slice();
        assert!(key_is_ours(Some((7, value)), 7, value));
        assert!(!key_is_ours(None, 7, value));
        assert!(!key_is_ours(Some((8, value)), 7, value));
        assert!(!key_is_ours(Some((7, b"{\"me\":2}".as_slice())), 7, value));
    }
}
