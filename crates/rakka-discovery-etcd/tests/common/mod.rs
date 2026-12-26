//! A docker harness for the live etcd tests.
//!
//! Each test starts its own etcd container, on a host port it picks itself so
//! that a `docker restart` keeps the address. Dropping the container removes
//! it, panics included. The tests run only with `RAKKA_ETCD_TEST_DOCKER=1`.
//! `RAKKA_ETCD_TEST_IMAGE` picks the image, `quay.io/coreos/etcd:v3.5.17` by
//! default.
#![allow(dead_code)]

pub mod relay;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use etcd_client::{Client, ConnectOptions, GetOptions, Permission};
use rakka_cluster::{ClusterNode, NodeAddress, NodeId};

const DEFAULT_IMAGE: &str = "quay.io/coreos/etcd:v3.5.17";
/// How long a container gets to start serving.
const READY_WITHIN: Duration = Duration::from_secs(30);

static NEXT_NAME: AtomicUsize = AtomicUsize::new(0);

/// True when the live tests may run; otherwise prints the skip line.
pub fn docker_gate() -> bool {
    let enabled = std::env::var("RAKKA_ETCD_TEST_DOCKER").is_ok_and(|value| value == "1");
    if !enabled {
        eprintln!("skipping: set RAKKA_ETCD_TEST_DOCKER=1 to run this test");
    }
    enabled
}

/// The etcd image the tests run.
pub fn image() -> String {
    std::env::var("RAKKA_ETCD_TEST_IMAGE").unwrap_or_else(|_| DEFAULT_IMAGE.to_string())
}

/// A cluster node for the tests.
pub fn node(logical: &str) -> ClusterNode {
    ClusterNode::new(
        NodeId::new(logical, format!("uid-{logical}")),
        NodeAddress::new(format!("{logical}.rakka.svc"), 2552),
    )
}

/// A prefix no other test or run shares.
pub fn unique_prefix(tag: &str) -> String {
    format!(
        "/rakka-test/{}-{}-{}/",
        tag,
        std::process::id(),
        NEXT_NAME.fetch_add(1, Ordering::Relaxed)
    )
}

/// A host port nothing listens on right now.
pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .expect("a free local port")
}

fn docker(args: &[&str]) -> String {
    try_docker(args).unwrap_or_else(|error| panic!("docker {} failed: {error}", args.join(" ")))
}

fn try_docker(args: &[&str]) -> Result<String, String> {
    let output = Command::new("docker")
        .args(args)
        .output()
        .expect("docker runs");
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).to_string())
    }
}

/// Runs `docker run` for container `name` on a free host port and returns the
/// port. Another test or program can take a port between `free_port` and
/// docker's bind, so a port docker finds taken is replaced and the run tried
/// again.
fn run_on_a_free_port(name: &str, args_for: impl Fn(u16) -> Vec<String>) -> u16 {
    const TRIES: usize = 5;
    for _ in 0..TRIES {
        let port = free_port();
        let args = args_for(port);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        match try_docker(&args) {
            Ok(_) => return port,
            Err(error)
                if error.contains("address already in use")
                    || error.contains("port is already allocated") =>
            {
                // docker leaves the container created but not started.
                let _ = Command::new("docker").args(["rm", "-f", name]).output();
            }
            Err(error) => panic!("docker {} failed: {error}", args.join(" ")),
        }
    }
    panic!("no free host port for {name} after {TRIES} tries");
}

/// An etcd the tests talk to: one container or a cluster.
pub trait EtcdUnderTest {
    /// Its client endpoints.
    fn endpoints(&self) -> Vec<String>;

    /// Connect options for a client with no login.
    fn options(&self) -> ConnectOptions {
        ConnectOptions::default()
    }
}

/// A directory of files a container mounts, removed when dropped.
pub struct TestDir {
    path: PathBuf,
}

impl TestDir {
    /// Creates an empty directory under the system temp dir.
    pub fn new(tag: &str) -> TestDir {
        let path = std::env::temp_dir().join(format!(
            "rakka-etcd-test-{tag}-{}-{}",
            std::process::id(),
            NEXT_NAME.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).expect("create the test dir");
        TestDir { path }
    }

    /// Writes `contents` to `name` in the directory.
    pub fn write(&self, name: &str, contents: &[u8]) {
        std::fs::write(self.path.join(name), contents).expect("write a test file");
    }

    /// The directory's path.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Writes an ES256 key pair as `jwt.key` and `jwt.pub`, and returns the
/// flag that makes etcd sign JWT tokens with it, mounted at `/keys`.
pub fn jwt_keys(dir: &TestDir, ttl: &str) -> String {
    // ES256 needs P-256; rcgen's default key is P-384.
    let key =
        rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("generate a P-256 key");
    dir.write("jwt.key", key.serialize_pem().as_bytes());
    dir.write("jwt.pub", key.public_key_pem().as_bytes());
    format!(
        "--auth-token=jwt,pub-key=/keys/jwt.pub,priv-key=/keys/jwt.key,sign-method=ES256,ttl={ttl}"
    )
}

/// A CA, a server certificate for `127.0.0.1` and `localhost`, and client
/// certificates on demand, all P-256.
#[cfg(feature = "tls")]
pub struct TestCertificates {
    /// The CA certificate, PEM.
    pub ca_pem: Vec<u8>,
    /// The server certificate, PEM.
    pub server_cert_pem: Vec<u8>,
    /// The server's private key, PEM.
    pub server_key_pem: Vec<u8>,
    ca_params: rcgen::CertificateParams,
    ca_key: rcgen::KeyPair,
}

#[cfg(feature = "tls")]
impl TestCertificates {
    /// Generates the CA and the server certificate.
    pub fn new() -> TestCertificates {
        use rcgen::{
            BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
            KeyUsagePurpose,
        };
        let ca_key = p256_key();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("CA params");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "rakka etcd test CA");
        ca_params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign the CA");

        let server_key = p256_key();
        let mut server_params =
            CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()])
                .expect("server params");
        server_params
            .distinguished_name
            .push(DnType::CommonName, "etcd");
        server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let issuer = Issuer::from_params(&ca_params, &ca_key);
        let server_cert = server_params
            .signed_by(&server_key, &issuer)
            .expect("sign the server certificate");
        TestCertificates {
            ca_pem: ca_cert.pem().into_bytes(),
            server_cert_pem: server_cert.pem().into_bytes(),
            server_key_pem: server_key.serialize_pem().into_bytes(),
            ca_params,
            ca_key,
        }
    }

    /// A client certificate and key whose common name is `common_name`.
    pub fn client_identity(&self, common_name: &str) -> (Vec<u8>, Vec<u8>) {
        use rcgen::{CertificateParams, DnType, ExtendedKeyUsagePurpose, Issuer};
        let key = p256_key();
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("client params");
        params
            .distinguished_name
            .push(DnType::CommonName, common_name);
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let issuer = Issuer::from_params(&self.ca_params, &self.ca_key);
        let cert = params
            .signed_by(&key, &issuer)
            .expect("sign the client certificate");
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    }
}

#[cfg(feature = "tls")]
fn p256_key() -> rcgen::KeyPair {
    rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("generate a P-256 key")
}

/// One etcd container, removed when dropped.
pub struct EtcdContainer {
    name: String,
    port: u16,
    extra_args: Vec<String>,
    mount: Option<(PathBuf, String)>,
    scheme: &'static str,
    #[cfg(feature = "tls")]
    client_tls: Option<etcd_client::TlsOptions>,
    _files: Option<TestDir>,
}

impl EtcdContainer {
    /// Starts a single-member etcd with `extra_args` added to its flags, and
    /// waits until it serves.
    pub async fn start(extra_args: &[String]) -> EtcdContainer {
        Self::start_with_mount(extra_args, None).await
    }

    /// Starts etcd as [`start`](Self::start) does, with `dir` mounted
    /// read-only at `at` inside the container.
    pub async fn start_with_mount(
        extra_args: &[String],
        mount: Option<(&TestDir, &str)>,
    ) -> EtcdContainer {
        let name = format!(
            "rakka-etcd-test-{}-{}",
            std::process::id(),
            NEXT_NAME.fetch_add(1, Ordering::Relaxed)
        );
        let mut container = EtcdContainer {
            name,
            port: 0,
            extra_args: extra_args.to_vec(),
            mount: mount.map(|(dir, at)| (dir.path().to_path_buf(), at.to_string())),
            scheme: "http",
            #[cfg(feature = "tls")]
            client_tls: None,
            _files: None,
        };
        container.port = run_on_a_free_port(&container.name, |port| container.run_args(port));
        container.wait_until_serving().await;
        container
    }

    /// Starts a single-member etcd serving TLS with `certs`. With
    /// `client_cert_auth`, etcd requires a client certificate and takes its
    /// common name as the user when a request carries no token; the harness's
    /// own clients then present one for `root`.
    #[cfg(feature = "tls")]
    pub async fn start_tls(certs: &TestCertificates, client_cert_auth: bool) -> EtcdContainer {
        let files = TestDir::new("tls");
        files.write("ca.crt", &certs.ca_pem);
        files.write("server.crt", &certs.server_cert_pem);
        files.write("server.key", &certs.server_key_pem);
        let mut extra_args = vec![
            "--cert-file=/certs/server.crt".to_string(),
            "--key-file=/certs/server.key".to_string(),
        ];
        let mut client_tls = etcd_client::TlsOptions::new()
            .ca_certificate(etcd_client::Certificate::from_pem(&certs.ca_pem));
        if client_cert_auth {
            // A client CA alone already makes etcd require a client
            // certificate ("certificate required"), so it comes only here.
            extra_args.push("--trusted-ca-file=/certs/ca.crt".to_string());
            extra_args.push("--client-cert-auth".to_string());
            let (cert, key) = certs.client_identity("root");
            client_tls = client_tls.identity(etcd_client::Identity::from_pem(cert, key));
        }
        let mut container = EtcdContainer {
            name: format!(
                "rakka-etcd-test-{}-{}",
                std::process::id(),
                NEXT_NAME.fetch_add(1, Ordering::Relaxed)
            ),
            port: 0,
            extra_args,
            mount: Some((files.path().to_path_buf(), "/certs".to_string())),
            scheme: "https",
            client_tls: Some(client_tls),
            _files: Some(files),
        };
        container.port = run_on_a_free_port(&container.name, |port| container.run_args(port));
        container.wait_until_serving().await;
        container
    }

    /// The `docker run` arguments for this container on host `port`.
    fn run_args(&self, port: u16) -> Vec<String> {
        let publish = format!("127.0.0.1:{port}:2379");
        let listen = format!("{}://0.0.0.0:2379", self.scheme);
        let advertise = format!("{}://127.0.0.1:{port}", self.scheme);
        let image = image();
        let volume = self
            .mount
            .as_ref()
            .map(|(dir, at)| format!("{}:{at}:ro", dir.display()));
        let mut args = vec!["run", "-d", "--name", &self.name, "-p", &publish];
        if let Some(volume) = &volume {
            args.extend(["-v", volume.as_str()]);
        }
        args.extend([
            image.as_str(),
            "/usr/local/bin/etcd",
            "--name",
            "m0",
            "--data-dir",
            "/etcd-data",
            "--listen-client-urls",
            &listen,
            "--advertise-client-urls",
            &advertise,
            "--listen-peer-urls",
            "http://0.0.0.0:2380",
            "--initial-advertise-peer-urls",
            "http://127.0.0.1:2380",
            "--initial-cluster",
            "m0=http://127.0.0.1:2380",
        ]);
        args.extend(self.extra_args.iter().map(String::as_str));
        args.into_iter().map(str::to_string).collect()
    }

    /// The client address on the host, for a relay in front of it.
    pub fn address(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::from(([127, 0, 0, 1], self.port))
    }

    /// The client endpoint.
    pub fn endpoint(&self) -> String {
        format!("{}://127.0.0.1:{}", self.scheme, self.port)
    }

    /// Restarts the container, keeping its data and address, and waits until
    /// it serves again.
    pub async fn restart(&self) {
        docker(&["restart", "-t", "1", &self.name]);
        self.wait_until_serving().await;
    }

    /// Stops the container; [`start_again`](Self::start_again) brings it
    /// back with its data.
    pub fn stop(&self) {
        docker(&["stop", "-t", "1", &self.name]);
    }

    /// Starts the stopped container again and waits until it serves.
    pub async fn start_again(&self) {
        docker(&["start", &self.name]);
        self.wait_until_serving().await;
    }

    /// Replaces the container with a fresh, empty etcd on the same address:
    /// no data, no users, and authentication off.
    pub async fn replace_with_empty(&mut self) {
        docker(&["rm", "-f", &self.name]);
        let args = self.run_args(self.port);
        docker(&args.iter().map(String::as_str).collect::<Vec<_>>());
        self.wait_until_serving().await;
    }

    /// Waits until etcd itself answers a request.
    pub async fn wait_until_serving(&self) {
        let deadline = Instant::now() + READY_WITHIN;
        loop {
            if self.answers().await {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "etcd in {} did not serve within {READY_WITHIN:?}",
                self.name
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    async fn answers(&self) -> bool {
        answers(self.endpoint(), self.options()).await
    }
}

/// Whether etcd at `endpoint` itself answers a request.
async fn answers(endpoint: String, options: ConnectOptions) -> bool {
    let options = options.with_connect_timeout(Duration::from_secs(1));
    let Ok(mut client) = Client::connect([endpoint], Some(options)).await else {
        return false;
    };
    // tonic reports a refused or reset connection as a status too (code
    // Unknown, "transport error"): only an answer etcd wrote counts, and
    // etcd's own refusals start "etcdserver:".
    match client.status().await {
        Ok(_) => true,
        Err(etcd_client::Error::GRpcStatus(status)) => status.message().starts_with("etcdserver:"),
        Err(_) => false,
    }
}

impl EtcdUnderTest for EtcdContainer {
    fn endpoints(&self) -> Vec<String> {
        vec![self.endpoint()]
    }

    fn options(&self) -> ConnectOptions {
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.client_tls {
            return ConnectOptions::default().with_tls(tls.clone());
        }
        ConnectOptions::default()
    }
}

impl Drop for EtcdContainer {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.name])
            .output();
    }
}

/// Adds root, grants it the root role, turns authentication on, and returns
/// root's password.
pub async fn enable_auth(etcd: &impl EtcdUnderTest) -> String {
    let root_password = format!("root-pass-{}", std::process::id());
    let mut client = Client::connect(etcd.endpoints(), Some(etcd.options()))
        .await
        .expect("connect before auth");
    client
        .user_add("root", root_password.clone(), None)
        .await
        .expect("add root");
    client
        .user_grant_role("root", "root")
        .await
        .expect("grant root");
    client.auth_enable().await.expect("enable auth");
    root_password
}

/// A client signed in as root.
pub async fn root_client(etcd: &impl EtcdUnderTest, root_password: &str) -> Client {
    root_client_at(etcd, etcd.endpoints(), root_password).await
}

/// A client signed in as root that talks only to `endpoints`.
pub async fn root_client_at(
    etcd: &impl EtcdUnderTest,
    endpoints: Vec<String>,
    root_password: &str,
) -> Client {
    Client::connect(
        endpoints,
        Some(etcd.options().with_user("root", root_password)),
    )
    .await
    .expect("connect as root")
}

/// Adds `user` with `password`, and a role that reads and writes `prefix`
/// and nothing else.
pub async fn add_prefix_login(
    etcd: &impl EtcdUnderTest,
    root_password: &str,
    user: &str,
    password: &str,
    prefix: &str,
) {
    let mut root = root_client(etcd, root_password).await;
    let role = format!("{user}-role");
    root.role_add(role.clone()).await.expect("add role");
    root.role_grant_permission(role.clone(), Permission::read_write(prefix).with_prefix())
        .await
        .expect("grant the prefix");
    root.user_add(user, password, None).await.expect("add user");
    root.user_grant_role(user, role).await.expect("grant role");
}

/// Whether `node`'s member key is in etcd under `prefix`, read by an
/// observer's client.
pub async fn member_present(observer: &mut Client, prefix: &str, node: &ClusterNode) -> bool {
    let key = format!("{prefix}{}", node.id());
    observer
        .get(key, None)
        .await
        .expect("observer reads the member key")
        .count()
        > 0
}

/// Whether `node`'s member key is in etcd, read by a root client signed in
/// just now: a client kept from before a restart or an auth change would be
/// refused itself.
pub async fn member_present_now(
    etcd: &impl EtcdUnderTest,
    root_password: &str,
    prefix: &str,
    node: &ClusterNode,
) -> bool {
    let mut observer = root_client(etcd, root_password).await;
    member_present(&mut observer, prefix, node).await
}

/// Every member key under `prefix`, read by an observer's client.
pub async fn member_count(observer: &mut Client, prefix: &str) -> usize {
    observer
        .get(prefix, Some(GetOptions::new().with_prefix()))
        .await
        .expect("observer ranges the prefix")
        .kvs()
        .len()
}

/// Three etcd members on their own docker network, each with its own host
/// client port. Dropping it removes the members and the network.
pub struct EtcdCluster {
    network: String,
    members: Vec<(String, u16)>,
}

impl EtcdCluster {
    /// Starts three members and waits until each serves.
    pub async fn start() -> EtcdCluster {
        let base = format!(
            "rakka-etcd-test-{}-{}",
            std::process::id(),
            NEXT_NAME.fetch_add(1, Ordering::Relaxed)
        );
        let network = format!("{base}-net");
        docker(&["network", "create", &network]);
        let names: Vec<String> = (0..3).map(|index| format!("{base}-m{index}")).collect();
        let initial_cluster = names
            .iter()
            .enumerate()
            .map(|(index, name)| format!("m{index}=http://{name}:2380"))
            .collect::<Vec<_>>()
            .join(",");
        let mut cluster = EtcdCluster {
            network,
            members: Vec::new(),
        };
        let image = image();
        for (index, name) in names.into_iter().enumerate() {
            // Listed before it runs, so dropping the cluster removes it
            // whatever happens to the run.
            cluster.members.push((name.clone(), 0));
            let port = run_on_a_free_port(&name, |port| {
                [
                    "run",
                    "-d",
                    "--name",
                    &name,
                    "--network",
                    &cluster.network,
                    "-p",
                    &format!("127.0.0.1:{port}:2379"),
                    &image,
                    "/usr/local/bin/etcd",
                    "--name",
                    &format!("m{index}"),
                    "--data-dir",
                    "/etcd-data",
                    "--listen-client-urls",
                    "http://0.0.0.0:2379",
                    "--advertise-client-urls",
                    &format!("http://127.0.0.1:{port}"),
                    "--listen-peer-urls",
                    "http://0.0.0.0:2380",
                    "--initial-advertise-peer-urls",
                    &format!("http://{name}:2380"),
                    "--initial-cluster",
                    &initial_cluster,
                    "--initial-cluster-state",
                    "new",
                    "--initial-cluster-token",
                    &cluster.network,
                ]
                .map(str::to_string)
                .to_vec()
            });
            if let Some(member) = cluster.members.last_mut() {
                member.1 = port;
            }
        }
        for index in 0..cluster.members.len() {
            cluster.wait_until_member_serves(index).await;
        }
        cluster
    }

    /// Waits until member `index` itself answers a request.
    async fn wait_until_member_serves(&self, index: usize) {
        let endpoint = self.endpoint(index);
        let deadline = Instant::now() + READY_WITHIN;
        while !answers(endpoint.clone(), ConnectOptions::default()).await {
            assert!(
                Instant::now() < deadline,
                "member {endpoint} did not serve within {READY_WITHIN:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Starts member `index` again, on its old address, and waits until it
    /// serves.
    pub async fn start_member(&self, index: usize) {
        docker(&["start", &self.members[index].0]);
        self.wait_until_member_serves(index).await;
    }

    /// The client endpoint of member `index`.
    pub fn endpoint(&self, index: usize) -> String {
        format!("http://127.0.0.1:{}", self.members[index].1)
    }

    /// Stops member `index`; the other two keep a quorum.
    pub fn stop_member(&self, index: usize) {
        docker(&["stop", "-t", "1", &self.members[index].0]);
    }

    /// The index of the member that leads the raft group now. With auth on,
    /// etcd 3.6 answers a status request only from a signed-in user, so pass
    /// root's password; with auth off, pass `None`.
    pub async fn leader(&self, root_password: Option<&str>) -> usize {
        let deadline = Instant::now() + READY_WITHIN;
        loop {
            for index in 0..self.members.len() {
                let options = root_password
                    .map(|password| ConnectOptions::default().with_user("root", password));
                let Ok(mut client) = Client::connect([self.endpoint(index)], options).await else {
                    continue;
                };
                if let Ok(status) = client.status().await {
                    let me = status.header().map(|header| header.member_id());
                    if me == Some(status.leader()) {
                        return index;
                    }
                }
            }
            assert!(Instant::now() < deadline, "no member leads");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Freezes member `index`: connections to it still open, but it answers
    /// nothing, like a hung process.
    pub fn pause_member(&self, index: usize) {
        docker(&["pause", &self.members[index].0]);
    }

    /// Thaws member `index` and waits until it serves.
    pub async fn unpause_member(&self, index: usize) {
        docker(&["unpause", &self.members[index].0]);
        self.wait_until_member_serves(index).await;
    }
}

impl EtcdUnderTest for EtcdCluster {
    fn endpoints(&self) -> Vec<String> {
        (0..self.members.len())
            .map(|index| self.endpoint(index))
            .collect()
    }
}

impl Drop for EtcdCluster {
    fn drop(&mut self) {
        for (name, _) in &self.members {
            // A frozen member is thawed first, so removing it cannot stall.
            let _ = Command::new("docker").args(["unpause", name]).output();
            let _ = Command::new("docker").args(["rm", "-f", name]).output();
        }
        let _ = Command::new("docker")
            .args(["network", "rm", &self.network])
            .output();
    }
}
