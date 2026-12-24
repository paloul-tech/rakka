//! A docker harness for the live etcd tests.
//!
//! Each test starts its own etcd container, on a host port it picks itself so
//! that a `docker restart` keeps the address. Dropping the container removes
//! it, panics included. The tests run only with `RAKKA_ETCD_TEST_DOCKER=1`.
//! `RAKKA_ETCD_TEST_IMAGE` picks the image, `quay.io/coreos/etcd:v3.5.17` by
//! default.
#![allow(dead_code)]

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
    let output = Command::new("docker")
        .args(args)
        .output()
        .expect("docker runs");
    assert!(
        output.status.success(),
        "docker {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

/// One etcd container, removed when dropped.
pub struct EtcdContainer {
    name: String,
    port: u16,
    extra_args: Vec<String>,
}

impl EtcdContainer {
    /// Starts a single-member etcd with `extra_args` added to its flags, and
    /// waits until it serves.
    pub async fn start(extra_args: &[String]) -> EtcdContainer {
        let name = format!(
            "rakka-etcd-test-{}-{}",
            std::process::id(),
            NEXT_NAME.fetch_add(1, Ordering::Relaxed)
        );
        let container = EtcdContainer {
            name,
            port: free_port(),
            extra_args: extra_args.to_vec(),
        };
        container.run();
        container.wait_until_serving().await;
        container
    }

    fn run(&self) {
        let port = self.port.to_string();
        let publish = format!("127.0.0.1:{port}:2379");
        let advertise = format!("http://127.0.0.1:{port}");
        let image = image();
        let mut args = vec![
            "run",
            "-d",
            "--name",
            &self.name,
            "-p",
            &publish,
            &image,
            "/usr/local/bin/etcd",
            "--name",
            "m0",
            "--data-dir",
            "/etcd-data",
            "--listen-client-urls",
            "http://0.0.0.0:2379",
            "--advertise-client-urls",
            &advertise,
            "--listen-peer-urls",
            "http://0.0.0.0:2380",
            "--initial-advertise-peer-urls",
            "http://127.0.0.1:2380",
            "--initial-cluster",
            "m0=http://127.0.0.1:2380",
        ];
        args.extend(self.extra_args.iter().map(String::as_str));
        docker(&args);
    }

    /// The client endpoint.
    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// Restarts the container, keeping its data and address, and waits until
    /// it serves again.
    pub async fn restart(&self) {
        docker(&["restart", "-t", "1", &self.name]);
        self.wait_until_serving().await;
    }

    /// Replaces the container with a fresh, empty etcd on the same address:
    /// no data, no users, and authentication off.
    pub async fn replace_with_empty(&mut self) {
        docker(&["rm", "-f", &self.name]);
        self.run();
        self.wait_until_serving().await;
    }

    /// Waits until etcd answers a request: any answer but "unavailable".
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
        let options = ConnectOptions::default().with_connect_timeout(Duration::from_secs(1));
        let Ok(mut client) = Client::connect([self.endpoint()], Some(options)).await else {
            return false;
        };
        match client.status().await {
            Ok(_) => true,
            Err(etcd_client::Error::GRpcStatus(status)) => {
                i32::from(status.code()) != 14 // Unavailable
            }
            Err(_) => false,
        }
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
pub async fn enable_auth(container: &EtcdContainer) -> String {
    let root_password = format!("root-pass-{}", std::process::id());
    let mut client = Client::connect([container.endpoint()], None)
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
pub async fn root_client(container: &EtcdContainer, root_password: &str) -> Client {
    Client::connect(
        [container.endpoint()],
        Some(ConnectOptions::default().with_user("root", root_password)),
    )
    .await
    .expect("connect as root")
}

/// Adds `user` with `password`, and a role that reads and writes `prefix`
/// and nothing else.
pub async fn add_prefix_login(
    container: &EtcdContainer,
    root_password: &str,
    user: &str,
    password: &str,
    prefix: &str,
) {
    let mut root = root_client(container, root_password).await;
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

/// Every member key under `prefix`, read by an observer's client.
pub async fn member_count(observer: &mut Client, prefix: &str) -> usize {
    observer
        .get(prefix, Some(GetOptions::new().with_prefix()))
        .await
        .expect("observer ranges the prefix")
        .kvs()
        .len()
}
