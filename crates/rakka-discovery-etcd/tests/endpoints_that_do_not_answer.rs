//! `connect` against endpoints where no etcd answers, and settings it must
//! refuse before it talks to etcd (issues #318, #319). No etcd is needed.

use std::time::{Duration, Instant};

use rakka_cluster::{ClusterNode, NodeAddress, NodeId};
use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig};

/// An address where nothing listens, so a connection is refused at once.
fn closed_endpoint() -> String {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .expect("a free local port");
    format!("http://127.0.0.1:{port}")
}

fn node() -> ClusterNode {
    ClusterNode::new(
        NodeId::new("rakka-0", "uid-rakka-0"),
        NodeAddress::new("rakka-0.rakka.svc", 2552),
    )
}

/// Every endpoint refuses: `connect` fails in bounded time, with and without
/// a login. With a login it signs in at each endpoint in turn; without one it
/// connects lazily and its first call moves between them.
#[tokio::test]
async fn connect_tries_every_endpoint_and_fails_when_none_answers() {
    let endpoints = [closed_endpoint(), closed_endpoint(), closed_endpoint()];
    let plain =
        EtcdDiscoveryConfig::new(endpoints.clone()).with_call_timeout(Duration::from_secs(1));
    let with_login = plain.clone().with_login("env-a", "pass-a-111");
    for config in [plain, with_login] {
        let started = Instant::now();
        let outcome = tokio::time::timeout(Duration::from_secs(20), connect(config, &node()))
            .await
            .expect("connect gave up in bounded time");
        assert!(outcome.is_err(), "connect succeeded with no etcd");
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}

/// Every endpoint is checked at `connect`, not only the ones a failover
/// reaches: a malformed one later in the list is refused at once, by name.
#[tokio::test]
async fn a_malformed_endpoint_later_in_the_list_is_refused_at_connect() {
    let config = EtcdDiscoveryConfig::new([closed_endpoint(), "http://bad host:2379".to_string()])
        .with_call_timeout(Duration::from_secs(1));
    let error = connect(config, &node())
        .await
        .expect_err("a malformed endpoint");
    let shown = error.to_string();
    assert!(
        shown.contains("connect failed") && shown.contains("http://bad host:2379"),
        "{shown}"
    );
}

/// No endpoints at all is refused with a plain reason.
#[tokio::test]
async fn connect_with_no_endpoints_says_so() {
    let error = connect(EtcdDiscoveryConfig::new(Vec::<String>::new()), &node())
        .await
        .expect_err("no endpoints");
    assert!(error.to_string().contains("no etcd endpoints"), "{error}");
}

/// A call timeout of zero would fail every call, so `connect` refuses it.
#[tokio::test]
async fn a_zero_call_timeout_is_refused() {
    let error = connect(
        EtcdDiscoveryConfig::new([closed_endpoint()]).with_call_timeout(Duration::ZERO),
        &node(),
    )
    .await
    .expect_err("zero call timeout");
    assert!(error.to_string().contains("call timeout"), "{error}");
}
