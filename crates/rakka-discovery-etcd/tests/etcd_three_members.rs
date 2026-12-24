//! Live test: a three-member etcd, and a client moving to another member
//! (issue #306).
//!
//! It starts its own three etcd containers with docker. Skipped unless
//! `RAKKA_ETCD_TEST_DOCKER=1`; `RAKKA_ETCD_TEST_IMAGE` picks the image:
//!
//! ```sh
//! RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test etcd_three_members -- --nocapture
//! RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 \
//!   cargo test -p rakka-discovery-etcd --test etcd_three_members -- --nocapture
//! ```

mod common;

use std::time::{Duration, Instant};

use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig};

use common::{
    add_prefix_login, docker_gate, enable_auth, member_present, node, root_client_at,
    unique_prefix, EtcdCluster,
};

/// etcd assigns a simple token through raft, so every member knows it: when
/// the member a node talks to stops, the node carries on through another one
/// with the same token, and needs no new sign-in.
#[tokio::test]
async fn a_node_keeps_its_token_when_its_etcd_member_stops() {
    if !docker_gate() {
        return;
    }
    let cluster = EtcdCluster::start().await;
    let root_password = enable_auth(&cluster).await;
    let prefix = unique_prefix("members");
    add_prefix_login(&cluster, &root_password, "env-a", "pass-a-111", &prefix).await;
    let local = node("rakka-0");
    let (_view, mut session) = connect(
        EtcdDiscoveryConfig::new([cluster.endpoint(0), cluster.endpoint(1)])
            .with_prefix(prefix.clone())
            .with_lease_ttl_seconds(10)
            .with_login("env-a", "pass-a-111"),
        &local,
    )
    .await
    .expect("the node connects to members 0 and 1");
    session
        .refresh()
        .await
        .expect("refresh with both members up");

    cluster.stop_member(0);
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Err(error) = session.refresh().await {
        assert!(
            Instant::now() < deadline,
            "refresh never succeeded through member 1: {error}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let mut observer = root_client_at(&cluster, vec![cluster.endpoint(2)], &root_password).await;
    assert!(member_present(&mut observer, &prefix, &local).await);
    assert_eq!(session.sign_ins(), 0, "member 1 knew the token");
}
