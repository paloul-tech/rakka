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

use std::time::Duration;

use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig, EtcdDiscoverySession};

use common::{
    add_prefix_login, docker_gate, enable_auth, member_present, node, root_client_at,
    unique_prefix, EtcdCluster,
};

/// Refreshes once a second, about a host's pace, for longer than the
/// lease's 10 seconds, and returns how many refreshes succeeded and failed.
async fn refresh_past_a_ttl(session: &mut EtcdDiscoverySession) -> (u32, u32) {
    let (mut succeeded, mut failed) = (0, 0);
    for _ in 0..15 {
        match session.refresh().await {
            Ok(()) => succeeded += 1,
            Err(_) => failed += 1,
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    (succeeded, failed)
}

/// A member of a three-member etcd stops while a node talks to it and one
/// other member.
///
/// etcd-client spreads calls over every endpoint it was given and keeps the
/// stopped member in the set, so some refreshes fail for as long as it is
/// down, and a new client's first call nearly always goes to it, so a second
/// node's `connect` fails too. etcd agrees simple tokens through raft, so the
/// token is good on every member: no call needs a sign-in. The node stays in
/// membership through the outage. When the member comes back, it has lost
/// its simple tokens: the node signs in once, the second node connects, and
/// the first is still a member.
#[tokio::test]
async fn a_node_keeps_its_token_when_its_etcd_member_stops() {
    if !docker_gate() {
        return;
    }
    let cluster = EtcdCluster::start().await;
    let root_password = enable_auth(&cluster).await;
    let prefix = unique_prefix("members");
    add_prefix_login(&cluster, &root_password, "env-a", "pass-a-111", &prefix).await;
    let config = EtcdDiscoveryConfig::new([cluster.endpoint(0), cluster.endpoint(1)])
        .with_prefix(prefix.clone())
        .with_lease_ttl_seconds(10)
        .with_login("env-a", "pass-a-111");
    let local = node("rakka-0");
    let (_view, mut session) = connect(config.clone(), &local)
        .await
        .expect("the node connects to members 0 and 1");
    session
        .refresh()
        .await
        .expect("refresh with both members up");
    let mut observer = root_client_at(&cluster, vec![cluster.endpoint(2)], &root_password).await;

    cluster.stop_member(0);
    let (succeeded, failed) = refresh_past_a_ttl(&mut session).await;
    eprintln!("member 0 down: {succeeded} refreshes succeeded, {failed} failed");
    assert!(succeeded > 0, "no refresh got through member 1");
    assert!(failed > 0, "no refresh was sent to the stopped member");
    assert!(
        member_present(&mut observer, &prefix, &local).await,
        "the node dropped out while member 0 was down"
    );
    assert_eq!(session.sign_ins(), 0, "member 1 knew the token");

    let mut refused = 0;
    for _ in 0..10 {
        if connect(config.clone(), &node("rakka-1")).await.is_err() {
            refused += 1;
        }
    }
    eprintln!("member 0 down: {refused} of 10 connects of a second node failed");
    assert!(refused > 0, "every new connect avoided the stopped member");

    cluster.start_member(0).await;
    let mut attempts = 0;
    let _second = loop {
        attempts += 1;
        match connect(config.clone(), &node("rakka-1")).await {
            Ok(connected) => break connected,
            Err(error) => {
                assert!(attempts < 30, "a second node never connected: {error}");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };
    eprintln!("member 0 back: a second node connected on attempt {attempts}");
    let (succeeded, failed) = refresh_past_a_ttl(&mut session).await;
    eprintln!(
        "member 0 back: {succeeded} refreshes succeeded, {failed} failed, sign-ins {}",
        session.sign_ins()
    );
    assert!(
        member_present(&mut observer, &prefix, &local).await,
        "the node is not a member after member 0 came back"
    );
    // A member keeps simple tokens in memory: the restarted one has lost the
    // node's token, refuses it once, and the new token is good everywhere.
    assert_eq!(
        session.sign_ins(),
        1,
        "one sign-in after member 0 restarted"
    );
}
