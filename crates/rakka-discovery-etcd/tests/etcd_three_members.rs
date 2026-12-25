//! Live tests: a three-member etcd, and a session moving to another member
//! when the one it talks to stops, hangs, or a call to it is cut short
//! (issues #306, #318).
//!
//! They start their own etcd containers with docker. Skipped unless
//! `RAKKA_ETCD_TEST_DOCKER=1`; `RAKKA_ETCD_TEST_IMAGE` picks the image:
//!
//! ```sh
//! RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test etcd_three_members -- --nocapture
//! RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 \
//!   cargo test -p rakka-discovery-etcd --test etcd_three_members -- --nocapture
//! ```

mod common;

use std::time::{Duration, Instant};

use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig, EtcdDiscoverySession};

use common::{
    add_prefix_login, docker_gate, enable_auth, member_present, node, root_client_at,
    unique_prefix, EtcdCluster,
};

/// Refreshes once a second, about a host's pace, for longer than the
/// lease's 10 seconds. Each refresh is bounded by 3 seconds, a host's
/// budget for one. Returns how many failed.
async fn refresh_past_a_ttl(session: &mut EtcdDiscoverySession) -> u32 {
    let mut failed = 0;
    for _ in 0..15 {
        match tokio::time::timeout(Duration::from_secs(3), session.refresh()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                eprintln!("refresh failed: {error}");
                failed += 1;
            }
            Err(_) => {
                eprintln!("refresh ran past 3 s");
                failed += 1;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    failed
}

/// Three members by role: the leader, a second member, and a third that only
/// observers use.
struct Roles {
    leader: usize,
    second: usize,
    third: usize,
}

async fn roles(cluster: &EtcdCluster, root_password: &str) -> Roles {
    let leader = cluster.leader(root_password).await;
    Roles {
        leader,
        second: (leader + 1) % 3,
        third: (leader + 2) % 3,
    }
}

/// The leader stops while a node talks to it.
///
/// The session talks to one member at a time. When it stops, the next call
/// moves to the next listed member, signs in there and runs again, so no
/// refresh fails, and a second node starting during the outage connects to
/// the member that answers. etcd hands leadership over as it stops, and on
/// 3.6 the sign-in on the next member can be refused with "leader changed"
/// while it does; the call's second round, after a pause, gets through.
/// When the stopped member is back the session stays where it is; when the
/// member it moved to stops in turn, it moves back.
#[tokio::test]
async fn a_node_moves_to_another_member_when_its_member_stops() {
    if !docker_gate() {
        return;
    }
    let cluster = EtcdCluster::start().await;
    let root_password = enable_auth(&cluster).await;
    let prefix = unique_prefix("members");
    add_prefix_login(&cluster, &root_password, "env-a", "pass-a-111", &prefix).await;
    let Roles {
        leader,
        second,
        third,
    } = roles(&cluster, &root_password).await;
    let config = EtcdDiscoveryConfig::new([cluster.endpoint(leader), cluster.endpoint(second)])
        .with_prefix(prefix.clone())
        .with_lease_ttl_seconds(10)
        .with_login("env-a", "pass-a-111");
    let local = node("rakka-0");
    let (_view, mut session) = connect(config.clone(), &local)
        .await
        .expect("the node connects");
    assert_eq!(
        session.endpoint(),
        cluster.endpoint(leader),
        "the first listed"
    );
    let mut observer =
        root_client_at(&cluster, vec![cluster.endpoint(third)], &root_password).await;

    cluster.stop_member(leader);
    let failed = refresh_past_a_ttl(&mut session).await;
    assert_eq!(failed, 0, "a refresh failed while the second member was up");
    assert_eq!(session.endpoint(), cluster.endpoint(second));
    let moved = session.reconnects();
    assert!(moved >= 1);
    assert_eq!(session.sign_ins(), 0, "no token was refused");
    assert!(
        member_present(&mut observer, &prefix, &local).await,
        "the node dropped out while the leader was down"
    );
    for attempt in 0..5 {
        let (_, second_node) = connect(config.clone(), &node(&format!("rakka-{}", attempt + 1)))
            .await
            .expect("a second node connects while the leader is down");
        assert_eq!(second_node.endpoint(), cluster.endpoint(second));
    }

    cluster.start_member(leader).await;
    let failed = refresh_past_a_ttl(&mut session).await;
    assert_eq!(failed, 0);
    assert_eq!(session.endpoint(), cluster.endpoint(second), "it stays put");
    assert_eq!(
        session.reconnects(),
        moved,
        "no move while its member is up"
    );

    cluster.stop_member(second);
    let failed = refresh_past_a_ttl(&mut session).await;
    assert_eq!(
        failed, 0,
        "a refresh failed after the second member stopped"
    );
    assert_eq!(
        session.endpoint(),
        cluster.endpoint(leader),
        "back to the first"
    );
    assert!(session.reconnects() > moved);
    assert!(
        member_present(&mut observer, &prefix, &local).await,
        "the node is not a member after moving back"
    );
}

/// A member that hangs (it takes connections and answers nothing) is left
/// once a call to it runs past the call timeout: the call moves to the next
/// member and succeeds there, and a node starting meanwhile passes it by.
/// The member that hangs is not the leader, so the others answer at once.
#[tokio::test]
async fn a_hung_member_is_left_after_the_call_timeout() {
    if !docker_gate() {
        return;
    }
    let cluster = EtcdCluster::start().await;
    let root_password = enable_auth(&cluster).await;
    let prefix = unique_prefix("members");
    add_prefix_login(&cluster, &root_password, "env-a", "pass-a-111", &prefix).await;
    let Roles { second, third, .. } = roles(&cluster, &root_password).await;
    let config = EtcdDiscoveryConfig::new([cluster.endpoint(second), cluster.endpoint(third)])
        .with_prefix(prefix.clone())
        .with_login("env-a", "pass-a-111")
        .with_call_timeout(Duration::from_secs(1));
    let (_view, mut session) = connect(config.clone(), &node("rakka-0"))
        .await
        .expect("the node connects");
    assert_eq!(session.endpoint(), cluster.endpoint(second));

    cluster.pause_member(second);
    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(10), session.refresh())
        .await
        .expect("the refresh left the hung member")
        .expect("the refresh succeeds on the next member");
    eprintln!("left the hung member in {:?}", started.elapsed());
    assert_eq!(session.endpoint(), cluster.endpoint(third));
    assert_eq!(session.reconnects(), 1);

    let started = Instant::now();
    let (_, second_node) = tokio::time::timeout(
        Duration::from_secs(10),
        connect(config.clone(), &node("rakka-1")),
    )
    .await
    .expect("connect passed the hung member by")
    .expect("a second node connects");
    eprintln!("a second node connected in {:?}", started.elapsed());
    assert_eq!(second_node.endpoint(), cluster.endpoint(third));
    cluster.unpause_member(second).await;
}

/// The leader hangs. Until the others elect a new one, which takes them a
/// second or more, etcd holds requests on every member; a refresh then can
/// fail, and the ones after it succeed on the next member. The node stays in
/// membership throughout.
#[tokio::test]
async fn a_hung_leader_costs_at_most_one_refresh() {
    if !docker_gate() {
        return;
    }
    let cluster = EtcdCluster::start().await;
    let root_password = enable_auth(&cluster).await;
    let prefix = unique_prefix("members");
    add_prefix_login(&cluster, &root_password, "env-a", "pass-a-111", &prefix).await;
    let Roles {
        leader,
        second,
        third,
    } = roles(&cluster, &root_password).await;
    let config = EtcdDiscoveryConfig::new([cluster.endpoint(leader), cluster.endpoint(second)])
        .with_prefix(prefix.clone())
        .with_login("env-a", "pass-a-111")
        .with_call_timeout(Duration::from_secs(1));
    let local = node("rakka-0");
    let (_view, mut session) = connect(config, &local).await.expect("the node connects");
    let mut observer =
        root_client_at(&cluster, vec![cluster.endpoint(third)], &root_password).await;

    cluster.pause_member(leader);
    let failed = refresh_past_a_ttl(&mut session).await;
    eprintln!("the leader hung: {failed} refreshes failed");
    assert!(failed <= 1, "{failed} refreshes failed");
    assert_eq!(session.endpoint(), cluster.endpoint(second));
    assert!(
        member_present(&mut observer, &prefix, &local).await,
        "the node dropped out while the leader hung"
    );
    cluster.unpause_member(leader).await;
}

/// A caller that bounds `refresh` more tightly than the call timeout (a
/// host's budget) drops a call to a hung member partway. The next call
/// starts on the next member instead of waiting on the hung one again.
#[tokio::test]
async fn a_call_cut_short_moves_the_next_call_to_the_next_member() {
    if !docker_gate() {
        return;
    }
    let cluster = EtcdCluster::start().await;
    let root_password = enable_auth(&cluster).await;
    let prefix = unique_prefix("members");
    add_prefix_login(&cluster, &root_password, "env-a", "pass-a-111", &prefix).await;
    let Roles { second, third, .. } = roles(&cluster, &root_password).await;
    let config = EtcdDiscoveryConfig::new([cluster.endpoint(second), cluster.endpoint(third)])
        .with_prefix(prefix)
        .with_login("env-a", "pass-a-111");
    assert_eq!(config.call_timeout(), Duration::from_secs(5));
    let (_view, mut session) = connect(config, &node("rakka-0"))
        .await
        .expect("the node connects");
    assert_eq!(session.endpoint(), cluster.endpoint(second));

    cluster.pause_member(second);
    let cut_short = tokio::time::timeout(Duration::from_secs(1), session.refresh()).await;
    assert!(cut_short.is_err(), "the hung member answered");
    tokio::time::timeout(Duration::from_secs(3), session.refresh())
        .await
        .expect("the next refresh did not wait on the hung member")
        .expect("the next refresh succeeds on the next member");
    assert_eq!(session.endpoint(), cluster.endpoint(third));
    assert_eq!(session.reconnects(), 1);
    cluster.unpause_member(second).await;
}
