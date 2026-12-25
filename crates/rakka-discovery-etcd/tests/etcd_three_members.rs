//! Live tests: a three-member etcd, and a session moving to another member
//! when the one it talks to stops, hangs, or a call to it is cut short
//! (issues #306, #318). Each runs twice: with a login on a cluster with auth
//! on, and with no login on a cluster with auth off, where etcd-client
//! connects lazily and the first call is what finds a member down.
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

use etcd_client::Client;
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

/// A three-member cluster, its members by role, and how the node signs in.
struct Cluster {
    etcd: EtcdCluster,
    /// Root's password, when auth is on.
    root_password: Option<String>,
    prefix: String,
    /// The member that leads the raft group.
    leader: usize,
    /// A member that does not lead.
    second: usize,
    /// The other one, which only observers use.
    third: usize,
}

impl Cluster {
    /// Starts three members. With `login`, turns auth on and adds a login
    /// whose role reaches only the test's prefix.
    async fn start(login: bool) -> Cluster {
        let etcd = EtcdCluster::start().await;
        let prefix = unique_prefix("members");
        let root_password = if login {
            let root_password = enable_auth(&etcd).await;
            add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &prefix).await;
            Some(root_password)
        } else {
            None
        };
        let leader = etcd.leader(root_password.as_deref()).await;
        Cluster {
            etcd,
            root_password,
            prefix,
            leader,
            second: (leader + 1) % 3,
            third: (leader + 2) % 3,
        }
    }

    /// A configuration for members `first` and then `next`, with the login
    /// when auth is on.
    fn config(&self, first: usize, next: usize) -> EtcdDiscoveryConfig {
        let config =
            EtcdDiscoveryConfig::new([self.etcd.endpoint(first), self.etcd.endpoint(next)])
                .with_prefix(self.prefix.clone())
                .with_lease_ttl_seconds(10);
        match self.root_password {
            Some(_) => config.with_login("env-a", "pass-a-111"),
            None => config,
        }
    }

    fn endpoint(&self, index: usize) -> String {
        self.etcd.endpoint(index)
    }

    /// A client on the third member, as root when auth is on.
    async fn observer(&self) -> Client {
        let endpoints = vec![self.endpoint(self.third)];
        match &self.root_password {
            Some(password) => root_client_at(&self.etcd, endpoints, password).await,
            None => Client::connect(endpoints, None)
                .await
                .expect("connect an observer"),
        }
    }
}

/// The leader stops while a node talks to it.
///
/// The session talks to one member at a time. When it stops, the next call
/// moves to the next listed member and runs again there, so no refresh
/// fails, and a node that starts during the outage connects to the member
/// that answers. etcd hands leadership over as it stops, and on 3.6 the
/// sign-in on the next member can be refused with "leader changed" while it
/// does; the call's second round, after a pause, gets through. When the
/// stopped member is back the session stays where it is; when the member it
/// moved to stops in turn, it moves back.
async fn moves_to_another_member_when_its_member_stops(login: bool) {
    let cluster = Cluster::start(login).await;
    let config = cluster.config(cluster.leader, cluster.second);
    let local = node("rakka-0");
    let (_view, mut session) = connect(config.clone(), &local)
        .await
        .expect("the node connects");
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.leader));
    let mut observer = cluster.observer().await;

    cluster.etcd.stop_member(cluster.leader);
    let failed = refresh_past_a_ttl(&mut session).await;
    assert_eq!(failed, 0, "a refresh failed while the second member was up");
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.second));
    let moved = session.reconnects();
    assert!(moved >= 1);
    assert_eq!(session.sign_ins(), 0, "no token was refused");
    assert!(
        member_present(&mut observer, &cluster.prefix, &local).await,
        "the node dropped out while the leader was down"
    );
    for attempt in 0..5 {
        let (_, second_node) = connect(config.clone(), &node(&format!("rakka-{}", attempt + 1)))
            .await
            .expect("a second node connects while the leader is down");
        assert_eq!(second_node.endpoint(), cluster.endpoint(cluster.second));
    }

    cluster.etcd.start_member(cluster.leader).await;
    let failed = refresh_past_a_ttl(&mut session).await;
    assert_eq!(failed, 0);
    assert_eq!(
        session.endpoint(),
        cluster.endpoint(cluster.second),
        "it stays put"
    );
    assert_eq!(
        session.reconnects(),
        moved,
        "no move while its member is up"
    );

    cluster.etcd.stop_member(cluster.second);
    let failed = refresh_past_a_ttl(&mut session).await;
    assert_eq!(
        failed, 0,
        "a refresh failed after the second member stopped"
    );
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.leader), "back");
    assert!(session.reconnects() > moved);
    assert!(
        member_present(&mut observer, &cluster.prefix, &local).await,
        "the node is not a member after moving back"
    );
}

#[tokio::test]
async fn a_node_moves_to_another_member_when_its_member_stops() {
    if docker_gate() {
        moves_to_another_member_when_its_member_stops(true).await;
    }
}

#[tokio::test]
async fn a_node_without_a_login_moves_to_another_member_when_its_member_stops() {
    if docker_gate() {
        moves_to_another_member_when_its_member_stops(false).await;
    }
}

/// A member that hangs (it takes connections and answers nothing) is left
/// once a call to it runs past the call timeout: the call moves to the next
/// member and succeeds there, and a node starting meanwhile passes it by.
/// The member that hangs is not the leader, so the others answer at once.
async fn hung_member_is_left_after_the_call_timeout(login: bool) {
    let cluster = Cluster::start(login).await;
    let config = cluster
        .config(cluster.second, cluster.third)
        .with_call_timeout(Duration::from_secs(1));
    let (_view, mut session) = connect(config.clone(), &node("rakka-0"))
        .await
        .expect("the node connects");
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.second));

    cluster.etcd.pause_member(cluster.second);
    let started = Instant::now();
    tokio::time::timeout(Duration::from_secs(10), session.refresh())
        .await
        .expect("the refresh left the hung member")
        .expect("the refresh succeeds on the next member");
    eprintln!("left the hung member in {:?}", started.elapsed());
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.third));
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
    assert_eq!(second_node.endpoint(), cluster.endpoint(cluster.third));
    cluster.etcd.unpause_member(cluster.second).await;
}

#[tokio::test]
async fn a_hung_member_is_left_after_the_call_timeout() {
    if docker_gate() {
        hung_member_is_left_after_the_call_timeout(true).await;
    }
}

#[tokio::test]
async fn a_hung_member_is_left_after_the_call_timeout_without_a_login() {
    if docker_gate() {
        hung_member_is_left_after_the_call_timeout(false).await;
    }
}

/// The leader hangs. Until the others elect a new one, which takes them a
/// second or more, etcd holds requests on every member; a refresh then can
/// fail, and the ones after it succeed on the next member. The node stays in
/// membership throughout. Measured with a 1-second call timeout.
async fn hung_leader_costs_at_most_one_refresh(login: bool) {
    let cluster = Cluster::start(login).await;
    let config = cluster
        .config(cluster.leader, cluster.second)
        .with_call_timeout(Duration::from_secs(1));
    let local = node("rakka-0");
    let (_view, mut session) = connect(config, &local).await.expect("the node connects");
    let mut observer = cluster.observer().await;

    cluster.etcd.pause_member(cluster.leader);
    let failed = refresh_past_a_ttl(&mut session).await;
    eprintln!("the leader hung: {failed} refreshes failed");
    assert!(failed <= 1, "{failed} refreshes failed");
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.second));
    assert!(
        member_present(&mut observer, &cluster.prefix, &local).await,
        "the node dropped out while the leader hung"
    );
    cluster.etcd.unpause_member(cluster.leader).await;
}

#[tokio::test]
async fn a_hung_leader_costs_at_most_one_refresh() {
    if docker_gate() {
        hung_leader_costs_at_most_one_refresh(true).await;
    }
}

#[tokio::test]
async fn a_hung_leader_costs_at_most_one_refresh_without_a_login() {
    if docker_gate() {
        hung_leader_costs_at_most_one_refresh(false).await;
    }
}

/// A caller that bounds `refresh` more tightly than the call timeout drops
/// a call to a hung member partway. The next call starts on the next member
/// instead of waiting on the hung one again.
async fn call_cut_short_moves_the_next_call_to_the_next_member(login: bool) {
    let cluster = Cluster::start(login).await;
    let config = cluster
        .config(cluster.second, cluster.third)
        .with_call_timeout(Duration::from_secs(5));
    let (_view, mut session) = connect(config, &node("rakka-0"))
        .await
        .expect("the node connects");
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.second));

    cluster.etcd.pause_member(cluster.second);
    let cut_short = tokio::time::timeout(Duration::from_secs(1), session.refresh()).await;
    assert!(cut_short.is_err(), "the hung member answered");
    tokio::time::timeout(Duration::from_secs(3), session.refresh())
        .await
        .expect("the next refresh did not wait on the hung member")
        .expect("the next refresh succeeds on the next member");
    assert_eq!(session.endpoint(), cluster.endpoint(cluster.third));
    assert_eq!(session.reconnects(), 1);
    cluster.etcd.unpause_member(cluster.second).await;
}

#[tokio::test]
async fn a_call_cut_short_moves_the_next_call_to_the_next_member() {
    if docker_gate() {
        call_cut_short_moves_the_next_call_to_the_next_member(true).await;
    }
}

#[tokio::test]
async fn a_call_cut_short_without_a_login_moves_the_next_call_to_the_next_member() {
    if docker_gate() {
        call_cut_short_moves_the_next_call_to_the_next_member(false).await;
    }
}
