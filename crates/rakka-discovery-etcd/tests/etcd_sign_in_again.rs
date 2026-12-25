//! Live tests: the session signs in again when etcd stops accepting its token
//! (issue #306), and keeps its lease through an outage (issue #319).
//!
//! Each test starts its own etcd container with docker. They are skipped
//! unless `RAKKA_ETCD_TEST_DOCKER=1`; `RAKKA_ETCD_TEST_IMAGE` picks the image:
//!
//! ```sh
//! RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test etcd_sign_in_again -- --nocapture
//! RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 \
//!   cargo test -p rakka-discovery-etcd --test etcd_sign_in_again -- --nocapture
//! ```

mod common;

use std::time::{Duration, Instant};

use etcd_client::Client;
use rakka_cluster::ClusterNode;
use rakka_discovery_etcd::{connect, EtcdDiscovery, EtcdDiscoveryConfig, EtcdDiscoverySession};

use common::{
    add_prefix_login, docker_gate, enable_auth, jwt_keys, member_present, member_present_now, node,
    root_client, unique_prefix, EtcdContainer, TestDir,
};

const PASSWORD: &str = "first-pass-111";
/// How long a test polls `refresh` for etcd to come back.
const BACK_WITHIN: Duration = Duration::from_secs(30);

/// A node signed in with a login whose role reaches only its own prefix.
struct SignedIn {
    etcd: EtcdContainer,
    root_password: String,
    prefix: String,
    node: ClusterNode,
    _view: EtcdDiscovery,
    session: EtcdDiscoverySession,
}

impl SignedIn {
    async fn start(etcd: EtcdContainer) -> SignedIn {
        let root_password = enable_auth(&etcd).await;
        let prefix = unique_prefix("sign-in");
        add_prefix_login(&etcd, &root_password, "env-a", PASSWORD, &prefix).await;
        let node = node("rakka-0");
        let (view, session) = connect(
            EtcdDiscoveryConfig::new([etcd.endpoint()])
                .with_prefix(prefix.clone())
                .with_lease_ttl_seconds(10)
                .with_login("env-a", PASSWORD),
            &node,
        )
        .await
        .expect("the node connects");
        SignedIn {
            etcd,
            root_password,
            prefix,
            node,
            _view: view,
            session,
        }
    }

    async fn present(&self) -> bool {
        member_present_now(&self.etcd, &self.root_password, &self.prefix, &self.node).await
    }

    /// Polls `refresh` until it succeeds, for at most [`BACK_WITHIN`].
    async fn refresh_until_ok(&mut self) {
        let deadline = Instant::now() + BACK_WITHIN;
        loop {
            match self.session.refresh().await {
                Ok(()) => return,
                Err(error) => assert!(
                    Instant::now() < deadline,
                    "refresh never succeeded: {error}"
                ),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

/// Adds a user with a role on its own prefix, as the host does for each new
/// environment.
async fn add_environment(signed_in: &SignedIn, round: usize) {
    add_prefix_login(
        &signed_in.etcd,
        &signed_in.root_password,
        &format!("env-new-{round}"),
        "new-pass-333",
        &unique_prefix("other-env"),
    )
    .await;
}

/// Proof 3, with etcd's default simple tokens: adding users and roles changes
/// nothing for a running node. etcd checks a simple token's permissions at the
/// current auth revision, so it is never refused as old, and the node needs no
/// new sign-in.
#[tokio::test]
async fn a_node_stays_in_membership_while_users_and_roles_are_added() {
    if !docker_gate() {
        return;
    }
    let mut signed_in = SignedIn::start(EtcdContainer::start(&[]).await).await;
    for round in 0..3 {
        add_environment(&signed_in, round).await;
        signed_in
            .session
            .refresh()
            .await
            .expect("refresh after a user and role are added");
        assert!(signed_in.present().await, "round {round}");
        assert_eq!(signed_in.session.sign_ins(), 0, "round {round}");
    }
}

/// Proof 3, with JWT tokens: a JWT carries the auth revision it was signed
/// at, so each user or role added makes etcd refuse it ("revision of auth
/// store is old"). The node signs in once per change and stays.
#[tokio::test]
async fn a_jwt_node_signs_in_again_when_users_and_roles_are_added() {
    if !docker_gate() {
        return;
    }
    let keys = TestDir::new("jwt");
    let flag = jwt_keys(&keys, "300s");
    let etcd = EtcdContainer::start_with_mount(&[flag], Some((&keys, "/keys"))).await;
    let mut signed_in = SignedIn::start(etcd).await;
    for round in 0..3 {
        let before = signed_in.session.sign_ins();
        add_environment(&signed_in, round).await;
        signed_in
            .session
            .refresh()
            .await
            .expect("refresh after a user and role are added");
        assert!(signed_in.present().await, "round {round}");
        assert_eq!(signed_in.session.sign_ins(), before + 1, "round {round}");
    }
}

/// Proof 4: etcd restarts, its simple tokens are gone, and the node signs in
/// again without a new `connect`.
#[tokio::test]
async fn a_node_signs_in_again_after_etcd_restarts() {
    if !docker_gate() {
        return;
    }
    let mut signed_in = SignedIn::start(EtcdContainer::start(&[]).await).await;
    signed_in.etcd.restart().await;
    signed_in
        .session
        .refresh()
        .await
        .expect("the first refresh after a restart");
    assert!(signed_in.present().await);
    // The restarted etcd refuses the old token, so the session signs in
    // again; or the call meets the old connection broken ("transport
    // error"), so it reconnects, which signs in on the new connection.
    let (sign_ins, reconnects) = (signed_in.session.sign_ins(), signed_in.session.reconnects());
    eprintln!("after a restart: {sign_ins} sign-ins, {reconnects} reconnects");
    assert!(sign_ins + reconnects >= 1);
}

/// Review Focus 2: `leave` right after a restart signs in and revokes, so the
/// member key goes at once rather than when the lease runs out. One call is
/// enough: a broken connection is reconnected inside it (issue #319).
#[tokio::test]
async fn leave_after_a_restart_signs_in_and_removes_the_member_at_once() {
    if !docker_gate() {
        return;
    }
    let mut signed_in = SignedIn::start(EtcdContainer::start(&[]).await).await;
    signed_in.etcd.restart().await;
    signed_in
        .session
        .leave()
        .await
        .expect("leave, once, after a restart");
    assert!(signed_in.session.sign_ins() + signed_in.session.reconnects() >= 1);
    let mut observer = root_client(&signed_in.etcd, &signed_in.root_password).await;
    let deadline = Instant::now() + Duration::from_secs(1);
    while member_present(&mut observer, &signed_in.prefix, &signed_in.node).await {
        assert!(Instant::now() < deadline, "the member key outlived leave");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A simple token's time restarts on each use: a node calling every second
/// never sees a 2-second TTL run out, and signs in once after a longer pause.
#[tokio::test]
async fn a_simple_token_lives_while_used_and_is_replaced_after_a_pause() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&["--auth-token-ttl=2".to_string()]).await;
    let mut signed_in = SignedIn::start(etcd).await;
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        signed_in
            .session
            .refresh()
            .await
            .expect("refresh while used");
        assert_eq!(signed_in.session.sign_ins(), 0);
        assert!(signed_in.present().await);
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    signed_in
        .session
        .refresh()
        .await
        .expect("refresh after a pause");
    assert_eq!(signed_in.session.sign_ins(), 1);
    assert!(signed_in.present().await);
}

/// A JWT expires at its own TTL whether or not it is used; the node signs in
/// again and stays in membership throughout.
#[tokio::test]
async fn a_jwt_token_is_replaced_when_it_expires() {
    if !docker_gate() {
        return;
    }
    let keys = TestDir::new("jwt");
    let flag = jwt_keys(&keys, "3s");
    let etcd = EtcdContainer::start_with_mount(&[flag], Some((&keys, "/keys"))).await;
    let mut signed_in = SignedIn::start(etcd).await;
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        signed_in
            .session
            .refresh()
            .await
            .expect("refresh across JWT expiry");
        assert!(signed_in.present().await);
    }
    assert!(signed_in.session.sign_ins() >= 1);
}

/// A JWT is signed, not stored: it survives an etcd restart, so the node
/// needs no new sign-in.
#[tokio::test]
async fn a_jwt_token_survives_an_etcd_restart() {
    if !docker_gate() {
        return;
    }
    let keys = TestDir::new("jwt");
    let flag = jwt_keys(&keys, "300s");
    let etcd = EtcdContainer::start_with_mount(&[flag], Some((&keys, "/keys"))).await;
    let mut signed_in = SignedIn::start(etcd).await;
    signed_in.etcd.restart().await;
    signed_in
        .session
        .refresh()
        .await
        .expect("the first refresh after a restart");
    // A reconnect, if the call met the old connection broken, signs in on
    // the new one; but etcd never refused the token.
    assert_eq!(signed_in.session.sign_ins(), 0);
    assert!(signed_in.present().await);
}

/// The lease the node's member key is on, read by a root client.
async fn member_lease(signed_in: &SignedIn) -> i64 {
    let mut root = root_client(&signed_in.etcd, &signed_in.root_password).await;
    let key = format!("{}{}", signed_in.prefix, signed_in.node.id());
    let response = root.get(key, None).await.expect("read the member key");
    response.kvs().first().expect("the member key").lease()
}

/// While etcd is down, `refresh` reports the keepalive that failed, and does
/// not try a new lease: only a lease etcd no longer has needs one. Once etcd
/// is back, the node's member key is still on the lease it had (issue #319).
#[tokio::test]
async fn a_failed_keepalive_keeps_the_lease_it_had() {
    if !docker_gate() {
        return;
    }
    let mut signed_in = SignedIn::start(EtcdContainer::start(&[]).await).await;
    let lease = member_lease(&signed_in).await;
    signed_in.etcd.stop();
    let error = signed_in.session.refresh().await.expect_err("etcd is down");
    assert!(
        error.to_string().contains("lease keepalive failed"),
        "{error}"
    );
    signed_in.etcd.start_again().await;
    signed_in
        .session
        .refresh()
        .await
        .expect("refresh once etcd is back");
    assert_eq!(
        member_lease(&signed_in).await,
        lease,
        "a new lease was granted"
    );
}

/// A lease etcd no longer has counts as left, since its member key went with
/// it: `leave` after the lease was revoked elsewhere succeeds, and so does
/// `leave` twice (issue #319).
#[tokio::test]
async fn leave_counts_a_lease_already_gone_as_left() {
    if !docker_gate() {
        return;
    }
    let mut signed_in = SignedIn::start(EtcdContainer::start(&[]).await).await;
    let lease = member_lease(&signed_in).await;
    let mut root = root_client(&signed_in.etcd, &signed_in.root_password).await;
    root.lease_revoke(lease)
        .await
        .expect("revoke the lease as root");
    signed_in
        .session
        .leave()
        .await
        .expect("leave after the lease is gone");
    signed_in
        .session
        .leave()
        .await
        .expect("leave a second time");
    assert!(!signed_in.present().await);
}

/// Review Focus 1: a password changed while the node runs. etcd drops the
/// user's tokens, the sign-in with the old password fails, each `refresh`
/// reports it, and no error shows either password. The node stays a member.
#[tokio::test]
async fn a_changed_password_is_reported_without_showing_it() {
    if !docker_gate() {
        return;
    }
    let mut signed_in = SignedIn::start(EtcdContainer::start(&[]).await).await;
    let mut root = root_client(&signed_in.etcd, &signed_in.root_password).await;
    root.user_change_password("env-a", "second-pass-222")
        .await
        .expect("change the password");
    // Past the lease's 10 seconds, at a host's pace, so the test also sees
    // where the node stands in membership.
    for _ in 0..15 {
        let error = signed_in
            .session
            .refresh()
            .await
            .expect_err("the old password no longer signs in");
        let shown = error.to_string();
        assert!(shown.contains("authentication failed"), "{shown}");
        for printed in [shown, format!("{error:?}")] {
            assert!(!printed.contains(PASSWORD), "{printed}");
            assert!(!printed.contains("second-pass-222"), "{printed}");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(signed_in.session.sign_ins(), 0, "no sign-in succeeded");
    // etcd renews the lease on a keepalive whatever the token, so the node
    // stays a member while every refresh fails and its view of its peers is
    // frozen. A host must reconnect it, or take it out.
    assert!(signed_in.present().await, "still a member after a TTL");
}

/// Review Focus 3: etcd replaced by an empty member on the same address (no
/// data, auth off). The session neither panics nor hangs, and registers the
/// node again.
#[tokio::test]
async fn an_emptied_etcd_on_the_same_address_takes_the_node_back() {
    if !docker_gate() {
        return;
    }
    let mut signed_in = SignedIn::start(EtcdContainer::start(&[]).await).await;
    signed_in.etcd.replace_with_empty().await;
    signed_in.refresh_until_ok().await;
    let mut observer = Client::connect([signed_in.etcd.endpoint()], None)
        .await
        .expect("connect with no login: auth is off");
    assert!(member_present(&mut observer, &signed_in.prefix, &signed_in.node).await);
}
