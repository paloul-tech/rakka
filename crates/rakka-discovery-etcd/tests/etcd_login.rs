//! Live tests: a login whose role reaches only one prefix (issue #306).
//!
//! Each test starts its own etcd container with docker. They are skipped
//! unless `RAKKA_ETCD_TEST_DOCKER=1`; `RAKKA_ETCD_TEST_IMAGE` picks the image:
//!
//! ```sh
//! RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test etcd_login -- --nocapture
//! RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 \
//!   cargo test -p rakka-discovery-etcd --test etcd_login -- --nocapture
//! ```

mod common;

use std::time::Duration;

use etcd_client::{Client, ConnectOptions, GetOptions, Permission};
use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig};

use common::{
    add_prefix_login, docker_gate, enable_auth, member_present, member_present_now, node,
    root_client, unique_prefix, EtcdContainer,
};

/// Proof 1: a node with a prefix-limited login registers, renews, reads its
/// peers and leaves. The role grants read and write on the prefix and nothing
/// else, so every call the session makes needs no more than that.
#[tokio::test]
async fn a_prefix_limited_login_registers_renews_reads_peers_and_leaves() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let root_password = enable_auth(&etcd).await;
    let prefix = unique_prefix("login");
    add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &prefix).await;
    let config = EtcdDiscoveryConfig::new([etcd.endpoint()])
        .with_prefix(prefix.clone())
        .with_lease_ttl_seconds(5)
        .with_login("env-a", "pass-a-111");

    let first = node("rakka-0");
    let second = node("rakka-1");
    let (first_view, mut first_session) = connect(config.clone(), &first)
        .await
        .expect("first node connects");
    let (second_view, mut second_session) = connect(config, &second)
        .await
        .expect("second node connects");

    first_session.refresh().await.expect("first node renews");
    second_session.refresh().await.expect("second node renews");
    for (view, peer) in [(&first_view, &second), (&second_view, &first)] {
        assert!(
            view.cached_members().iter().any(|n| n.id() == peer.id()),
            "each node reads the other"
        );
    }

    let mut observer = root_client(&etcd, &root_password).await;
    first_session.leave().await.expect("first node leaves");
    assert!(
        !member_present(&mut observer, &prefix, &first).await,
        "a revoked lease removes the member key at once"
    );
    assert!(member_present(&mut observer, &prefix, &second).await);
    second_session.leave().await.expect("second node leaves");
}

/// Proof 2: the login reaches nothing outside its prefix.
#[tokio::test]
async fn a_prefix_limited_login_cannot_reach_another_prefix() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let root_password = enable_auth(&etcd).await;
    let granted = unique_prefix("granted");
    let other = unique_prefix("other");
    add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &granted).await;

    let refused = connect(
        EtcdDiscoveryConfig::new([etcd.endpoint()])
            .with_prefix(other.clone())
            .with_login("env-a", "pass-a-111"),
        &node("rakka-0"),
    )
    .await;
    let Err(error) = refused else {
        panic!("connect under another prefix succeeded");
    };
    assert!(error.to_string().contains("permission denied"), "{error}");

    let mut client = Client::connect(
        [etcd.endpoint()],
        Some(ConnectOptions::default().with_user("env-a", "pass-a-111")),
    )
    .await
    .expect("the login signs in");
    let read = client
        .get(other.as_str(), Some(GetOptions::new().with_prefix()))
        .await
        .expect_err("reading another prefix is refused");
    assert!(read.to_string().contains("permission denied"), "{read}");
    let write = client
        .put(format!("{other}key"), "value", None)
        .await
        .expect_err("writing under another prefix is refused");
    assert!(write.to_string().contains("permission denied"), "{write}");
}

/// Proof 5: a wrong password fails `connect`, and neither the error nor the
/// configuration shows it.
#[tokio::test]
async fn a_wrong_password_fails_connect_without_showing_it() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let root_password = enable_auth(&etcd).await;
    let prefix = unique_prefix("wrong");
    add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &prefix).await;

    let config = EtcdDiscoveryConfig::new([etcd.endpoint()])
        .with_prefix(prefix)
        .with_login("env-a", "wrong-pass-123");
    let error = tokio::time::timeout(
        Duration::from_secs(15),
        connect(config.clone(), &node("rakka-0")),
    )
    .await
    .expect("connect answers")
    .expect_err("a wrong password fails connect");
    for printed in [
        format!("{error}"),
        format!("{error:?}"),
        format!("{config:?}"),
        format!("{config:#?}"),
    ] {
        assert!(!printed.contains("wrong-pass-123"), "{printed}");
    }
}

/// Final review I1: the lease lapses, and the put that re-registers the node
/// under a new lease is refused. The session must not adopt the new, empty
/// lease: once the put can succeed again, a `refresh` puts the member key back.
#[tokio::test]
async fn a_refused_re_register_is_retried_until_the_member_key_is_back() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let root_password = enable_auth(&etcd).await;
    let prefix = unique_prefix("re-register");
    add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &prefix).await;
    let local = node("rakka-0");
    let (_view, mut session) = connect(
        EtcdDiscoveryConfig::new([etcd.endpoint()])
            .with_prefix(prefix.clone())
            .with_lease_ttl_seconds(10)
            .with_login("env-a", "pass-a-111"),
        &local,
    )
    .await
    .expect("the node connects");

    let mut root = root_client(&etcd, &root_password).await;
    let lease = root
        .get(format!("{prefix}{}", local.id()), None)
        .await
        .expect("root reads the member key")
        .kvs()
        .first()
        .expect("the member key exists")
        .lease();
    root.role_grant_permission(
        "env-a-role",
        Permission::read(prefix.as_str()).with_prefix(),
    )
    .await
    .expect("make the role read-only");
    root.lease_revoke(lease)
        .await
        .expect("revoke the node's lease");
    assert!(!member_present_now(&etcd, &root_password, &prefix, &local).await);

    let refused = session
        .refresh()
        .await
        .expect_err("a read-only role cannot put the member key");
    assert!(
        refused.to_string().contains("permission denied"),
        "{refused}"
    );

    root.role_grant_permission(
        "env-a-role",
        Permission::read_write(prefix.as_str()).with_prefix(),
    )
    .await
    .expect("make the role read-write again");
    session
        .refresh()
        .await
        .expect("refresh once the put is allowed");
    assert!(
        member_present_now(&etcd, &root_password, &prefix, &local).await,
        "refresh returned Ok, but the member key is not back"
    );
}
