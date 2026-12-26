//! Live tests: a `refresh` that answers Ok means its member read found this
//! node's key under the session's lease with the session's value, and it puts
//! the key back when it did not (issue #309).
//!
//! Each test starts its own etcd container with docker. They are skipped
//! unless `RAKKA_ETCD_TEST_DOCKER=1`; `RAKKA_ETCD_TEST_IMAGE` picks the image:
//!
//! ```sh
//! RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test member_key_repaired -- --nocapture
//! RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 \
//!   cargo test -p rakka-discovery-etcd --test member_key_repaired -- --nocapture
//! ```

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use etcd_client::{Client, Permission, PutOptions};
use rakka_cluster::{ClusterNode, NodeAddress, NodeId};
use rakka_discovery_etcd::{connect, EtcdDiscovery, EtcdDiscoveryConfig, EtcdDiscoverySession};

use common::{
    add_prefix_login, docker_gate, enable_auth, node, root_client, unique_prefix, EtcdContainer,
};

/// The member key as etcd holds it: its lease, its value and the revision of
/// its last write, read straight from etcd.
async fn own_kv(
    observer: &mut Client,
    prefix: &str,
    node: &ClusterNode,
) -> Option<(i64, Vec<u8>, i64)> {
    let response = observer
        .get(format!("{prefix}{}", node.id()), None)
        .await
        .expect("the observer reads the member key");
    response
        .kvs()
        .first()
        .map(|kv| (kv.lease(), kv.value().to_vec(), kv.mod_revision()))
}

fn key(prefix: &str, node: &ClusterNode) -> String {
    format!("{prefix}{}", node.id())
}

fn encoded(node: &ClusterNode) -> Vec<u8> {
    serde_json::to_vec(node).expect("encode the node")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

async fn plain_observer(etcd: &EtcdContainer) -> Client {
    Client::connect([etcd.endpoint()], None)
        .await
        .expect("the observer connects")
}

async fn connected(
    etcd: &EtcdContainer,
    prefix: &str,
    local: &ClusterNode,
) -> (EtcdDiscovery, EtcdDiscoverySession) {
    connect(
        EtcdDiscoveryConfig::new([etcd.endpoint()])
            .with_prefix(prefix.to_string())
            .with_lease_ttl_seconds(10),
        local,
    )
    .await
    .expect("the node connects")
}

/// The session's lease, read from its member key right after `connect`.
async fn session_lease(observer: &mut Client, prefix: &str, node: &ClusterNode) -> i64 {
    own_kv(observer, prefix, node)
        .await
        .expect("the member key exists after connect")
        .0
}

#[tokio::test]
async fn a_deleted_member_key_is_put_back_by_the_next_refresh() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let prefix = unique_prefix("key-deleted");
    let local = node("rakka-0");
    let (view, mut session) = connected(&etcd, &prefix, &local).await;
    let mut observer = plain_observer(&etcd).await;
    let lease = session_lease(&mut observer, &prefix, &local).await;

    observer
        .delete(key(&prefix, &local), None)
        .await
        .expect("delete the member key");
    assert!(own_kv(&mut observer, &prefix, &local).await.is_none());

    session.refresh().await.expect("refresh after the delete");

    let (found_lease, value, _) = own_kv(&mut observer, &prefix, &local)
        .await
        .expect("refresh returned Ok, but the member key is not back");
    assert_eq!(
        found_lease, lease,
        "the key must be back under the session's lease"
    );
    assert_eq!(text(&value), text(&encoded(&local)));
    assert_eq!(session.re_registrations(), 1);
    assert!(view.cached_members().iter().any(|n| n.id() == local.id()));
}

/// A put from a refresh the caller cut short can land late and move the key to
/// a lease nobody renews. Root's own lease stands in for it here.
#[tokio::test]
async fn a_member_key_moved_to_another_lease_is_put_back() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let prefix = unique_prefix("key-moved");
    let local = node("rakka-0");
    let (_view, mut session) = connected(&etcd, &prefix, &local).await;
    let mut observer = plain_observer(&etcd).await;
    let lease = session_lease(&mut observer, &prefix, &local).await;

    let other = observer
        .lease_grant(30, None)
        .await
        .expect("grant another lease")
        .id();
    observer
        .put(
            key(&prefix, &local),
            encoded(&local),
            Some(PutOptions::new().with_lease(other)),
        )
        .await
        .expect("move the key to the other lease");

    session.refresh().await.expect("refresh after the move");

    let (found_lease, value, _) = own_kv(&mut observer, &prefix, &local)
        .await
        .expect("the member key is present");
    assert_eq!(
        found_lease, lease,
        "the key must be back under the session's lease"
    );
    assert_eq!(text(&value), text(&encoded(&local)));
    assert_eq!(session.re_registrations(), 1);

    observer
        .lease_revoke(other)
        .await
        .expect("revoke the other lease");
    assert!(
        own_kv(&mut observer, &prefix, &local).await.is_some(),
        "revoking the other lease took the member key with it"
    );
}

#[tokio::test]
async fn a_member_key_holding_another_value_is_restored() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let prefix = unique_prefix("key-overwritten");
    let local = node("rakka-0");
    let (_view, mut session) = connected(&etcd, &prefix, &local).await;
    let mut observer = plain_observer(&etcd).await;
    let lease = session_lease(&mut observer, &prefix, &local).await;

    // Same id, another address, and the session's own lease: only the value
    // differs.
    let elsewhere = ClusterNode::new(
        NodeId::new("rakka-0", "uid-rakka-0"),
        NodeAddress::new("elsewhere.rakka.svc", 2553),
    );
    observer
        .put(
            key(&prefix, &local),
            encoded(&elsewhere),
            Some(PutOptions::new().with_lease(lease)),
        )
        .await
        .expect("overwrite the key's value");

    session
        .refresh()
        .await
        .expect("refresh after the overwrite");

    let (found_lease, value, _) = own_kv(&mut observer, &prefix, &local)
        .await
        .expect("the member key is present");
    assert_eq!(found_lease, lease);
    assert_eq!(
        text(&value),
        text(&encoded(&local)),
        "the session's value must be restored"
    );
    assert_eq!(session.re_registrations(), 1);
}

#[tokio::test]
async fn healthy_refreshes_write_nothing() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let prefix = unique_prefix("key-healthy");
    let local = node("rakka-0");
    let (_view, mut session) = connected(&etcd, &prefix, &local).await;
    let mut observer = plain_observer(&etcd).await;
    let (_, _, written_at) = own_kv(&mut observer, &prefix, &local)
        .await
        .expect("the member key exists after connect");

    for _ in 0..5 {
        session.refresh().await.expect("a healthy refresh");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let (_, _, still_at) = own_kv(&mut observer, &prefix, &local)
        .await
        .expect("the member key is present");
    assert_eq!(
        still_at, written_at,
        "a healthy refresh wrote the member key"
    );
    assert_eq!(session.re_registrations(), 0);
}

#[tokio::test]
async fn a_lapsed_lease_counts_one_re_registration() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let prefix = unique_prefix("key-lapsed");
    let local = node("rakka-0");
    let (_view, mut session) = connected(&etcd, &prefix, &local).await;
    let mut observer = plain_observer(&etcd).await;
    let lease = session_lease(&mut observer, &prefix, &local).await;

    observer
        .lease_revoke(lease)
        .await
        .expect("revoke the session's lease");

    session.refresh().await.expect("refresh after the lapse");

    let (found_lease, _, _) = own_kv(&mut observer, &prefix, &local)
        .await
        .expect("the member key is back");
    assert_ne!(found_lease, lease, "the key must be under a new lease");
    assert_eq!(
        session.re_registrations(),
        1,
        "the lapsed-lease put and the member check counted the same re-write twice"
    );
}

/// The read still holds this node's key, with a stale value, so a list that
/// kept it beside the session's own node would name this node twice.
#[tokio::test]
async fn a_repair_keeps_peers_and_lists_this_node_once() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let prefix = unique_prefix("key-peers");
    let local = node("rakka-0");
    let peer = node("rakka-1");
    let (view, mut session) = connected(&etcd, &prefix, &local).await;
    let (_peer_view, _peer_session) = connected(&etcd, &prefix, &peer).await;
    let mut observer = plain_observer(&etcd).await;
    let lease = session_lease(&mut observer, &prefix, &local).await;

    let elsewhere = ClusterNode::new(
        NodeId::new("rakka-0", "uid-rakka-0"),
        NodeAddress::new("elsewhere.rakka.svc", 2553),
    );
    observer
        .put(
            key(&prefix, &local),
            encoded(&elsewhere),
            Some(PutOptions::new().with_lease(lease)),
        )
        .await
        .expect("overwrite the key's value");
    session
        .refresh()
        .await
        .expect("refresh after the overwrite");

    let members = view.cached_members();
    let ids: BTreeSet<String> = members.iter().map(|n| n.id().to_string()).collect();
    assert_eq!(members.len(), 2, "{members:?}");
    assert_eq!(
        ids,
        BTreeSet::from([local.id().to_string(), peer.id().to_string()])
    );
    assert!(
        members.contains(&local),
        "this node must be listed as the session holds it, not as the stale value: {members:?}"
    );
    assert!(members.contains(&peer), "{members:?}");
}

#[tokio::test]
async fn a_refused_repair_is_an_error_and_the_next_refresh_repairs() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let root_password = enable_auth(&etcd).await;
    let prefix = unique_prefix("key-refused");
    add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &prefix).await;
    let local = node("rakka-0");
    let (view, mut session) = connect(
        EtcdDiscoveryConfig::new([etcd.endpoint()])
            .with_prefix(prefix.clone())
            .with_lease_ttl_seconds(10)
            .with_login("env-a", "pass-a-111"),
        &local,
    )
    .await
    .expect("the node connects");

    // A peer that joins after the last good snapshot: a failed refresh must
    // not let it into the cache, and the next good one must.
    let mut root = root_client(&etcd, &root_password).await;
    let peer = node("rakka-1");
    root.put(key(&prefix, &peer), encoded(&peer), None)
        .await
        .expect("root registers a peer");
    root.role_grant_permission(
        "env-a-role",
        Permission::read(prefix.as_str()).with_prefix(),
    )
    .await
    .expect("make the role read-only");
    root.delete(key(&prefix, &local), None)
        .await
        .expect("delete the member key");

    let refused = session
        .refresh()
        .await
        .expect_err("a read-only role cannot put the member key back");
    let text = refused.to_string();
    assert!(text.contains("member re-register failed"), "{text}");
    assert!(text.contains("permission denied"), "{text}");
    assert!(
        !view.cached_members().iter().any(|n| n.id() == peer.id()),
        "a failed repair must leave the last snapshot in place, not the read it made"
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
        own_kv(&mut root, &prefix, &local).await.is_some(),
        "refresh returned Ok, but the member key is not back"
    );
    assert_eq!(session.re_registrations(), 1);
    assert!(
        view.cached_members().iter().any(|n| n.id() == peer.id()),
        "the refresh that repaired must cache the read it made"
    );
}
