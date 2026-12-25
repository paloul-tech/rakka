//! `connect`, `refresh` and `leave` can run in a spawned task, as a discovery
//! loop runs them. The compiler checks this; the test only has to build.

use rakka_cluster::ClusterNode;
use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig, EtcdDiscoverySession};

fn spawn_connect(config: EtcdDiscoveryConfig, node: ClusterNode) {
    drop(tokio::spawn(async move {
        let _ = connect(config, &node).await;
    }));
}

fn spawn_refresh_and_leave(mut session: EtcdDiscoverySession) {
    drop(tokio::spawn(async move {
        let _ = session.refresh().await;
        let _ = session.leave().await;
    }));
}

#[test]
fn connect_refresh_and_leave_can_be_spawned() {
    let _ = (
        spawn_connect as fn(EtcdDiscoveryConfig, ClusterNode),
        spawn_refresh_and_leave as fn(EtcdDiscoverySession),
    );
}
