//! `connect`, `refresh`, `leave` and `run` can run in a spawned task, as a
//! discovery loop runs them. The compiler checks this; the test only has to
//! build.

use std::sync::Arc;
use std::time::Duration;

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

fn spawn_run(session: EtcdDiscoverySession) {
    let shutdown = Arc::new(tokio::sync::Notify::new());
    drop(tokio::spawn(session.run(Duration::from_secs(3), shutdown)));
}

#[test]
fn connect_refresh_leave_and_run_can_be_spawned() {
    let _ = (
        spawn_connect as fn(EtcdDiscoveryConfig, ClusterNode),
        spawn_refresh_and_leave as fn(EtcdDiscoverySession),
        spawn_run as fn(EtcdDiscoverySession),
    );
}
