//! A node marked `Down` that discovery reports again is taken back, and every
//! node then agrees on who owns each shard (issue #310).

use std::time::Duration;

use rakka_cluster::{
    ClusterMembership, ClusterNode, DiscoverySnapshot, MembershipConfig, MembershipEvent,
    MembershipState, NodeAddress, NodeId,
};
use rakka_sharding::{
    ClusterShardingRuntime, EntityType, RoutedEntityMessage, ShardAssignment, ShardRegion,
    ShardingConfig,
};

struct Ping;

fn node(logical_id: &str, incarnation: &str) -> ClusterNode {
    ClusterNode::new(
        NodeId::new(logical_id, incarnation),
        NodeAddress::new(format!("{logical_id}.rakka.default.svc"), 2552),
    )
}

fn cart() -> EntityType {
    EntityType::new("Cart")
}

/// One node's own view: its membership table and its shard coordinator.
fn view(local: &ClusterNode) -> ClusterShardingRuntime {
    let mut runtime = ClusterShardingRuntime::new(ClusterMembership::new(
        local.clone(),
        MembershipConfig::new(1, Duration::from_millis(50), Duration::from_millis(100)),
    ));
    runtime
        .register_region(ShardRegion::<Ping>::new(
            cart(),
            ShardingConfig::new(12).unwrap(),
            |_message: RoutedEntityMessage<Ping>| Ok(()),
        ))
        .unwrap();
    runtime
}

fn state_of(runtime: &ClusterShardingRuntime, id: &NodeId) -> MembershipState {
    runtime
        .membership()
        .member(id)
        .expect("a known member")
        .state()
}

fn assignments(runtime: &ClusterShardingRuntime) -> Vec<ShardAssignment> {
    runtime
        .coordinator(&cart())
        .expect("a coordinator for Cart")
        .snapshot()
        .assignments()
        .to_vec()
}

#[test]
fn three_nodes_agree_on_every_shard_after_a_down_node_returns() {
    let [a, b, c] = [
        node("rakka-0", "uid-a"),
        node("rakka-1", "uid-b"),
        node("rakka-2", "uid-c"),
    ];
    let (a_id, b_id, c_id) = (a.id().clone(), b.id().clone(), c.id().clone());
    let mut views = [view(&a), view(&b), view(&c)];
    let all = [a.clone(), b.clone(), c.clone()];

    for runtime in &mut views {
        runtime
            .apply_discovery(DiscoverySnapshot::new("test", 1, all.clone()))
            .unwrap();
    }

    // c is cut off: a and b stop seeing it, and it sees no one.
    for now in (11..=201).step_by(10) {
        for runtime in &mut views[..2] {
            runtime
                .apply_discovery(DiscoverySnapshot::new("test", now, [a.clone(), b.clone()]))
                .unwrap();
            runtime.tick(now).unwrap();
        }
        views[2].tick(now).unwrap();
    }
    assert_eq!(state_of(&views[0], &c_id), MembershipState::Down);
    assert_eq!(state_of(&views[1], &c_id), MembershipState::Down);
    assert_eq!(state_of(&views[2], &a_id), MembershipState::Down);
    assert_eq!(state_of(&views[2], &b_id), MembershipState::Down);

    // c comes back under the same id, and everyone sees all three again.
    let mut returned = Vec::new();
    for runtime in &mut views {
        returned.push(
            runtime
                .apply_discovery(DiscoverySnapshot::new("test", 300, all.clone()))
                .unwrap(),
        );
    }
    let a_events = returned[0].membership_events();
    assert!(a_events.contains(&MembershipEvent::MemberRejoined {
        node_id: c_id.clone(),
    }));
    assert!(a_events.contains(&MembershipEvent::MemberUp {
        node_id: c_id.clone(),
    }));

    let owners = views.iter().map(assignments).collect::<Vec<_>>();
    assert_eq!(owners[0].len(), 12);
    assert_eq!(owners[0], owners[1], "a and b agree on every shard");
    assert_eq!(owners[0], owners[2], "a and c agree on every shard");
    assert_eq!(
        owners[0]
            .iter()
            .filter(|assignment| assignment.owner() == &c_id)
            .count(),
        4,
        "and the node that returned owns its share"
    );
}
