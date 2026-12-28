//! Networked cluster node runtime integration tests.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use rakka_cluster::{
    ClusterNode, ClusterRuntime, ClusterSettings, DiscoverySnapshot, MembershipConfig,
    MembershipState, NodeAddress, NodeId, StaticDiscovery,
};
use rakka_core::{
    actor_future, Actor, ActorAction, ActorContext, ActorFuture, ActorOptions, ActorSystem, ReplyTo,
};
use rakka_remote::{
    RemoteRequestError, SerializationRegistry, TcpRemoteConnectionLifecycle,
    TcpRemoteTransportConfig, TcpRemoteTransportError,
};
use rakka_sharding::{
    ClusterNodeRuntime, ClusterNodeRuntimeBuilder, ClusterNodeRuntimeError, ClusterSharding,
    Entity, EntityContext, EntityDeliveryFailure, EntityId, EntityRef, EntityTellError, EntityType,
    EntityTypeKey, LocalEntityContext, LocalEntityRoute, RemoteEntityAskError, RoutedEntityMessage,
    ShardHandoffState, ShardMoveReason, ShardRegion, ShardingConfig, REMOTE_ASK_REPLY_DROPPED_CODE,
    REMOTE_ASK_REPLY_ENCODE_CODE,
};
use tokio::sync::Notify;

#[derive(Clone, PartialEq, prost::Message)]
struct CartCommand {
    #[prost(string, tag = "1")]
    action: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct CartGet {
    #[prost(string, tag = "1")]
    prefix: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct CartReply {
    #[prost(string, tag = "1")]
    summary: String,
}

enum CartAskCommand {
    Get {
        prefix: String,
        reply_to: ReplyTo<CartReply>,
    },
}

struct NotifyingCartEntity {
    context: LocalEntityContext,
    delivered: tokio::sync::mpsc::UnboundedSender<(String, String)>,
}

/// Reports a command, then holds it unfinished until `release` is notified when
/// its action is `block`.
struct BlockingCartEntity {
    context: LocalEntityContext,
    delivered: tokio::sync::mpsc::UnboundedSender<(String, String)>,
    release: Arc<Notify>,
}

struct FacadeNotifyingCartEntity {
    context: EntityContext<CartCommand>,
    delivered: tokio::sync::mpsc::UnboundedSender<(String, String)>,
}

struct AskCartEntity {
    context: LocalEntityContext,
}

struct FacadeAskCartEntity {
    context: EntityContext<CartAskCommand>,
}

impl Actor for NotifyingCartEntity {
    type Msg = CartCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        let entity_id = self.context.entity_id().as_str().to_string();
        let delivered = self.delivered.clone();
        actor_future(async move {
            let _ = delivered.send((entity_id, msg.action));
            Ok(ActorAction::Continue)
        })
    }
}

impl Actor for BlockingCartEntity {
    type Msg = CartCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        let entity_id = self.context.entity_id().as_str().to_string();
        let delivered = self.delivered.clone();
        let release = self.release.clone();
        actor_future(async move {
            let blocks = msg.action == "block";
            let _ = delivered.send((entity_id, msg.action));
            if blocks {
                release.notified().await;
            }
            Ok(ActorAction::Continue)
        })
    }
}

impl Actor for FacadeNotifyingCartEntity {
    type Msg = CartCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        let entity_id = self.context.entity_id().as_str().to_string();
        let delivered = self.delivered.clone();
        actor_future(async move {
            let _ = delivered.send((entity_id, msg.action));
            Ok(ActorAction::Continue)
        })
    }
}

impl Actor for AskCartEntity {
    type Msg = CartAskCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        let entity_id = self.context.entity_id().as_str().to_string();
        actor_future(async move {
            match msg {
                CartAskCommand::Get { prefix, reply_to } => {
                    let _ = reply_to.reply(CartReply {
                        summary: format!("{entity_id}:{prefix}"),
                    });
                }
            }
            Ok(ActorAction::Continue)
        })
    }
}

/// Answers every ask except one whose prefix is `drop`, whose reply handle is
/// dropped unanswered, or `late-drop`, whose reply handle is dropped unanswered
/// 300 ms later.
struct DroppingCartEntity {
    context: LocalEntityContext,
}

impl Actor for DroppingCartEntity {
    type Msg = CartAskCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        let entity_id = self.context.entity_id().as_str().to_string();
        actor_future(async move {
            match msg {
                CartAskCommand::Get { prefix, reply_to } => match prefix.as_str() {
                    "drop" => drop(reply_to),
                    "late-drop" => {
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(300)).await;
                            drop(reply_to);
                        });
                    }
                    _ => {
                        let _ = reply_to.reply(CartReply {
                            summary: format!("{entity_id}:{prefix}"),
                        });
                    }
                },
            }
            Ok(ActorAction::Continue)
        })
    }
}

impl Actor for FacadeAskCartEntity {
    type Msg = CartAskCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        let entity_id = self.context.entity_id().as_str().to_string();
        actor_future(async move {
            match msg {
                CartAskCommand::Get { prefix, reply_to } => {
                    let _ = reply_to.reply(CartReply {
                        summary: format!("{entity_id}:{prefix}"),
                    });
                }
            }
            Ok(ActorAction::Continue)
        })
    }
}

#[tokio::test]
async fn networked_runtime_routes_remote_tell_over_tcp() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry.clone()).await else {
        return;
    };
    let entity_type = EntityType::new("Cart");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let system_a = ActorSystem::new("networked-tell-node-a");
    let system_b = ActorSystem::new("networked-tell-node-b");
    let (delivered_a, _received_a) = tokio::sync::mpsc::unbounded_channel();
    let (delivered_b, mut received_b) = tokio::sync::mpsc::unbounded_channel();
    let local_route_a = LocalEntityRoute::new(
        node_a.local_node().id().clone(),
        system_a.clone(),
        move |context: LocalEntityContext| NotifyingCartEntity {
            context,
            delivered: delivered_a.clone(),
        },
    );
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        node_a.remote_route(local_route_a),
    );
    let local_route_b = LocalEntityRoute::new(
        node_b.local_node().id().clone(),
        system_b.clone(),
        move |context: LocalEntityContext| NotifyingCartEntity {
            context,
            delivered: delivered_b.clone(),
        },
    );
    let region_b = ShardRegion::new(entity_type.clone(), config, local_route_b);

    node_a
        .register_entity_region(region_a.clone())
        .expect("node a region should register");
    node_b
        .register_entity_region(region_b)
        .expect("node b region should register");
    let update_a = apply_pair_discovery(&mut node_a, &mut node_b);
    assert_eq!(update_a.registered_peers(), 1);
    assert_eq!(node_a.registered_peer_count(), 1);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = EntityRef::<CartCommand>::new(entity_type, entity_id.clone());
    entity
        .tell(
            &region_a,
            CartCommand {
                action: "add-apple".to_string(),
            },
        )
        .expect("remote tell should enqueue");

    let delivered = tokio::time::timeout(Duration::from_secs(1), received_b.recv())
        .await
        .expect("remote tell should arrive")
        .expect("delivery channel should remain open");
    assert_eq!(
        delivered,
        (entity_id.as_str().to_string(), "add-apple".to_string())
    );
    wait_for(|| node_b.transport_snapshot().inbound_envelopes() >= 1).await;

    system_a.shutdown();
    system_b.shutdown();
}

/// A tell its owner refuses, here because the entity's mailbox is full, is lost
/// as at-most-once delivery allows. It costs nothing else: the connection stays
/// open, and the next tell to another entity on that node arrives (issue #329).
#[tokio::test]
async fn a_refused_remote_tell_does_not_cost_the_next_tell_to_another_entity() {
    let Some((mut node_a, mut node_b)) = build_runtime_pair(cart_registry()).await else {
        return;
    };
    let entity_type = EntityType::new("CartRefusedTell");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let system_a = ActorSystem::new("networked-refused-tell-node-a");
    let system_b = ActorSystem::new("networked-refused-tell-node-b");
    let (delivered_a, _received_a) = tokio::sync::mpsc::unbounded_channel();
    let (delivered_b, mut received_b) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let local_route_a = LocalEntityRoute::new(
        node_a.local_node().id().clone(),
        system_a.clone(),
        move |context: LocalEntityContext| NotifyingCartEntity {
            context,
            delivered: delivered_a.clone(),
        },
    );
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        node_a.remote_route(local_route_a),
    );
    let local_route_b =
        LocalEntityRoute::new(node_b.local_node().id().clone(), system_b.clone(), {
            let release = release.clone();
            move |context: LocalEntityContext| BlockingCartEntity {
                context,
                delivered: delivered_b.clone(),
                release: release.clone(),
            }
        })
        .with_actor_options(ActorOptions::default().with_mailbox_capacity(1));
    let region_b = ShardRegion::new(entity_type.clone(), config, local_route_b);
    node_a
        .register_entity_region(region_a.clone())
        .expect("node a region should register");
    node_b
        .register_entity_region(region_b)
        .expect("node b region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let coordinator = node_a
        .sharding()
        .coordinator(&entity_type)
        .expect("coordinator should exist");
    let owned_by_b: Vec<EntityId> = (0..4096)
        .map(|index| EntityId::new(format!("cart-{index}")))
        .filter(|entity_id| {
            coordinator
                .owner_for_entity(entity_id)
                .is_ok_and(|owner| owner == node_b.local_node().id())
        })
        .take(2)
        .collect();
    let [busy, other] = owned_by_b.as_slice() else {
        panic!("expected two entities on node b");
    };
    let tell = |entity_id: &EntityId, action: &str| {
        EntityRef::<CartCommand>::new(entity_type.clone(), entity_id.clone())
            .tell(
                &region_a,
                CartCommand {
                    action: action.to_string(),
                },
            )
            .expect("remote tell should enqueue");
    };

    // The busy entity handles one command and holds one: the third is refused.
    tell(busy, "block");
    let blocked = tokio::time::timeout(Duration::from_secs(1), received_b.recv())
        .await
        .expect("the first tell should arrive")
        .expect("delivery channel should remain open");
    assert_eq!(blocked, (busy.as_str().to_string(), "block".to_string()));
    tell(busy, "held");
    tell(busy, "refused");
    wait_for(|| node_b.transport_snapshot().inbound_failures() == 1).await;

    tell(other, "innocent");
    let innocent = tokio::time::timeout(Duration::from_secs(1), received_b.recv())
        .await
        .expect("the tell after a refused one should arrive")
        .expect("delivery channel should remain open");
    assert_eq!(
        innocent,
        (other.as_str().to_string(), "innocent".to_string())
    );
    let snapshot = node_b.transport_snapshot();
    assert_eq!(snapshot.inbound_connections(), 1, "node a reconnected");
    assert_eq!(snapshot.inbound_failures(), 1);

    release.notify_one();
    let held = tokio::time::timeout(Duration::from_secs(1), received_b.recv())
        .await
        .expect("the held tell should be handled")
        .expect("delivery channel should remain open");
    assert_eq!(held, (busy.as_str().to_string(), "held".to_string()));

    system_a.shutdown();
    system_b.shutdown();
}

#[tokio::test]
async fn networked_runtime_routes_remote_ask_reply_over_tcp() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let entity_type = EntityType::new("CartAsk");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        |_message: RoutedEntityMessage<CartAskCommand>| Ok(()),
    );
    let system_b = ActorSystem::new("networked-ask-node-b");
    let route_b = LocalEntityRoute::new(
        node_b.local_node().id().clone(),
        system_b.clone(),
        |context: LocalEntityContext| AskCartEntity { context },
    );
    let region_b = ShardRegion::new(entity_type.clone(), config, route_b);

    node_a
        .register_region(region_a.clone())
        .expect("node a owner cache region should register");
    node_b
        .register_entity_ask_region::<CartGet, CartAskCommand, CartReply, _>(
            region_b,
            |request, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node b ask region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = EntityRef::<CartAskCommand>::new(entity_type, entity_id.clone());
    let reply: CartReply = node_a
        .ask_client()
        .ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(1),
        )
        .await
        .expect("remote ask should receive reply");

    assert_eq!(reply.summary, format!("{}:total", entity_id.as_str()));
    assert_eq!(node_a.requests().pending_count(), 0);
    wait_for(|| node_a.transport_snapshot().inbound_envelopes() >= 1).await;

    system_b.shutdown();
}

#[tokio::test]
async fn networked_runtime_answers_rejected_remote_ask_and_keeps_connection() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let entity_type = EntityType::new("CartAskRejected");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        |_message: RoutedEntityMessage<CartAskCommand>| Ok(()),
    );
    let system_b = ActorSystem::new("networked-ask-rejected-node-b");
    let route_b = LocalEntityRoute::new(
        node_b.local_node().id().clone(),
        system_b.clone(),
        |context: LocalEntityContext| AskCartEntity { context },
    );
    let region_b = ShardRegion::new(entity_type.clone(), config.clone(), route_b.clone());

    node_a
        .register_region(region_a.clone())
        .expect("node a owner cache region should register");
    node_b
        .register_entity_ask_region::<CartGet, CartAskCommand, CartReply, _>(
            region_b,
            |request, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node b ask region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = EntityRef::<CartAskCommand>::new(entity_type, entity_id.clone());
    let shard = entity.shard_id(&config);
    let _draining = route_b.mark_shard_draining(shard);

    let outcome: Result<Result<CartReply, RemoteEntityAskError>, _> = tokio::time::timeout(
        Duration::from_secs(1),
        node_a.ask_client().ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(5),
        ),
    )
    .await;
    let error = outcome
        .expect("owner should answer the rejected ask well within its timeout")
        .unwrap_err();
    assert!(
        matches!(
            &error,
            RemoteEntityAskError::Reply {
                error: RemoteRequestError::Rejected { code, .. },
            } if code == "entity-shard-handoff"
        ),
        "unexpected error: {error:?}"
    );
    wait_for(|| node_b.transport_snapshot().inbound_envelopes() >= 1).await;
    let connections_after_rejection = node_b.transport_snapshot().inbound_connections();

    let _owning = route_b.mark_shard_owning(shard);
    let reply: CartReply = node_a
        .ask_client()
        .ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(1),
        )
        .await
        .expect("remote ask should receive reply once the shard is owning again");
    assert_eq!(reply.summary, format!("{}:total", entity_id.as_str()));
    wait_for(|| node_b.transport_snapshot().inbound_envelopes() >= 2).await;

    assert_eq!(
        node_b.transport_snapshot().inbound_connections(),
        connections_after_rejection,
        "the requester had to reconnect after the rejection"
    );
    assert_eq!(node_b.transport_snapshot().inbound_failures(), 0);
    assert_eq!(node_a.requests().pending_count(), 0);

    system_b.shutdown();
}

#[tokio::test]
async fn networked_facade_routes_remote_tell_over_tcp() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let entity_type = EntityType::new("FacadeCart");
    let key = EntityTypeKey::<CartCommand>::new(entity_type.as_str())
        .with_number_of_shards(8)
        .expect("valid sharding config");
    let system_a = ActorSystem::new("networked-facade-tell-node-a");
    let system_b = ActorSystem::new("networked-facade-tell-node-b");
    let sharding_a =
        ClusterSharding::for_node_runtime(&system_a, &node_a).expect("facade should initialize");
    let sharding_b =
        ClusterSharding::for_node_runtime(&system_b, &node_b).expect("facade should initialize");
    let (delivered_a, _received_a) = tokio::sync::mpsc::unbounded_channel();
    let (delivered_b, mut received_b) = tokio::sync::mpsc::unbounded_channel();
    let registration_a = sharding_a
        .init_remote(
            &mut node_a,
            Entity::of(key.clone(), move |context: EntityContext<CartCommand>| {
                FacadeNotifyingCartEntity {
                    context,
                    delivered: delivered_a.clone(),
                }
            }),
        )
        .expect("node a facade region should register");
    let registration_b = sharding_b
        .init_remote(
            &mut node_b,
            Entity::of(key.clone(), move |context: EntityContext<CartCommand>| {
                FacadeNotifyingCartEntity {
                    context,
                    delivered: delivered_b.clone(),
                }
            }),
        )
        .expect("node b facade region should register");

    apply_pair_discovery(&mut node_a, &mut node_b);
    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = sharding_a
        .entity_ref_for(&key, entity_id.as_str())
        .expect("facade entity ref should resolve");

    entity
        .tell(CartCommand {
            action: "add-apple".to_string(),
        })
        .expect("facade remote tell should enqueue");

    let delivered = tokio::time::timeout(Duration::from_secs(1), received_b.recv())
        .await
        .expect("facade remote tell should arrive")
        .expect("delivery channel should remain open");
    assert_eq!(
        delivered,
        (entity_id.as_str().to_string(), "add-apple".to_string())
    );
    assert_eq!(
        sharding_a
            .registration_state(registration_a.key())
            .expect("node a state")
            .local_entity_count(),
        0
    );
    assert_eq!(
        sharding_b
            .registration_state(registration_b.key())
            .expect("node b state")
            .local_entity_count(),
        1
    );
    wait_for(|| node_b.transport_snapshot().inbound_envelopes() >= 1).await;

    system_a.shutdown();
    system_b.shutdown();
}

#[tokio::test]
async fn networked_facade_routes_remote_ask_reply_over_tcp() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let entity_type = EntityType::new("FacadeCartAsk");
    let key = EntityTypeKey::<CartAskCommand>::new(entity_type.as_str())
        .with_number_of_shards(8)
        .expect("valid sharding config");
    let system_a = ActorSystem::new("networked-facade-ask-node-a");
    let system_b = ActorSystem::new("networked-facade-ask-node-b");
    let sharding_a =
        ClusterSharding::for_node_runtime(&system_a, &node_a).expect("facade should initialize");
    let sharding_b =
        ClusterSharding::for_node_runtime(&system_b, &node_b).expect("facade should initialize");

    sharding_a
        .init_remote_with_ask(
            &mut node_a,
            Entity::of(key.clone(), |context: EntityContext<CartAskCommand>| {
                FacadeAskCartEntity { context }
            }),
            |request: CartGet, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node a facade ask region should register");
    sharding_b
        .init_remote_with_ask(
            &mut node_b,
            Entity::of(key.clone(), |context: EntityContext<CartAskCommand>| {
                FacadeAskCartEntity { context }
            }),
            |request: CartGet, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node b facade ask region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = sharding_a
        .entity_ref_for(&key, entity_id.as_str())
        .expect("facade ask entity ref should resolve");
    let reply: CartReply = entity
        .remote_ask(
            &node_a.ask_client(),
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(1),
        )
        .await
        .expect("facade remote ask should receive reply");

    assert_eq!(reply.summary, format!("{}:total", entity_id.as_str()));
    assert_eq!(node_a.requests().pending_count(), 0);
    wait_for(|| node_a.transport_snapshot().inbound_envelopes() >= 1).await;

    system_a.shutdown();
    system_b.shutdown();
}

#[tokio::test]
async fn networked_facade_reports_missing_serializer_without_losing_message() {
    let Some((mut node_a, mut node_b)) = build_runtime_pair(SerializationRegistry::new()).await
    else {
        return;
    };
    let entity_type = EntityType::new("FacadeCartMissingCodec");
    let key = EntityTypeKey::<CartCommand>::new(entity_type.as_str())
        .with_number_of_shards(8)
        .expect("valid sharding config");
    let system_a = ActorSystem::new("networked-facade-missing-codec-node-a");
    let system_b = ActorSystem::new("networked-facade-missing-codec-node-b");
    let sharding_a =
        ClusterSharding::for_node_runtime(&system_a, &node_a).expect("facade should initialize");
    let sharding_b =
        ClusterSharding::for_node_runtime(&system_b, &node_b).expect("facade should initialize");
    let (delivered_a, _received_a) = tokio::sync::mpsc::unbounded_channel();
    let (delivered_b, _received_b) = tokio::sync::mpsc::unbounded_channel();

    sharding_a
        .init_remote(
            &mut node_a,
            Entity::of(key.clone(), move |context: EntityContext<CartCommand>| {
                FacadeNotifyingCartEntity {
                    context,
                    delivered: delivered_a.clone(),
                }
            }),
        )
        .expect("node a facade region should register");
    sharding_b
        .init_remote(
            &mut node_b,
            Entity::of(key.clone(), move |context: EntityContext<CartCommand>| {
                FacadeNotifyingCartEntity {
                    context,
                    delivered: delivered_b.clone(),
                }
            }),
        )
        .expect("node b facade region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = sharding_a
        .entity_ref_for(&key, entity_id.as_str())
        .expect("facade entity ref should resolve");
    let error = entity
        .tell(CartCommand {
            action: "add-apple".to_string(),
        })
        .expect_err("missing codec should fail before remote send");

    match error {
        EntityTellError::Delivery {
            message,
            failure: EntityDeliveryFailure::RemoteEncode(_),
        } => assert_eq!(message.action, "add-apple"),
        _other => panic!("unexpected tell error"),
    }

    system_a.shutdown();
    system_b.shutdown();
}

#[tokio::test]
async fn networked_facade_refreshes_ownership_after_leaving_handoff() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let node_b_id = node_b.local_node().id().clone();
    let entity_type = EntityType::new("FacadeCartLeave");
    let key = EntityTypeKey::<CartCommand>::new(entity_type.as_str())
        .with_number_of_shards(8)
        .expect("valid sharding config");
    let system_a = ActorSystem::new("networked-facade-leave-node-a");
    let system_b = ActorSystem::new("networked-facade-leave-node-b");
    let sharding_a =
        ClusterSharding::for_node_runtime(&system_a, &node_a).expect("facade should initialize");
    let sharding_b =
        ClusterSharding::for_node_runtime(&system_b, &node_b).expect("facade should initialize");
    let (delivered_a, mut received_a) = tokio::sync::mpsc::unbounded_channel();
    let (delivered_b, mut received_b) = tokio::sync::mpsc::unbounded_channel();
    let registration_a = sharding_a
        .init_remote(
            &mut node_a,
            Entity::of(key.clone(), move |context: EntityContext<CartCommand>| {
                FacadeNotifyingCartEntity {
                    context,
                    delivered: delivered_a.clone(),
                }
            }),
        )
        .expect("node a facade region should register");
    let registration_b = sharding_b
        .init_remote(
            &mut node_b,
            Entity::of(key.clone(), move |context: EntityContext<CartCommand>| {
                FacadeNotifyingCartEntity {
                    context,
                    delivered: delivered_b.clone(),
                }
            }),
        )
        .expect("node b facade region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b_id.logical_id());
    let entity = sharding_a
        .entity_ref_for(&key, entity_id.as_str())
        .expect("facade entity ref should resolve");
    let shard_id = entity
        .entity_ref()
        .shard_id(registration_a.region().config());
    entity
        .tell(CartCommand {
            action: "before-leave".to_string(),
        })
        .expect("initial facade remote tell should enqueue");
    let _delivered_b = tokio::time::timeout(Duration::from_secs(1), received_b.recv())
        .await
        .expect("initial remote tell should arrive");

    let update_b = node_b
        .mark_leaving(&node_b_id, 3)
        .expect("node b should begin graceful leave");
    let _update_a = node_a
        .mark_leaving(&node_b_id, 3)
        .expect("node a should observe node b leaving");
    assert!(update_b.sharding().handoffs().iter().any(|handoff| {
        handoff.shard().entity_type() == &entity_type
            && handoff.state() == ShardHandoffState::Transferring
            && handoff.reason() == ShardMoveReason::GracefulLeave
            && handoff.stopped_entities() == 1
    }));
    assert_eq!(
        registration_b.region().shard_handoff_state(shard_id),
        Some(ShardHandoffState::Transferring)
    );

    entity
        .tell(CartCommand {
            action: "after-leave".to_string(),
        })
        .expect("post-handoff facade tell should route locally");
    let delivered_a = tokio::time::timeout(Duration::from_secs(1), received_a.recv())
        .await
        .expect("post-handoff local tell should arrive")
        .expect("delivery channel should remain open");
    assert_eq!(
        delivered_a,
        (entity_id.as_str().to_string(), "after-leave".to_string())
    );

    system_a.shutdown();
    system_b.shutdown();
}

#[tokio::test]
async fn networked_runtime_refreshes_ownership_after_leaving_handoff() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let node_b_id = node_b.local_node().id().clone();
    let entity_type = EntityType::new("CartLeave");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let system_a = ActorSystem::new("networked-leave-node-a");
    let system_b = ActorSystem::new("networked-leave-node-b");
    let (delivered_a, mut received_a) = tokio::sync::mpsc::unbounded_channel();
    let (delivered_b, mut received_b) = tokio::sync::mpsc::unbounded_channel();
    let local_route_a = LocalEntityRoute::new(
        node_a.local_node().id().clone(),
        system_a.clone(),
        move |context: LocalEntityContext| NotifyingCartEntity {
            context,
            delivered: delivered_a.clone(),
        },
    );
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        node_a.remote_route(local_route_a),
    );
    let local_route_b = LocalEntityRoute::new(
        node_b.local_node().id().clone(),
        system_b.clone(),
        move |context: LocalEntityContext| NotifyingCartEntity {
            context,
            delivered: delivered_b.clone(),
        },
    );
    let region_b = ShardRegion::new(entity_type.clone(), config, local_route_b.clone());

    node_a
        .register_entity_region(region_a.clone())
        .expect("node a region should register");
    node_b
        .register_entity_region(region_b.clone())
        .expect("node b region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b_id.logical_id());
    let entity = EntityRef::<CartCommand>::new(entity_type.clone(), entity_id.clone());
    let shard_id = entity.shard_id(region_a.config());
    entity
        .tell(
            &region_a,
            CartCommand {
                action: "before-leave".to_string(),
            },
        )
        .expect("initial remote tell should enqueue");
    let _delivered_b = tokio::time::timeout(Duration::from_secs(1), received_b.recv())
        .await
        .expect("initial remote tell should arrive");

    let update_b = node_b
        .mark_leaving(&node_b_id, 3)
        .expect("node b should begin graceful leave");
    let _update_a = node_a
        .mark_leaving(&node_b_id, 3)
        .expect("node a should observe node b leaving");
    assert!(update_b.sharding().handoffs().iter().any(|handoff| {
        handoff.shard().entity_type() == &entity_type
            && handoff.state() == ShardHandoffState::Transferring
            && handoff.reason() == ShardMoveReason::GracefulLeave
            && handoff.stopped_entities() == 1
    }));
    assert_eq!(
        region_b.shard_handoff_state(shard_id),
        Some(ShardHandoffState::Transferring)
    );
    assert_eq!(
        node_a
            .sharding()
            .coordinator(&entity_type)
            .expect("node a coordinator")
            .owner_for_shard(shard_id)
            .expect("shard owner")
            .logical_id(),
        node_a.local_node().id().logical_id()
    );

    entity
        .tell(
            &region_a,
            CartCommand {
                action: "after-leave".to_string(),
            },
        )
        .expect("post-handoff tell should route locally");
    let delivered_a = tokio::time::timeout(Duration::from_secs(1), received_a.recv())
        .await
        .expect("post-handoff local tell should arrive")
        .expect("delivery channel should remain open");
    assert_eq!(
        delivered_a,
        (entity_id.as_str().to_string(), "after-leave".to_string())
    );

    system_a.shutdown();
    system_b.shutdown();
}

#[tokio::test]
async fn networked_runtime_records_unreachable_remote_delivery_failure() {
    let registry = cart_registry();
    let Some(mut node_a) = build_runtime("rakka-0", "uid-a", registry).await else {
        return;
    };
    let Some(remote_port) = unused_port() else {
        return;
    };
    let remote = node("rakka-1", "uid-b", remote_port);
    let remote_id = remote.id().clone();
    let entity_type = EntityType::new("CartMissing");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let system_a = ActorSystem::new("networked-missing-node-a");
    let (delivered_a, _received_a) = tokio::sync::mpsc::unbounded_channel();
    let local_route_a = LocalEntityRoute::new(
        node_a.local_node().id().clone(),
        system_a.clone(),
        move |context: LocalEntityContext| NotifyingCartEntity {
            context,
            delivered: delivered_a.clone(),
        },
    );
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config,
        node_a.remote_route(local_route_a),
    );
    node_a
        .register_entity_region(region_a.clone())
        .expect("node a region should register");
    node_a
        .apply_discovery(DiscoverySnapshot::new(
            "network-runtime-test",
            1,
            [node_a.local_node().clone(), remote.clone()],
        ))
        .expect("discovery should register missing remote peer");

    let entity_id = entity_owned_by(&node_a, &entity_type, remote_id.logical_id());
    let entity = EntityRef::<CartCommand>::new(entity_type, entity_id);
    entity
        .tell(
            &region_a,
            CartCommand {
                action: "lost".to_string(),
            },
        )
        .expect("at-most-once send should enqueue before async connect failure");

    wait_for(|| {
        node_a
            .transport()
            .peer_snapshot(&remote_id)
            .is_some_and(|snapshot| {
                snapshot.failures() > 0
                    && snapshot.lifecycle() == TcpRemoteConnectionLifecycle::Failed
            })
    })
    .await;

    system_a.shutdown();
}

#[tokio::test]
async fn networked_runtime_can_mirror_cluster_facade_state() {
    let registry = cart_registry();
    let Some(mut runtime) = build_runtime("rakka-0", "uid-a", registry).await else {
        return;
    };
    let Some(remote_port) = unused_port() else {
        return;
    };
    let remote = node("rakka-1", "uid-b", remote_port);
    let cluster_runtime = ClusterRuntime::from_settings(
        ClusterSettings::new(runtime.local_node().clone()).with_min_contact_points(2),
    );
    let discovery = StaticDiscovery::new([runtime.local_node().clone(), remote.clone()]);
    cluster_runtime
        .poll_discovery(&discovery, 1)
        .expect("facade discovery should form cluster");

    let state = cluster_runtime.cluster().state();
    let updates = runtime
        .apply_cluster_state(&state)
        .expect("node runtime should mirror facade state");
    assert!(!updates.is_empty());
    assert_eq!(
        runtime
            .sharding()
            .membership()
            .member(remote.id())
            .expect("remote member")
            .state(),
        MembershipState::Up
    );
    assert_eq!(runtime.registered_peer_count(), 1);

    cluster_runtime
        .cluster()
        .manager()
        .leave(remote.id())
        .expect("remote should leave through facade");
    let state = cluster_runtime.cluster().state();
    runtime
        .apply_cluster_state(&state)
        .expect("leaving state should mirror");
    assert_eq!(
        runtime
            .sharding()
            .membership()
            .member(remote.id())
            .expect("remote member")
            .state(),
        MembershipState::Leaving
    );

    cluster_runtime
        .cluster()
        .manager()
        .down(remote.id())
        .expect("remote should down through facade");
    let state = cluster_runtime.cluster().state();
    runtime
        .apply_cluster_state(&state)
        .expect("down state should mirror");
    assert_eq!(
        runtime
            .sharding()
            .membership()
            .member(remote.id())
            .expect("remote member")
            .state(),
        MembershipState::Down
    );
}

/// A node runtime mirroring a facade whose remote member was downed, with the
/// down already mirrored once.
async fn mirrored_down_member() -> Option<(
    ClusterNodeRuntime,
    ClusterRuntime,
    StaticDiscovery,
    ClusterNode,
)> {
    let mut runtime = build_runtime("rakka-0", "uid-a", cart_registry()).await?;
    let remote = node("rakka-1", "uid-b", unused_port()?);
    let cluster_runtime = ClusterRuntime::from_settings(
        ClusterSettings::new(runtime.local_node().clone()).with_min_contact_points(2),
    );
    let discovery = StaticDiscovery::new([runtime.local_node().clone(), remote.clone()]);
    cluster_runtime
        .poll_discovery(&discovery, 1)
        .expect("facade discovery should form cluster");
    runtime
        .apply_cluster_state(&cluster_runtime.cluster().state())
        .expect("node runtime should mirror facade state");
    cluster_runtime
        .cluster()
        .manager()
        .down(remote.id())
        .expect("remote should down through facade");
    runtime
        .apply_cluster_state(&cluster_runtime.cluster().state())
        .expect("down state should mirror");
    assert_eq!(member_state(&runtime, remote.id()), MembershipState::Down);
    Some((runtime, cluster_runtime, discovery, remote))
}

fn member_state(runtime: &ClusterNodeRuntime, node_id: &NodeId) -> MembershipState {
    runtime
        .sharding()
        .membership()
        .member(node_id)
        .expect("a known member")
        .state()
}

#[tokio::test]
async fn mirroring_a_down_member_twice_changes_nothing() {
    let Some((mut runtime, cluster_runtime, _discovery, remote)) = mirrored_down_member().await
    else {
        return;
    };

    let updates = runtime
        .apply_cluster_state(&cluster_runtime.cluster().state())
        .expect("a second pass should mirror");

    let events = updates
        .iter()
        .flat_map(|update| update.sharding().membership_events().to_vec())
        .collect::<Vec<_>>();
    assert!(
        events.is_empty(),
        "a second pass changes nothing: {events:?}"
    );
    assert_eq!(member_state(&runtime, remote.id()), MembershipState::Down);
}

#[tokio::test]
async fn mirroring_a_down_member_twice_changes_nothing_async() {
    let Some((mut runtime, cluster_runtime, _discovery, remote)) = mirrored_down_member().await
    else {
        return;
    };

    let updates = runtime
        .apply_cluster_state_async(&cluster_runtime.cluster().state())
        .await
        .expect("a second async pass should mirror");

    let events = updates
        .iter()
        .flat_map(|update| update.sharding().membership_events().to_vec())
        .collect::<Vec<_>>();
    assert!(
        events.is_empty(),
        "a second pass changes nothing: {events:?}"
    );
    assert_eq!(member_state(&runtime, remote.id()), MembershipState::Down);
}

#[tokio::test]
async fn the_mirror_takes_back_a_member_the_facade_takes_back() {
    let Some((mut runtime, cluster_runtime, discovery, remote)) = mirrored_down_member().await
    else {
        return;
    };
    let update = cluster_runtime
        .poll_discovery(&discovery, 2)
        .expect("the facade takes the member back");
    assert_eq!(
        update.state().member(remote.id()).expect("remote").state(),
        MembershipState::Up
    );

    runtime
        .apply_cluster_state(&cluster_runtime.cluster().state())
        .expect("the rejoin should mirror");

    assert_eq!(member_state(&runtime, remote.id()), MembershipState::Up);
}

/// A node runtime that has mirrored nothing yet, and a facade where one peer is
/// already `Down` and a peer that sorts after it is `Leaving`.
async fn facade_with_an_unseen_down_member(
) -> Option<(ClusterNodeRuntime, ClusterRuntime, ClusterNode, ClusterNode)> {
    let runtime = build_runtime("rakka-0", "uid-a", cart_registry()).await?;
    let downed = node("rakka-1", "uid-b", unused_port()?);
    let leaving = node("rakka-2", "uid-c", unused_port()?);
    let cluster_runtime = ClusterRuntime::from_settings(
        ClusterSettings::new(runtime.local_node().clone()).with_min_contact_points(2),
    );
    cluster_runtime
        .poll_discovery(
            &StaticDiscovery::new([
                runtime.local_node().clone(),
                downed.clone(),
                leaving.clone(),
            ]),
            1,
        )
        .expect("facade discovery should form cluster");
    let manager = cluster_runtime.cluster().manager();
    manager.down(downed.id()).expect("a facade down");
    manager.leave(leaving.id()).expect("a facade leave");
    Some((runtime, cluster_runtime, downed, leaving))
}

#[tokio::test]
async fn mirroring_a_down_member_the_runtime_never_saw() {
    let Some((mut runtime, cluster_runtime, downed, leaving)) =
        facade_with_an_unseen_down_member().await
    else {
        return;
    };

    runtime
        .apply_cluster_state(&cluster_runtime.cluster().state())
        .expect("a down member the runtime never saw is skipped");

    assert!(runtime
        .sharding()
        .membership()
        .member(downed.id())
        .is_none());
    assert_eq!(
        member_state(&runtime, leaving.id()),
        MembershipState::Leaving
    );
}

#[tokio::test]
async fn mirroring_a_down_member_the_runtime_never_saw_async() {
    let Some((mut runtime, cluster_runtime, downed, leaving)) =
        facade_with_an_unseen_down_member().await
    else {
        return;
    };

    runtime
        .apply_cluster_state_async(&cluster_runtime.cluster().state())
        .await
        .expect("a down member the runtime never saw is skipped");

    assert!(runtime
        .sharding()
        .membership()
        .member(downed.id())
        .is_none());
    assert_eq!(
        member_state(&runtime, leaving.id()),
        MembershipState::Leaving
    );
}

#[tokio::test]
async fn networked_ask_whose_reply_is_dropped_fails_promptly() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let entity_type = EntityType::new("CartAskDropped");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        |_message: RoutedEntityMessage<CartAskCommand>| Ok(()),
    );
    let system_b = ActorSystem::new("networked-ask-dropped-node-b");
    let route_b = LocalEntityRoute::new(
        node_b.local_node().id().clone(),
        system_b.clone(),
        |context: LocalEntityContext| DroppingCartEntity { context },
    );
    let region_b = ShardRegion::new(entity_type.clone(), config, route_b);
    node_a
        .register_region(region_a.clone())
        .expect("node a owner cache region should register");
    node_b
        .register_entity_ask_region::<CartGet, CartAskCommand, CartReply, _>(
            region_b,
            |request, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node b ask region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);
    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = EntityRef::<CartAskCommand>::new(entity_type, entity_id.clone());

    let outcome: Result<Result<CartReply, RemoteEntityAskError>, _> = tokio::time::timeout(
        Duration::from_secs(1),
        node_a.ask_client().ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "drop".to_string(),
            },
            Duration::from_secs(5),
        ),
    )
    .await;
    let error = outcome
        .expect("owner should answer the dropped reply well within the ask's timeout")
        .unwrap_err();
    assert!(
        matches!(
            &error,
            RemoteEntityAskError::Reply {
                error: RemoteRequestError::Rejected { code, .. },
            } if code == REMOTE_ASK_REPLY_DROPPED_CODE
        ),
        "unexpected error: {error:?}"
    );
    wait_for(|| node_b.transport_snapshot().inbound_envelopes() >= 1).await;
    let connections_after_failure = node_b.transport_snapshot().inbound_connections();

    let reply: CartReply = node_a
        .ask_client()
        .ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(1),
        )
        .await
        .expect("the next ask is answered");
    assert_eq!(reply.summary, format!("{}:total", entity_id.as_str()));
    assert_eq!(
        node_b.transport_snapshot().inbound_connections(),
        connections_after_failure,
        "the requester had to reconnect after the failure reply"
    );
    assert_eq!(node_a.transport_snapshot().inbound_failures(), 0);
    assert_eq!(node_b.transport_snapshot().inbound_failures(), 0);
    assert_eq!(node_a.requests().pending_count(), 0);

    system_b.shutdown();
}

/// A failure reply that reaches an asker after its timeout is late, like a reply
/// from an entity that answered too slowly: the asker drops it. Rejecting it
/// would close the owner-to-asker connection and lose the owner's next envelope
/// to the asker with it.
#[tokio::test]
async fn networked_ask_failure_reply_after_the_asker_timed_out_is_dropped() {
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let entity_type = EntityType::new("CartAskLateDropped");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        |_message: RoutedEntityMessage<CartAskCommand>| Ok(()),
    );
    let system_b = ActorSystem::new("networked-ask-late-dropped-node-b");
    let route_b = LocalEntityRoute::new(
        node_b.local_node().id().clone(),
        system_b.clone(),
        |context: LocalEntityContext| DroppingCartEntity { context },
    );
    let region_b = ShardRegion::new(entity_type.clone(), config, route_b);
    node_a
        .register_region(region_a.clone())
        .expect("node a owner cache region should register");
    node_b
        .register_entity_ask_region::<CartGet, CartAskCommand, CartReply, _>(
            region_b,
            |request, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node b ask region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);
    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = EntityRef::<CartAskCommand>::new(entity_type, entity_id.clone());
    let envelopes_before = node_a.transport_snapshot().inbound_envelopes();

    let error = node_a
        .ask_client()
        .ask::<CartGet, CartAskCommand, CartReply>(
            &region_a,
            &entity,
            CartGet {
                prefix: "late-drop".to_string(),
            },
            Duration::from_millis(100),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            RemoteEntityAskError::Reply {
                error: RemoteRequestError::Timeout,
            }
        ),
        "unexpected error: {error:?}"
    );
    // The late failure reply arrives about 200 ms after the timeout. The asker
    // counts an envelope only once its handler accepted it.
    wait_for(|| node_a.transport_snapshot().inbound_envelopes() > envelopes_before).await;
    assert_eq!(
        node_a.transport_snapshot().inbound_failures(),
        0,
        "the asker rejected the late failure reply and closed the connection"
    );
    assert_eq!(
        node_a.transport_snapshot().inbound_envelopes(),
        envelopes_before + 1
    );

    let reply: CartReply = node_a
        .ask_client()
        .ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(1),
        )
        .await
        .expect("the owner's next reply is not lost");
    assert_eq!(reply.summary, format!("{}:total", entity_id.as_str()));
    assert_eq!(node_a.requests().pending_count(), 0);

    system_b.shutdown();
}

/// An ask whose caller gives up before the ask's own timeout (an outer deadline
/// here) leaves no pending request, though its reply never comes (issue #330).
#[tokio::test]
async fn an_ask_given_up_before_its_timeout_leaves_no_pending_request() {
    let Some(mut node_a) = build_runtime("rakka-0", "uid-a", cart_registry()).await else {
        return;
    };
    // Node B's port answers nobody, so no reply can remove the request.
    let Some(port) = unused_port() else {
        return;
    };
    let entity_type = EntityType::new("CartAskGivenUp");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config,
        |_message: RoutedEntityMessage<CartAskCommand>| Ok(()),
    );
    node_a
        .register_region(region_a.clone())
        .expect("node a owner cache region should register");
    let nodes = [node_a.local_node().clone(), node("rakka-1", "uid-b", port)];
    node_a
        .apply_discovery(DiscoverySnapshot::new("network-runtime-test", 1, nodes))
        .expect("node a discovery should apply");
    let entity_id = entity_owned_by(&node_a, &entity_type, "rakka-1");
    let entity = EntityRef::<CartAskCommand>::new(entity_type, entity_id);
    let requests = node_a.requests().clone();

    let ask_client = node_a.ask_client();
    let mut ask = Box::pin(ask_client.ask::<CartGet, CartAskCommand, CartReply>(
        &region_a,
        &entity,
        CartGet {
            prefix: "total".to_string(),
        },
        Duration::from_secs(60),
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut ask)
            .await
            .is_err(),
        "the outer deadline should end the ask"
    );
    assert_eq!(requests.pending_count(), 1, "the ask was sent and waits");

    drop(ask);
    assert_eq!(requests.pending_count(), 0);
}

#[tokio::test]
async fn networked_ask_whose_reply_cannot_be_encoded_fails_promptly() {
    let Some(mut node_a) = build_runtime("rakka-0", "uid-a", cart_registry()).await else {
        return;
    };
    let mut owner_registry = SerializationRegistry::new();
    owner_registry
        .register_protobuf::<CartCommand>("rakka.test.CartCommand", 1)
        .expect("cart command codec should register");
    owner_registry
        .register_protobuf::<CartGet>("rakka.test.CartGet", 1)
        .expect("cart get codec should register");
    let Some(mut node_b) = build_runtime("rakka-1", "uid-b", owner_registry).await else {
        return;
    };
    let entity_type = EntityType::new("CartAskUnencodable");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        |_message: RoutedEntityMessage<CartAskCommand>| Ok(()),
    );
    let system_b = ActorSystem::new("networked-ask-unencodable-node-b");
    let route_b = LocalEntityRoute::new(
        node_b.local_node().id().clone(),
        system_b.clone(),
        |context: LocalEntityContext| AskCartEntity { context },
    );
    let region_b = ShardRegion::new(entity_type.clone(), config, route_b);
    node_a
        .register_region(region_a.clone())
        .expect("node a owner cache region should register");
    node_b
        .register_entity_ask_region::<CartGet, CartAskCommand, CartReply, _>(
            region_b,
            |request, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node b ask region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);
    let entity_id = entity_owned_by(&node_a, &entity_type, node_b.local_node().id().logical_id());
    let entity = EntityRef::<CartAskCommand>::new(entity_type, entity_id);

    let outcome: Result<Result<CartReply, RemoteEntityAskError>, _> = tokio::time::timeout(
        Duration::from_secs(1),
        node_a.ask_client().ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(5),
        ),
    )
    .await;
    let error = outcome
        .expect("owner should answer the unencodable reply well within the ask's timeout")
        .unwrap_err();
    assert!(
        matches!(
            &error,
            RemoteEntityAskError::Reply {
                error: RemoteRequestError::Rejected { code, .. },
            } if code == REMOTE_ASK_REPLY_ENCODE_CODE
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(node_a.transport_snapshot().inbound_failures(), 0);
    assert_eq!(node_a.requests().pending_count(), 0);

    system_b.shutdown();
}

async fn build_runtime_pair(
    registry: SerializationRegistry,
) -> Option<(ClusterNodeRuntime, ClusterNodeRuntime)> {
    let node_a = build_runtime("rakka-0", "uid-a", registry.clone()).await?;
    let node_b = build_runtime("rakka-1", "uid-b", registry).await?;
    Some((node_a, node_b))
}

async fn build_runtime(
    logical_id: &str,
    incarnation: &str,
    registry: SerializationRegistry,
) -> Option<ClusterNodeRuntime> {
    match ClusterNodeRuntimeBuilder::new(node(logical_id, incarnation, 0))
        .with_membership_config(membership_config())
        .with_transport_config(tcp_config())
        .with_registry(registry)
        .advertise_bound_addr(true)
        .build()
        .await
    {
        Ok(runtime) => Some(runtime),
        Err(error) if bind_denied(&error) => {
            eprintln!("skipping network runtime test; loopback bind denied: {error}");
            None
        }
        Err(error) => panic!("networked cluster node runtime should bind: {error:?}"),
    }
}

fn apply_pair_discovery(
    node_a: &mut ClusterNodeRuntime,
    node_b: &mut ClusterNodeRuntime,
) -> rakka_sharding::ClusterNodeRuntimeUpdate {
    let nodes = [node_a.local_node().clone(), node_b.local_node().clone()];
    let update_a = node_a
        .apply_discovery(DiscoverySnapshot::new(
            "network-runtime-test",
            1,
            nodes.clone(),
        ))
        .expect("node a discovery should apply");
    let update_b = node_b
        .apply_discovery(DiscoverySnapshot::new("network-runtime-test", 1, nodes))
        .expect("node b discovery should apply");
    assert_eq!(update_b.registered_peers(), 1);
    update_a
}

fn cart_registry() -> SerializationRegistry {
    let mut registry = SerializationRegistry::new();
    registry
        .register_protobuf::<CartCommand>("rakka.test.CartCommand", 1)
        .expect("cart command codec should register");
    registry
        .register_protobuf::<CartGet>("rakka.test.CartGet", 1)
        .expect("cart get codec should register");
    registry
        .register_protobuf::<CartReply>("rakka.test.CartReply", 1)
        .expect("cart reply codec should register");
    registry
}

fn tcp_config() -> TcpRemoteTransportConfig {
    TcpRemoteTransportConfig::new()
        .bind_addr(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))
        .connect_timeout(Duration::from_millis(100))
        .reconnect_backoff(Duration::from_millis(10))
        .idle_timeout(Duration::from_secs(10))
}

fn membership_config() -> MembershipConfig {
    MembershipConfig::new(1, Duration::from_millis(50), Duration::from_millis(100))
}

fn node(logical_id: &str, incarnation: &str, port: u16) -> ClusterNode {
    ClusterNode::new(
        NodeId::new(logical_id, incarnation),
        NodeAddress::new("127.0.0.1", port),
    )
    .with_role("sharded-entity")
}

fn entity_owned_by(
    runtime: &ClusterNodeRuntime,
    entity_type: &EntityType,
    logical_id: &str,
) -> EntityId {
    let coordinator = runtime
        .sharding()
        .coordinator(entity_type)
        .expect("coordinator should exist");
    (0..4096)
        .map(|index| EntityId::new(format!("cart-{index}")))
        .find(|entity_id| {
            coordinator
                .owner_for_entity(entity_id)
                .is_ok_and(|owner| owner.logical_id() == logical_id)
        })
        .expect("expected at least one entity to map to requested owner")
}

fn unused_port() -> Option<u16> {
    let listener = match std::net::TcpListener::bind(("127.0.0.1", 0)) {
        Ok(listener) => listener,
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => {
            eprintln!("skipping network runtime test; unused port probe denied: {error}");
            return None;
        }
        Err(error) => panic!("unused port probe should bind: {error}"),
    };
    Some(
        listener
            .local_addr()
            .expect("local address should exist")
            .port(),
    )
}

fn bind_denied(error: &ClusterNodeRuntimeError) -> bool {
    matches!(
        error,
        ClusterNodeRuntimeError::TcpTransport {
            error: TcpRemoteTransportError::Io { message }
        } if message.contains("Operation not permitted") || message.contains("Permission denied")
    )
}

async fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if condition() {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for condition"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn networked_runtime_answers_an_ask_for_a_shard_it_handed_off_with_entity_not_local() {
    // Node A's owner cache still names node B after B handed the shard off, so
    // the ask reaches a node whose region no longer owns it. B's region would
    // forward the ask, and its local reply handle cannot be encoded, which
    // surfaced as `entity-remote-encode`, a code the asker treats as final.
    // The node answers `entity-not-local` instead: the ask never entered a
    // mailbox, and a retry on a refreshed owner can succeed.
    let registry = cart_registry();
    let Some((mut node_a, mut node_b)) = build_runtime_pair(registry).await else {
        return;
    };
    let node_b_id = node_b.local_node().id().clone();
    let entity_type = EntityType::new("CartAskHandedOff");
    let config = ShardingConfig::new(8).expect("valid sharding config");
    let region_a = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        |_message: RoutedEntityMessage<CartAskCommand>| Ok(()),
    );
    let system_b = ActorSystem::new("networked-ask-handed-off-node-b");
    let route_b = LocalEntityRoute::new(
        node_b_id.clone(),
        system_b.clone(),
        |context: LocalEntityContext| AskCartEntity { context },
    );
    let region_b = ShardRegion::new(
        entity_type.clone(),
        config.clone(),
        node_b.remote_route(route_b.clone()),
    );

    node_a
        .register_region(region_a.clone())
        .expect("node a owner cache region should register");
    node_b
        .register_entity_ask_region::<CartGet, CartAskCommand, CartReply, _>(
            region_b,
            |request, reply_to| CartAskCommand::Get {
                prefix: request.prefix,
                reply_to,
            },
        )
        .expect("node b ask region should register");
    apply_pair_discovery(&mut node_a, &mut node_b);

    let entity_id = entity_owned_by(&node_a, &entity_type, node_b_id.logical_id());
    let entity = EntityRef::<CartAskCommand>::new(entity_type, entity_id.clone());
    let reply: CartReply = node_a
        .ask_client()
        .ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(1),
        )
        .await
        .expect("the owner should answer while it owns the shard");
    assert_eq!(reply.summary, format!("{}:total", entity_id.as_str()));

    // Only node B learns of its own leave; node A keeps routing the entity to B.
    node_b
        .mark_leaving(&node_b_id, 3)
        .expect("node b should begin graceful leave");

    let outcome: Result<Result<CartReply, RemoteEntityAskError>, _> = tokio::time::timeout(
        Duration::from_secs(1),
        node_a.ask_client().ask(
            &region_a,
            &entity,
            CartGet {
                prefix: "total".to_string(),
            },
            Duration::from_secs(5),
        ),
    )
    .await;
    let error = outcome
        .expect("the node should answer the misrouted ask well within its timeout")
        .unwrap_err();
    assert!(
        matches!(
            &error,
            RemoteEntityAskError::Reply {
                error: RemoteRequestError::Rejected { code, .. },
            } if code == "entity-not-local"
        ),
        "unexpected error: {error:?}"
    );
    assert_eq!(node_a.requests().pending_count(), 0);

    system_b.shutdown();
}
