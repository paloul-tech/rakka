//! Local entity lifecycle: messages held across a stop, one idle timer per entity,
//! self-stopping entities, and the stop-window hazards of issue #112.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rakka_cluster::{
    ClusterMembership, ClusterNode, DiscoverySnapshot, MembershipConfig, NodeAddress, NodeId,
};
use rakka_core::{
    actor_future, Actor, ActorAction, ActorContext, ActorFuture, ActorOptions, ActorSystem,
    DeadLetterReason, ReplyTo, TerminationReason,
};
use rakka_sharding::{
    ClusterSharding, Entity, EntityContext, EntityDeliveryFailure, EntityId, EntityRef,
    EntityRoute, EntityTellError, EntityType, EntityTypeKey, LocalEntityContext, LocalEntityRoute,
    ShardBufferConfig, ShardCoordinator, ShardHandoffState, ShardRegion, ShardingConfig,
};
use tokio::sync::{mpsc, oneshot, Notify, Semaphore};

mod log_capture;

#[derive(Debug)]
enum LifecycleCommand {
    Record(String),
    Get(ReplyTo<Vec<String>>),
    Passivate,
}

#[derive(Clone)]
struct StopGate {
    entered: mpsc::UnboundedSender<()>,
    release: Arc<Notify>,
}

struct LifecycleEntity {
    incarnation: usize,
    items: Vec<String>,
    log: Arc<Mutex<Vec<(usize, String)>>>,
    stop_gate: Option<StopGate>,
    handle_gate: Option<Arc<Semaphore>>,
}

impl Actor for LifecycleEntity {
    type Msg = LifecycleCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            match msg {
                LifecycleCommand::Record(value) => {
                    if let Some(gate) = &self.handle_gate {
                        gate.acquire().await.expect("handle gate open").forget();
                    }
                    self.log
                        .lock()
                        .unwrap()
                        .push((self.incarnation, value.clone()));
                    self.items.push(value);
                }
                LifecycleCommand::Get(reply_to) => {
                    let _ = reply_to.reply(self.items.clone());
                }
                LifecycleCommand::Passivate => {
                    self.log
                        .lock()
                        .unwrap()
                        .push((self.incarnation, "passivate".to_string()));
                    return Ok(ActorAction::Stop);
                }
            }
            Ok(ActorAction::Continue)
        })
    }

    fn stopped<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _reason: &'a TerminationReason,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            if let Some(gate) = &self.stop_gate {
                let _ = gate.entered.send(());
                gate.release.notified().await;
            }
            Ok(ActorAction::Continue)
        })
    }
}

type LifecycleFactory = Box<dyn Fn(LocalEntityContext) -> LifecycleEntity + Send + Sync>;
type LifecycleRoute = LocalEntityRoute<LifecycleCommand, LifecycleEntity, LifecycleFactory>;

#[derive(Default)]
struct FixtureConfig {
    idle: Option<Duration>,
    mailbox_capacity: Option<usize>,
    stop_gate: bool,
    handle_gate: bool,
}

struct Fixture {
    system: ActorSystem,
    entity_type: EntityType,
    sharding_config: ShardingConfig,
    route: LifecycleRoute,
    region: ShardRegion<LifecycleCommand>,
    log: Arc<Mutex<Vec<(usize, String)>>>,
    incarnations: Arc<AtomicUsize>,
    entered: mpsc::UnboundedReceiver<()>,
    release: Arc<Notify>,
    handle_gate: Option<Arc<Semaphore>>,
}

fn node(logical_id: &str, incarnation: &str) -> ClusterNode {
    ClusterNode::new(
        NodeId::new(logical_id, incarnation),
        NodeAddress::new(format!("{logical_id}.rakka.default.svc"), 2552),
    )
}

fn membership_with_up_nodes(nodes: Vec<ClusterNode>) -> ClusterMembership {
    let local = nodes[0].clone();
    let config = MembershipConfig::new(1, Duration::from_millis(50), Duration::from_millis(100));
    let mut membership = ClusterMembership::new(local, config);
    membership
        .record_discovery(DiscoverySnapshot::new("test", 1, nodes))
        .unwrap();
    for member in membership
        .snapshot()
        .members()
        .iter()
        .map(|member| member.node().id().clone())
        .collect::<Vec<_>>()
    {
        membership.mark_up(&member, 2).unwrap();
    }
    membership
}

fn fixture(name: &str, config: FixtureConfig) -> Fixture {
    let membership = membership_with_up_nodes(vec![node("rakka-0", "uid-a")]);
    let local_node_id = membership.local_node_id().clone();
    let entity_type = EntityType::new("Lifecycle");
    let sharding_config = ShardingConfig::new(4).unwrap();
    let mut coordinator = ShardCoordinator::new(entity_type.clone(), sharding_config.clone());
    coordinator.reconcile(&membership);

    let system = ActorSystem::new(name);
    let log = Arc::new(Mutex::new(Vec::new()));
    let incarnations = Arc::new(AtomicUsize::new(0));
    let (entered_tx, entered) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let handle_gate = config.handle_gate.then(|| Arc::new(Semaphore::new(0)));
    let stop_gate = config.stop_gate.then(|| StopGate {
        entered: entered_tx,
        release: release.clone(),
    });
    let factory: LifecycleFactory = Box::new({
        let log = log.clone();
        let incarnations = incarnations.clone();
        let handle_gate = handle_gate.clone();
        move |_context: LocalEntityContext| LifecycleEntity {
            incarnation: incarnations.fetch_add(1, Ordering::SeqCst) + 1,
            items: Vec::new(),
            log: log.clone(),
            stop_gate: stop_gate.clone(),
            handle_gate: handle_gate.clone(),
        }
    });
    let mut route = LocalEntityRoute::new(local_node_id, system.clone(), factory);
    if let Some(idle) = config.idle {
        route = route.with_idle_passivation(idle);
    }
    if let Some(capacity) = config.mailbox_capacity {
        route = route.with_actor_options(ActorOptions::default().with_mailbox_capacity(capacity));
    }
    let region = ShardRegion::from_snapshot(
        entity_type.clone(),
        sharding_config.clone(),
        &coordinator.snapshot(),
        route.clone(),
    )
    .unwrap();

    Fixture {
        system,
        entity_type,
        sharding_config,
        route,
        region,
        log,
        incarnations,
        entered,
        release,
        handle_gate,
    }
}

impl Fixture {
    fn entity(&self, id: &str) -> EntityRef<LifecycleCommand> {
        self.region.entity_ref(id)
    }

    fn record(
        &self,
        entity: &EntityRef<LifecycleCommand>,
        value: &str,
    ) -> Result<(), EntityTellError<LifecycleCommand>> {
        entity.tell(&self.region, LifecycleCommand::Record(value.to_string()))
    }

    /// Sends a `Get` synchronously (so it is queued at the call site, not on first poll)
    /// and returns the reply receiver.
    fn send_get(&self, entity: &EntityRef<LifecycleCommand>) -> oneshot::Receiver<Vec<String>> {
        let (sender, receiver) = oneshot::channel();
        entity
            .tell(&self.region, LifecycleCommand::Get(ReplyTo::new(sender)))
            .unwrap();
        receiver
    }

    async fn get(&self, entity: &EntityRef<LifecycleCommand>) -> Vec<String> {
        entity
            .ask(&self.region, LifecycleCommand::Get, Duration::from_secs(1))
            .await
            .unwrap()
    }

    async fn await_entered(&mut self) {
        tokio::time::timeout(Duration::from_secs(1), self.entered.recv())
            .await
            .expect("entity should enter its stopped hook")
            .expect("entered channel open");
    }

    fn log(&self) -> Vec<(usize, String)> {
        self.log.lock().unwrap().clone()
    }

    /// Waits until the entity has handled `value` in incarnation `incarnation`, so a
    /// small mailbox has room for the `Get` that follows.
    async fn wait_for_handled(&self, incarnation: usize, value: &str) {
        let wanted = (incarnation, value.to_string());
        for _attempt in 0..200 {
            if self.log.lock().unwrap().contains(&wanted) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("entity never handled {wanted:?}; log = {:?}", self.log());
    }

    fn incarnations(&self) -> usize {
        self.incarnations.load(Ordering::SeqCst)
    }
}

fn log_entries(entries: &[(usize, &str)]) -> Vec<(usize, String)> {
    entries
        .iter()
        .map(|(incarnation, value)| (*incarnation, (*value).to_string()))
        .collect()
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_string()).collect()
}

async fn wait_for_entity_count(route: &LifecycleRoute, expected: usize, within: Duration) {
    let started = tokio::time::Instant::now();
    while started.elapsed() < within {
        if route.entity_count() == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(route.entity_count(), expected);
}

async fn wait_for_active(route: &LifecycleRoute, entity_id: &EntityId) {
    for _attempt in 0..200 {
        if route.entity_actor(entity_id).is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("entity {entity_id} did not become active");
}

async fn reply(receiver: oneshot::Receiver<Vec<String>>) -> Vec<String> {
    tokio::time::timeout(Duration::from_secs(1), receiver)
        .await
        .expect("reply within a second")
        .expect("reply not dropped")
}

#[tokio::test]
async fn message_held_during_idle_stop_is_handled_by_next_incarnation() {
    let mut fixture = fixture(
        "held-idle-stop",
        FixtureConfig {
            idle: Some(Duration::from_millis(20)),
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "first").unwrap();
    fixture.await_entered().await;

    fixture.record(&entity, "held").unwrap();
    let pending = fixture.send_get(&entity);
    fixture.release.notify_one();

    assert_eq!(reply(pending).await, strings(&["held"]));
    assert_eq!(fixture.log(), log_entries(&[(1, "first"), (2, "held")]));
    assert_eq!(fixture.route.entity_count(), 1);
}

#[tokio::test]
async fn held_messages_keep_arrival_order_ahead_of_later_ones() {
    let mut fixture = fixture(
        "held-order",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "zero").unwrap();
    assert!(fixture.route.passivate_entity(entity.entity_id()));
    fixture.await_entered().await;

    fixture.record(&entity, "a").unwrap();
    fixture.record(&entity, "b").unwrap();
    fixture.record(&entity, "c").unwrap();
    fixture.release.notify_one();
    wait_for_active(&fixture.route, entity.entity_id()).await;

    fixture.record(&entity, "d").unwrap();
    assert_eq!(fixture.get(&entity).await, strings(&["a", "b", "c", "d"]));
}

#[tokio::test]
async fn held_messages_are_bounded_by_mailbox_capacity() {
    let mut fixture = fixture(
        "held-bound",
        FixtureConfig {
            mailbox_capacity: Some(2),
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "zero").unwrap();
    assert!(fixture.route.passivate_entity(entity.entity_id()));
    fixture.await_entered().await;

    fixture.record(&entity, "h1").unwrap();
    fixture.record(&entity, "h2").unwrap();
    assert!(matches!(
        fixture.record(&entity, "third"),
        Err(EntityTellError::Delivery {
            failure: EntityDeliveryFailure::MailboxFull,
            message: LifecycleCommand::Record(value),
        }) if value == "third"
    ));

    fixture.release.notify_one();
    fixture.wait_for_handled(2, "h2").await;
    assert_eq!(fixture.get(&entity).await, strings(&["h1", "h2"]));
}

#[tokio::test]
async fn explicit_passivation_queues_stop_message_and_stop_together() {
    let mut fixture = fixture(
        "explicit-passivation",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "a").unwrap();
    assert!(fixture
        .route
        .passivate_entity_with(entity.entity_id(), Some(LifecycleCommand::Passivate)));
    fixture.await_entered().await;
    assert_eq!(fixture.log(), log_entries(&[(1, "a"), (1, "passivate")]));

    assert!(fixture
        .route
        .passivate_entity_with(entity.entity_id(), Some(LifecycleCommand::Passivate)));
    fixture.record(&entity, "b").unwrap();
    fixture.release.notify_one();

    assert_eq!(fixture.get(&entity).await, strings(&["b"]));
    assert_eq!(fixture.incarnations(), 2);
    assert_eq!(
        fixture.log(),
        log_entries(&[(1, "a"), (1, "passivate"), (2, "b")])
    );
}

#[tokio::test]
async fn self_passivating_entity_answers_two_consecutive_asks_without_buffering() {
    let system = ActorSystem::new("facade-no-buffering");
    let sharding = ClusterSharding::get(&system);
    let key = EntityTypeKey::<LifecycleCommand>::new("FacadeLifecycle")
        .with_number_of_shards(4)
        .unwrap();
    let (entered_tx, mut entered) = mpsc::unbounded_channel();
    let release = Arc::new(Notify::new());
    let log = Arc::new(Mutex::new(Vec::new()));
    let stop_gate = StopGate {
        entered: entered_tx,
        release: release.clone(),
    };
    let registration = sharding
        .init(
            Entity::of(key.clone(), {
                let log = log.clone();
                move |_context: EntityContext<LifecycleCommand>| LifecycleEntity {
                    incarnation: 0,
                    items: Vec::new(),
                    log: log.clone(),
                    stop_gate: Some(stop_gate.clone()),
                    handle_gate: None,
                }
            })
            .without_buffering(),
        )
        .unwrap();
    let entity = registration.entity_ref_for("entity-1");

    let first = entity
        .ask(LifecycleCommand::Get, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(first, Vec::<String>::new());
    assert!(sharding
        .passivate_entity_id(&key, &EntityId::new("entity-1"))
        .unwrap());
    tokio::time::timeout(Duration::from_secs(1), entered.recv())
        .await
        .expect("entity should enter its stopped hook")
        .unwrap();

    let (sender, receiver) = oneshot::channel();
    entity
        .tell(LifecycleCommand::Get(ReplyTo::new(sender)))
        .unwrap();
    release.notify_one();

    assert_eq!(reply(receiver).await, Vec::<String>::new());
    system.shutdown();
}

#[tokio::test]
async fn an_idle_entity_with_a_full_mailbox_stops_once_it_has_handled_it() {
    let fixture = fixture(
        "idle-full-mailbox",
        FixtureConfig {
            idle: Some(Duration::from_millis(20)),
            mailbox_capacity: Some(1),
            handle_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "blocked").unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    fixture.record(&entity, "queued").unwrap();
    // Still in its first message, with the second one queued.
    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(1)).await;
    fixture.record(&entity, "after").unwrap();

    fixture.handle_gate.as_ref().unwrap().add_permits(3);
    fixture.wait_for_handled(2, "after").await;
    assert_eq!(fixture.get(&entity).await, strings(&["after"]));
    assert_eq!(fixture.route.entity_count(), 1);
    assert_eq!(
        fixture.log(),
        log_entries(&[(1, "blocked"), (1, "queued"), (2, "after")])
    );
}

#[tokio::test]
async fn self_stopping_entity_drops_queued_messages_as_dead_letters_and_holds_later_ones() {
    let mut fixture = fixture(
        "self-stop",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let mut dead_letters = fixture.system.subscribe_dead_letters();
    let entity = fixture.entity("entity-1");

    entity
        .tell(&fixture.region, LifecycleCommand::Passivate)
        .unwrap();
    fixture.record(&entity, "behind-1").unwrap();
    fixture.record(&entity, "behind-2").unwrap();
    fixture.await_entered().await;

    fixture.record(&entity, "after").unwrap();
    fixture.release.notify_one();
    assert_eq!(fixture.get(&entity).await, strings(&["after"]));

    let mut seen = Vec::new();
    while let Ok(Ok(dead_letter)) =
        tokio::time::timeout(Duration::from_millis(200), dead_letters.recv()).await
    {
        seen.push(dead_letter);
    }
    assert_eq!(seen.len(), 2, "dead letters: {seen:?}");
    assert!(seen
        .iter()
        .all(|dead_letter| dead_letter.reason == DeadLetterReason::MailboxClosed));
}

#[tokio::test]
async fn shard_transfer_refuses_delivery_after_state_flip_and_holds_after_reacquire() {
    let mut fixture = fixture(
        "shard-transfer",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    let shard = entity.shard_id(&fixture.sharding_config);

    fixture.record(&entity, "a").unwrap();
    assert_eq!(fixture.route.mark_shard_transferring(shard), 1);
    fixture.await_entered().await;

    assert!(matches!(
        fixture.record(&entity, "b"),
        Err(EntityTellError::Delivery {
            failure: EntityDeliveryFailure::ShardHandoff {
                state: ShardHandoffState::Transferring,
                ..
            },
            ..
        })
    ));

    fixture.route.mark_shard_acquired(shard);
    fixture.record(&entity, "c").unwrap();
    fixture.release.notify_one();
    assert_eq!(fixture.get(&entity).await, strings(&["c"]));
}

#[tokio::test]
async fn remembered_replay_during_stop_reactivates_entity() {
    let mut fixture = fixture(
        "remembered-replay",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    let shard = entity.shard_id(&fixture.sharding_config);

    fixture.record(&entity, "a").unwrap();
    assert!(fixture.route.passivate_entity(entity.entity_id()));
    fixture.await_entered().await;

    let activated = <LifecycleRoute as EntityRoute<LifecycleCommand>>::activate_entity(
        &fixture.route,
        &fixture.entity_type,
        entity.entity_id(),
        shard,
    )
    .unwrap();
    assert!(activated);

    fixture.release.notify_one();
    wait_for_active(&fixture.route, entity.entity_id()).await;
    assert_eq!(fixture.get(&entity).await, Vec::<String>::new());
    assert_eq!(fixture.incarnations(), 2);
}

#[tokio::test]
async fn delivery_racing_the_watcher_lands_after_held_messages() {
    let mut fixture = fixture(
        "racing-watcher",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "zero").unwrap();
    assert!(fixture.route.passivate_entity(entity.entity_id()));
    fixture.await_entered().await;
    fixture.record(&entity, "h1").unwrap();
    fixture.record(&entity, "h2").unwrap();

    let go = Arc::new(Notify::new());
    let racer = tokio::spawn({
        let go = go.clone();
        let region = fixture.region.clone();
        let entity = entity.clone();
        async move {
            go.notified().await;
            entity
                .tell(&region, LifecycleCommand::Record("late".to_string()))
                .unwrap();
        }
    });
    go.notify_one();
    fixture.release.notify_one();
    racer.await.unwrap();

    assert_eq!(fixture.get(&entity).await, strings(&["h1", "h2", "late"]));
}

#[tokio::test]
async fn held_messages_are_dropped_when_the_system_is_terminating() {
    let mut fixture = fixture(
        "terminating-system",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "zero").unwrap();
    assert!(fixture.route.passivate_entity(entity.entity_id()));
    fixture.await_entered().await;
    fixture.record(&entity, "h1").unwrap();

    let terminate = tokio::spawn({
        let system = fixture.system.clone();
        async move { system.terminate().await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    fixture.release.notify_one();

    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(2)).await;
    terminate.await.unwrap().unwrap();
    assert!(matches!(
        fixture.record(&entity, "later"),
        Err(EntityTellError::Delivery {
            failure: EntityDeliveryFailure::SpawnFailed(_),
            ..
        })
    ));
}

#[tokio::test]
async fn idle_timer_is_one_task_per_entity() {
    let fixture = fixture(
        "one-idle-timer",
        FixtureConfig {
            idle: Some(Duration::from_millis(200)),
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");

    for index in 0..1_000 {
        fixture.record(&entity, &format!("m{index}")).unwrap();
    }
    assert_eq!(fixture.route.armed_idle_timers(), 1);

    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(2)).await;
    assert_eq!(fixture.route.armed_idle_timers(), 0);
}

#[tokio::test]
async fn idle_deadline_extends_on_each_delivery() {
    let fixture = fixture(
        "idle-deadline-extends",
        FixtureConfig {
            idle: Some(Duration::from_millis(50)),
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    let started = tokio::time::Instant::now();

    fixture.record(&entity, "t0").unwrap();
    tokio::time::sleep_until(started + Duration::from_millis(30)).await;
    fixture.record(&entity, "t30").unwrap();
    tokio::time::sleep_until(started + Duration::from_millis(60)).await;
    fixture.record(&entity, "t60").unwrap();
    tokio::time::sleep_until(started + Duration::from_millis(90)).await;
    assert_eq!(fixture.route.entity_count(), 1);

    wait_for_entity_count(&fixture.route, 0, Duration::from_millis(110)).await;
    assert!(started.elapsed() < Duration::from_millis(200));
}

#[tokio::test]
async fn idle_timer_from_a_previous_incarnation_does_not_stop_the_next() {
    let mut fixture = fixture(
        "idle-timer-old-incarnation",
        FixtureConfig {
            idle: Some(Duration::from_millis(100)),
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    let started = tokio::time::Instant::now();

    fixture.record(&entity, "a").unwrap();
    tokio::time::sleep_until(started + Duration::from_millis(20)).await;
    assert!(fixture
        .route
        .passivate_entity_with(entity.entity_id(), None));
    fixture.await_entered().await;
    fixture.record(&entity, "b").unwrap();
    fixture.release.notify_one();
    fixture.wait_for_handled(2, "b").await;

    tokio::time::sleep_until(started + Duration::from_millis(110)).await;
    assert_eq!(fixture.route.entity_count(), 1);
    assert!(fixture.route.entity_actor(entity.entity_id()).is_some());

    wait_for_entity_count(&fixture.route, 0, Duration::from_millis(190)).await;
    assert!(started.elapsed() < Duration::from_millis(300));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_message_is_lost_across_repeated_idle_stops() {
    const ENTITIES: usize = 50;
    const SENDERS: usize = 4;
    const PER_SENDER: usize = 2_500;
    const TOTAL: usize = SENDERS * PER_SENDER;

    let fixture = fixture(
        "stress-idle-stops",
        FixtureConfig {
            idle: Some(Duration::from_millis(1)),
            ..FixtureConfig::default()
        },
    );
    let entities = (0..ENTITIES)
        .map(|index| fixture.entity(&format!("entity-{index}")))
        .collect::<Vec<_>>();

    let mut senders = Vec::new();
    for sender in 0..SENDERS {
        let region = fixture.region.clone();
        let entities = entities.clone();
        senders.push(tokio::spawn(async move {
            let mut refused = 0usize;
            for index in 0..PER_SENDER {
                let sequence = sender * PER_SENDER + index;
                let entity = &entities[sequence % ENTITIES];
                match entity.tell(&region, LifecycleCommand::Record(format!("m{sequence}"))) {
                    Ok(()) => {}
                    Err(EntityTellError::Delivery {
                        failure: EntityDeliveryFailure::MailboxFull,
                        ..
                    }) => refused += 1,
                    Err(other) => panic!("unexpected delivery failure: {other:?}"),
                }
                if index % 97 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            refused
        }));
    }
    let mut refused = 0usize;
    for sender in senders {
        refused += sender.await.unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline
        && fixture.log.lock().unwrap().len() + refused < TOTAL
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let handled = fixture.log.lock().unwrap().len();
    assert_eq!(
        handled + refused,
        TOTAL,
        "handled {handled} + refused {refused} != sent {TOTAL}"
    );
    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(2)).await;
}

#[tokio::test]
async fn shard_transfer_stops_an_entity_whose_mailbox_was_full() {
    let fixture = fixture(
        "shard-transfer-full-mailbox",
        FixtureConfig {
            mailbox_capacity: Some(1),
            handle_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    let shard = entity.shard_id(&fixture.sharding_config);

    fixture.record(&entity, "blocked").unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    fixture.record(&entity, "queued").unwrap();

    let actor = fixture.route.entity_actor(entity.entity_id()).unwrap();

    assert_eq!(fixture.route.mark_shard_transferring(shard), 1);
    assert_eq!(fixture.route.entity_count(), 0);

    fixture.handle_gate.as_ref().unwrap().add_permits(2);
    tokio::time::timeout(Duration::from_secs(2), actor.when_terminated())
        .await
        .expect("the entity stops");
    assert!(fixture.route.entity_actor(entity.entity_id()).is_none());
    assert_eq!(fixture.log(), log_entries(&[(1, "blocked"), (1, "queued")]));
}

#[tokio::test]
async fn a_full_mailbox_refuses_a_stop_message_but_not_a_stop() {
    let fixture = fixture(
        "stop-message-full-mailbox",
        FixtureConfig {
            mailbox_capacity: Some(1),
            handle_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    fixture.record(&entity, "blocked").unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    fixture.record(&entity, "queued").unwrap();
    let actor = fixture.route.entity_actor(entity.entity_id()).unwrap();

    let stop_message = Some(LifecycleCommand::Record("last".into()));
    assert!(!fixture
        .route
        .passivate_entity_with(entity.entity_id(), stop_message));
    assert_eq!(fixture.route.entity_count(), 1, "still active");
    assert!(fixture.route.passivate_entity(entity.entity_id()));

    fixture.handle_gate.as_ref().unwrap().add_permits(3);
    tokio::time::timeout(Duration::from_secs(2), actor.when_terminated())
        .await
        .expect("the entity stops");
    assert_eq!(fixture.log(), log_entries(&[(1, "blocked"), (1, "queued")]));
}

#[test]
fn passivate_entity_outside_a_runtime_does_not_panic() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let fixture = fixture("passivate-outside-runtime", FixtureConfig::default());
    let entity = fixture.entity("entity-1");

    runtime.block_on(async {
        fixture.record(&entity, "a").unwrap();
        assert_eq!(fixture.get(&entity).await, strings(&["a"]));
    });
    let actor = fixture.route.entity_actor(entity.entity_id()).unwrap();

    // Called from a plain thread with no Tokio runtime context.
    assert!(fixture.route.passivate_entity(entity.entity_id()));

    runtime.block_on(async {
        for _attempt in 0..200 {
            if actor.is_terminated() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(actor.is_terminated());
        fixture.record(&entity, "after").unwrap();
        assert_eq!(fixture.get(&entity).await, strings(&["after"]));
        assert_eq!(fixture.incarnations(), 2);
    });
}

#[tokio::test]
async fn dropped_held_messages_warn_without_the_entity_id() {
    let captured = log_capture::install();
    let mut fixture = fixture(
        "warn-without-entity-id",
        FixtureConfig {
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    let shard = entity.shard_id(&fixture.sharding_config);

    fixture.record(&entity, "a").unwrap();
    assert!(fixture.route.passivate_entity(entity.entity_id()));
    fixture.await_entered().await;
    fixture.record(&entity, "held").unwrap();
    assert_eq!(fixture.route.mark_shard_transferring(shard), 0);
    fixture.release.notify_one();
    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(1)).await;

    let lines = captured.lines_containing("held entity messages dropped");
    let line = lines
        .iter()
        .find(|line| line.contains("warn-without-entity-id") || line.contains("dropped=1"))
        .unwrap_or_else(|| panic!("no drop warning captured; log = {}", captured.text()));
    assert!(line.contains("entity_type=Lifecycle"), "{line}");
    assert!(
        line.contains(&format!("shard_id={}", shard.as_u32())),
        "{line}"
    );
    assert!(line.contains("dropped=1"), "{line}");
    assert!(!line.contains("entity-1"), "raw entity id logged: {line}");
    assert!(
        !line.contains("entity_id="),
        "entity id field logged: {line}"
    );
}

async fn wait_for_armed_idle_timers(route: &LifecycleRoute, expected: usize) {
    for _attempt in 0..200 {
        if route.armed_idle_timers() == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(route.armed_idle_timers(), expected);
}

#[tokio::test]
async fn an_entity_started_by_replay_idle_passivates_without_a_message() {
    // 300 ms, so a stall between the activation and the checks that follow it
    // does not let the timer fire first.
    let fixture = fixture(
        "replay-idle",
        FixtureConfig {
            idle: Some(Duration::from_millis(300)),
            ..FixtureConfig::default()
        },
    );
    let replayed = fixture.entity("entity-1");
    let shard = replayed.shard_id(&fixture.sharding_config);

    let activated = <LifecycleRoute as EntityRoute<LifecycleCommand>>::activate_entity(
        &fixture.route,
        &fixture.entity_type,
        replayed.entity_id(),
        shard,
    )
    .unwrap();
    assert!(activated);
    assert_eq!(fixture.route.entity_count(), 1);
    assert_eq!(
        fixture.route.armed_idle_timers(),
        1,
        "a replayed incarnation arms its idle timer"
    );
    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(3)).await;
    assert_eq!(fixture.incarnations(), 1);
    wait_for_armed_idle_timers(&fixture.route, 0).await;

    // A replay followed by a delivery still runs one timer task, not two.
    let delivered = fixture.entity("entity-2");
    let shard = delivered.shard_id(&fixture.sharding_config);
    let activated = <LifecycleRoute as EntityRoute<LifecycleCommand>>::activate_entity(
        &fixture.route,
        &fixture.entity_type,
        delivered.entity_id(),
        shard,
    )
    .unwrap();
    assert!(activated);
    fixture.record(&delivered, "m").unwrap();
    assert_eq!(fixture.route.armed_idle_timers(), 1);
    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(3)).await;
    assert_eq!(fixture.log(), log_entries(&[(2, "m")]));
}

#[tokio::test]
async fn an_entity_respawned_for_a_replay_during_its_stop_idle_passivates() {
    let mut fixture = fixture(
        "replay-during-stop-idle",
        FixtureConfig {
            idle: Some(Duration::from_millis(50)),
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let entity = fixture.entity("entity-1");
    let shard = entity.shard_id(&fixture.sharding_config);

    fixture.record(&entity, "a").unwrap();
    assert!(fixture.route.passivate_entity(entity.entity_id()));
    fixture.await_entered().await;
    let activated = <LifecycleRoute as EntityRoute<LifecycleCommand>>::activate_entity(
        &fixture.route,
        &fixture.entity_type,
        entity.entity_id(),
        shard,
    )
    .unwrap();
    assert!(activated);
    fixture.release.notify_one();

    // The respawned incarnation gets no message, and still stops when idle.
    fixture.await_entered().await;
    fixture.release.notify_one();
    wait_for_entity_count(&fixture.route, 0, Duration::from_secs(1)).await;
    assert_eq!(fixture.incarnations(), 2);
}

#[derive(Debug)]
enum SelfPassivating {
    Now,
    Incarnation(ReplyTo<usize>),
}

struct SelfPassivatingEntity {
    sharding: ClusterSharding,
    key: EntityTypeKey<SelfPassivating>,
    entity_id: EntityId,
    incarnation: usize,
    outcomes: mpsc::UnboundedSender<bool>,
}

impl Actor for SelfPassivatingEntity {
    type Msg = SelfPassivating;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            match msg {
                SelfPassivating::Now => {
                    let passivated = self
                        .sharding
                        .passivate_entity_id(&self.key, &self.entity_id)
                        .expect("entity type is registered");
                    let _ = self.outcomes.send(passivated);
                }
                SelfPassivating::Incarnation(reply_to) => {
                    let _ = reply_to.reply(self.incarnation);
                }
            }
            Ok(ActorAction::Continue)
        })
    }
}

#[tokio::test]
async fn an_entity_can_passivate_itself_from_inside_handle() {
    let system = ActorSystem::new("passivate-from-handle");
    let sharding = ClusterSharding::get(&system);
    let key = EntityTypeKey::<SelfPassivating>::new("SelfPassivating")
        .with_number_of_shards(4)
        .unwrap();
    let incarnations = Arc::new(AtomicUsize::new(0));
    let (outcomes_tx, mut outcomes) = mpsc::unbounded_channel();
    let registration = sharding
        .init(Entity::of(key.clone(), {
            let sharding = sharding.clone();
            let key = key.clone();
            let incarnations = incarnations.clone();
            move |context: EntityContext<SelfPassivating>| SelfPassivatingEntity {
                sharding: sharding.clone(),
                key: key.clone(),
                entity_id: context.entity_id().clone(),
                incarnation: incarnations.fetch_add(1, Ordering::SeqCst) + 1,
                outcomes: outcomes_tx.clone(),
            }
        }))
        .unwrap();
    let entity = registration.entity_ref_for("entity-1");

    let first = entity
        .ask(SelfPassivating::Incarnation, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(first, 1);
    entity.tell(SelfPassivating::Now).unwrap();
    let passivated = tokio::time::timeout(Duration::from_secs(1), outcomes.recv())
        .await
        .expect("passivate_entity_id returns inside handle")
        .expect("outcome channel open");
    assert!(passivated);
    for _attempt in 0..200 {
        if sharding
            .registration_state(&key)
            .is_some_and(|state| state.local_entity_count() == 0)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        sharding
            .registration_state(&key)
            .map(|state| state.local_entity_count()),
        Some(0)
    );

    let second = entity
        .ask(SelfPassivating::Incarnation, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(second, 2);
    system.shutdown();
}

#[tokio::test]
async fn a_message_refused_for_a_full_mailbox_is_handed_back_without_a_dead_letter() {
    let fixture = fixture(
        "full-mailbox-no-dead-letter",
        FixtureConfig {
            mailbox_capacity: Some(1),
            handle_gate: true,
            ..FixtureConfig::default()
        },
    );
    let mut dead_letters = fixture.system.subscribe_dead_letters();
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "first").unwrap();
    let actor = fixture.route.entity_actor(entity.entity_id()).unwrap();
    for _attempt in 0..200 {
        if actor.mailbox_depth() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    fixture.record(&entity, "second").unwrap();

    let refused = fixture.record(&entity, "third").unwrap_err();
    assert!(
        matches!(
            &refused,
            EntityTellError::Delivery {
                message: LifecycleCommand::Record(value),
                failure: EntityDeliveryFailure::MailboxFull,
            } if value == "third"
        ),
        "unexpected refusal: {refused:?}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), dead_letters.recv())
            .await
            .is_err(),
        "a message handed back to its sender was published as a dead letter"
    );
    fixture.handle_gate.as_ref().unwrap().add_permits(2);
}

/// Counts the dead letters `system` publishes from now on.
fn count_dead_letters(system: &ActorSystem) -> Arc<AtomicUsize> {
    let count = Arc::new(AtomicUsize::new(0));
    let mut receiver = system.subscribe_dead_letters();
    tokio::spawn({
        let count = count.clone();
        async move {
            loop {
                match receiver.recv().await {
                    Ok(_dead_letter) => count.fetch_add(1, Ordering::SeqCst),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(missed)) => count
                        .fetch_add(
                            usize::try_from(missed).expect("lag fits usize"),
                            Ordering::SeqCst,
                        ),
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                };
            }
        }
    });
    count
}

/// Rounds of one self-stop and 100 messages. Every message the route accepted is
/// handled (by this incarnation or, held, by a later one) or published as a dead
/// letter, and never both, so the two together are exactly what was accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_held_across_a_self_stop_are_not_dead_lettered() {
    const ROUNDS: usize = 2_000;
    const MESSAGES_PER_ROUND: usize = 100;

    let fixture = fixture("self-stop-race", FixtureConfig::default());
    let dead_letters = count_dead_letters(&fixture.system);
    let entity = fixture.entity("entity-1");

    let mut accepted = 0_usize;
    for round in 0..ROUNDS {
        if entity
            .tell(&fixture.region, LifecycleCommand::Passivate)
            .is_ok()
        {
            accepted += 1;
        }
        for index in 0..MESSAGES_PER_ROUND {
            if fixture
                .record(&entity, &format!("r{round}-m{index}"))
                .is_ok()
            {
                accepted += 1;
            }
        }
        tokio::task::yield_now().await;
    }

    let accounted = || fixture.log.lock().unwrap().len() + dead_letters.load(Ordering::SeqCst);
    let started = tokio::time::Instant::now();
    while accounted() < accepted && started.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Time for a message counted twice to show.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let handled = fixture.log.lock().unwrap().len();
    let dead = dead_letters.load(Ordering::SeqCst);
    assert_eq!(
        handled + dead,
        accepted,
        "handled {handled} + dead letters {dead} should be every accepted message"
    );
}

/// An incarnation that stops itself part-way through the held messages leaves the
/// ones it was not handed yet to the incarnation after it, in order and ahead of
/// anything sent later. What it was handed and did not handle is a dead letter, as
/// for any self-stop.
///
/// The queue is long and its first message stops the entity, so the second
/// incarnation stops well before the route has handed over the last one. That needs
/// the hand-over to run on this thread, as part of a delivery: from the stop watcher
/// it would run on the worker the incarnation is queued behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_messages_an_incarnation_stops_before_go_to_the_one_after_it() {
    const HELD: usize = 50_000;

    let mut fixture = fixture(
        "held-again",
        FixtureConfig {
            mailbox_capacity: Some(HELD + 1),
            stop_gate: true,
            ..FixtureConfig::default()
        },
    );
    let dead_letters = count_dead_letters(&fixture.system);
    let entity = fixture.entity("entity-1");

    fixture.record(&entity, "first").unwrap();
    let first_incarnation = fixture.route.entity_actor(entity.entity_id()).unwrap();
    // A passivation from a plain thread starts no stop watcher.
    let passivated = std::thread::spawn({
        let route = fixture.route.clone();
        let entity_id = entity.entity_id().clone();
        move || route.passivate_entity(&entity_id)
    });
    assert!(passivated.join().unwrap());
    fixture.await_entered().await;
    entity
        .tell(&fixture.region, LifecycleCommand::Passivate)
        .unwrap();
    for index in 0..HELD {
        fixture.record(&entity, &index.to_string()).unwrap();
    }
    fixture.release.notify_one();
    first_incarnation.when_terminated().await;

    let late = fixture.record(&entity, "late");
    fixture.await_entered().await;
    fixture.release.notify_one();

    let expected = HELD + usize::from(late.is_ok());
    let handled = || {
        let mut log = fixture.log();
        log.retain(|(incarnation, value)| *incarnation > 1 && value != "passivate");
        log
    };
    let started = tokio::time::Instant::now();
    while handled().len() + dead_letters.load(Ordering::SeqCst) < expected
        && started.elapsed() < Duration::from_secs(5)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let handled = handled();
    let dead = dead_letters.load(Ordering::SeqCst);
    assert_eq!(
        handled.len() + dead,
        expected,
        "handled {} + dead letters {dead} should be every accepted message",
        handled.len()
    );
    late.expect("a message behind the ones held again is held too");
    assert!(
        handled.len() > 1,
        "the second incarnation was handed the whole queue before it stopped"
    );
    assert_eq!(
        handled,
        (dead..HELD)
            .map(|index| (3, index.to_string()))
            .chain([(3, "late".to_string())])
            .collect::<Vec<_>>()
    );
    assert_eq!(fixture.route.entity_count(), 1);
}

/// A message the region buffered during a handoff, which its flush cannot
/// deliver because the entity's mailbox is full, is dropped. The route hands the
/// refusal back without a dead letter, so the region warns, with the entity type,
/// shard id and the failure's code, never the entity id.
#[tokio::test]
async fn a_buffered_message_the_flush_cannot_deliver_is_dropped_with_a_warning() {
    let captured = log_capture::install();
    let fixture = fixture(
        "buffered-flush-drop",
        FixtureConfig {
            mailbox_capacity: Some(1),
            handle_gate: true,
            ..FixtureConfig::default()
        },
    );
    let region = fixture
        .region
        .clone()
        .with_buffering(ShardBufferConfig::new(8, Duration::from_secs(1)));
    let entity = region.entity_ref("entity-1");
    let shard = entity.shard_id(&fixture.sharding_config);

    entity
        .tell(&region, LifecycleCommand::Record("blocked".to_string()))
        .unwrap();
    let actor = fixture.route.entity_actor(entity.entity_id()).unwrap();
    for _attempt in 0..200 {
        if actor.mailbox_depth() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    entity
        .tell(&region, LifecycleCommand::Record("queued".to_string()))
        .unwrap();
    assert_eq!(region.begin_shard_handoff(shard).unwrap(), 0);
    entity
        .tell(&region, LifecycleCommand::Record("buffered".to_string()))
        .unwrap();
    assert_eq!(region.buffered_message_count_for_shard(shard), 1);

    assert_eq!(region.acquire_shard(shard).unwrap(), 0);
    assert_eq!(region.buffered_message_count_for_shard(shard), 0);

    let lines = captured.lines_containing("buffered entity message dropped");
    let line = lines
        .iter()
        .find(|line| line.contains(&format!("shard_id={}", shard.as_u32())))
        .unwrap_or_else(|| panic!("no drop warning captured; log = {}", captured.text()));
    assert!(line.contains("entity_type=Lifecycle"), "{line}");
    assert!(line.contains("code=entity-mailbox-full"), "{line}");
    assert!(!line.contains("entity-1"), "raw entity id logged: {line}");
    assert!(
        !line.contains("entity_id="),
        "entity id field logged: {line}"
    );
    fixture.handle_gate.as_ref().unwrap().add_permits(2);
}

/// Panics on `Passivate` before it returns its future, and counts what it records.
struct PanickingEntity {
    recorded: usize,
}

impl Actor for PanickingEntity {
    type Msg = LifecycleCommand;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        match msg {
            LifecycleCommand::Passivate => panic!("before the future"),
            LifecycleCommand::Record(_) => self.recorded += 1,
            LifecycleCommand::Get(reply_to) => {
                let _ = reply_to.reply(vec![self.recorded.to_string()]);
            }
        }
        actor_future(async { Ok(ActorAction::Continue) })
    }
}

/// The panic ends the incarnation like any failure, so the entity starts again for
/// the next message. It used to hold every later message for an end that never came.
#[tokio::test]
async fn an_entity_whose_handler_panics_starts_again_on_its_next_message() {
    let system = ActorSystem::new("panicking-entity");
    let sharding = ClusterSharding::get(&system);
    let key = EntityTypeKey::<LifecycleCommand>::new("Panicking")
        .with_number_of_shards(4)
        .unwrap();
    let registration = sharding
        .init(Entity::of(key.clone(), |_context| PanickingEntity {
            recorded: 0,
        }))
        .unwrap();
    let entity = registration.entity_ref_for("entity-1");

    entity
        .tell(LifecycleCommand::Record("a".to_string()))
        .unwrap();
    entity.tell(LifecycleCommand::Passivate).unwrap();
    for _attempt in 0..200 {
        if sharding
            .registration_state(&key)
            .is_some_and(|state| state.local_entity_count() == 0)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    entity
        .tell(LifecycleCommand::Record("b".to_string()))
        .unwrap();
    let recorded = entity
        .ask(LifecycleCommand::Get, Duration::from_secs(2))
        .await
        .expect("the entity should start again");
    assert_eq!(recorded, strings(&["1"]));
    system.shutdown();
}
