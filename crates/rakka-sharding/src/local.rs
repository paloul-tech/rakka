//! Local actor delivery route for sharded entities owned by this node.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::{self, Debug, Formatter};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use rakka_cluster::NodeId;
use rakka_core::{
    escape_actor_path_segment, Actor, ActorOptions, ActorRef, ActorSystem, ActorUid, Message,
    TellError,
};

use crate::handoff::ShardHandoffState;
use crate::identity::{EntityId, EntityType, ShardId};
use crate::routing::{EntityDeliveryFailure, EntityRoute, EntityTellError, RoutedEntityMessage};

type ActivationObserver = Arc<dyn Fn(LocalEntityContext) + Send + Sync>;

/// Context supplied when a local sharded entity actor is created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalEntityContext {
    local_node_id: NodeId,
    entity_type: EntityType,
    entity_id: EntityId,
    shard_id: ShardId,
    actor_name: String,
}

impl LocalEntityContext {
    /// Creates local entity actor context.
    #[must_use]
    pub fn new(
        local_node_id: NodeId,
        entity_type: EntityType,
        entity_id: EntityId,
        shard_id: ShardId,
    ) -> Self {
        let actor_name = local_entity_actor_name(&entity_type, &entity_id, shard_id);
        Self {
            local_node_id,
            entity_type,
            entity_id,
            shard_id,
            actor_name,
        }
    }

    /// Local cluster node id.
    #[must_use]
    pub fn local_node_id(&self) -> &NodeId {
        &self.local_node_id
    }

    /// Entity type.
    #[must_use]
    pub fn entity_type(&self) -> &EntityType {
        &self.entity_type
    }

    /// Entity id.
    #[must_use]
    pub fn entity_id(&self) -> &EntityId {
        &self.entity_id
    }

    /// Shard id.
    #[must_use]
    pub const fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    /// Stable actor name used when spawning this local entity actor.
    #[must_use]
    pub fn actor_name(&self) -> &str {
        &self.actor_name
    }

    /// Name for an actor this entity starts beside itself in the
    /// `ActorSystem`: the entity's [`actor_name`](Self::actor_name), `~` and
    /// the suffix.
    ///
    /// No entity's name contains `~`, so the name is neither another entity's
    /// nor that of another entity's child. A suffix joined with a hyphen has
    /// neither property: `task-1` and the suffix `run` give the name of the
    /// entity `task-1-run` in the same shard, and one of the two cannot start
    /// (issue #347).
    ///
    /// The name is the same each time the entity starts. A child that is still
    /// handling a message outlives the entity that started it, and the next
    /// child of that name is refused until it stops. Where that can happen, end
    /// the suffix with something that changes, such as a counter.
    ///
    /// The suffix is taken as it is, so spawning refuses one with a character
    /// no actor name may have, such as `/`.
    #[must_use]
    pub fn child_actor_name(&self, suffix: &str) -> String {
        format!("{}~{suffix}", self.actor_name)
    }
}

/// Local route that starts sharded entity actors on demand.
///
/// A route serves one entity type and refuses every other as
/// [`EntityDeliveryFailure::Rejected`]. The type is that of the first message
/// for its node, or the first start, that it is given, even if that one then
/// fails; clones share it. The route's lookups name no type, so a second one's
/// entities would be taken for the first's (issue #347). Neither do its shard
/// handoffs, which it cannot refuse: give each type a route of its own.
///
/// Each entity occupies one slot that is either active or stopping. Delivery, the
/// decision to stop an incarnation, and the stop itself all run under the slot
/// registry lock, so a message can never be queued behind a stop the route
/// initiated: a message that arrives while an incarnation stops is held, bounded by
/// the configured mailbox capacity, and delivered in order to the next incarnation.
pub struct LocalEntityRoute<M, A, F>
where
    M: Message,
    A: Actor<Msg = M>,
    F: Fn(LocalEntityContext) -> A + Send + Sync + 'static,
{
    local_node_id: NodeId,
    system: ActorSystem,
    actor_options: ActorOptions,
    factory: Arc<F>,
    /// The type this route serves, set by the first message for this node or
    /// the first activation.
    entity_type: Arc<OnceLock<EntityType>>,
    actors: Arc<Mutex<SlotRegistry<M>>>,
    shard_states: Arc<Mutex<BTreeMap<ShardId, ShardHandoffState>>>,
    armed_idle_timers: Arc<AtomicUsize>,
    idle_passivation_timeout: Option<Duration>,
    activation_observer: Option<ActivationObserver>,
    _actor: PhantomData<fn() -> A>,
}

type SlotRegistry<M> = BTreeMap<EntityId, LocalEntitySlot<M>>;

enum LocalEntitySlot<M>
where
    M: Message,
{
    Active {
        context: LocalEntityContext,
        actor_ref: ActorRef<M>,
        idle_deadline: Option<Instant>,
        timer_armed: bool,
    },
    Stopping {
        context: LocalEntityContext,
        actor_ref: ActorRef<M>,
        held: VecDeque<M>,
        reactivate: bool,
    },
}

impl<M> LocalEntitySlot<M>
where
    M: Message,
{
    fn context(&self) -> &LocalEntityContext {
        match self {
            Self::Active { context, .. } | Self::Stopping { context, .. } => context,
        }
    }

    fn is_terminated_active(&self) -> bool {
        matches!(self, Self::Active { actor_ref, .. } if actor_ref.is_terminated())
    }
}

/// Outcome of asking the route to stop one incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassivationOutcome {
    /// The incarnation was told to stop and its slot now holds messages for the next one.
    Stopping,
    /// The incarnation was already stopping.
    AlreadyStopping,
    /// No live incarnation was registered.
    Absent,
    /// The mailbox was full and refused the stop message; the incarnation stays active.
    Abandoned,
}

impl<M, A, F> LocalEntityRoute<M, A, F>
where
    M: Message,
    A: Actor<Msg = M>,
    F: Fn(LocalEntityContext) -> A + Send + Sync + 'static,
{
    /// Creates a local entity route with default actor options.
    #[must_use]
    pub fn new(local_node_id: NodeId, system: ActorSystem, factory: F) -> Self {
        Self {
            local_node_id,
            system,
            actor_options: ActorOptions::default(),
            factory: Arc::new(factory),
            entity_type: Arc::new(OnceLock::new()),
            actors: Arc::new(Mutex::new(BTreeMap::new())),
            shard_states: Arc::new(Mutex::new(BTreeMap::new())),
            armed_idle_timers: Arc::new(AtomicUsize::new(0)),
            idle_passivation_timeout: None,
            activation_observer: None,
            _actor: PhantomData,
        }
    }

    /// Sets actor options used for newly spawned entity actors.
    #[must_use]
    pub fn with_actor_options(mut self, actor_options: ActorOptions) -> Self {
        self.actor_options = actor_options;
        self
    }

    /// Enables idle passivation for local entities after the given timeout.
    #[must_use]
    pub fn with_idle_passivation(mut self, timeout: Duration) -> Self {
        self.idle_passivation_timeout = Some(timeout);
        self
    }

    /// Observes successful local entity activation or reuse.
    #[must_use]
    pub fn with_activation_observer(
        mut self,
        observer: impl Fn(LocalEntityContext) + Send + Sync + 'static,
    ) -> Self {
        self.activation_observer = Some(Arc::new(observer));
        self
    }

    /// Local cluster node id accepted by this route.
    #[must_use]
    pub fn local_node_id(&self) -> &NodeId {
        &self.local_node_id
    }

    /// Configured idle passivation timeout, when enabled.
    #[must_use]
    pub const fn idle_passivation_timeout(&self) -> Option<Duration> {
        self.idle_passivation_timeout
    }

    /// Diagnostic: number of idle timer tasks currently sleeping for this route's
    /// entities. With idle passivation enabled this is at most one per incarnation:
    /// a timer whose incarnation was stopped before its deadline sleeps to that
    /// deadline, finds the slot stopping or re-occupied by another uid, and exits
    /// without touching it, so the count can briefly exceed the number of active
    /// entities that stop and restart within one timeout.
    #[must_use]
    pub fn armed_idle_timers(&self) -> usize {
        self.armed_idle_timers.load(Ordering::Acquire)
    }

    /// Number of active local entity incarnations.
    ///
    /// An incarnation that is stopping is not counted: it takes no further
    /// messages itself, and its slot only holds messages for the next incarnation.
    #[must_use]
    pub fn entity_count(&self) -> usize {
        let _removed = self.reap_terminated_entities();
        self.lock_actors()
            .values()
            .filter(|slot| matches!(slot, LocalEntitySlot::Active { .. }))
            .count()
    }

    /// Returns the actor ref of an active local entity.
    #[must_use]
    pub fn entity_actor(&self, entity_id: &EntityId) -> Option<ActorRef<M>> {
        let mut actors = self.lock_actors();
        remove_if_terminated_active(&mut actors, entity_id);
        match actors.get(entity_id) {
            Some(LocalEntitySlot::Active { actor_ref, .. }) => Some(actor_ref.clone()),
            _ => None,
        }
    }

    /// Removes active entity slots whose actor has terminated on its own.
    ///
    /// A stopping slot belongs to its stop watcher and is left alone.
    #[must_use]
    pub fn reap_terminated_entities(&self) -> usize {
        let mut actors = self.lock_actors();
        let before = actors.len();
        actors.retain(|_entity_id, slot| !slot.is_terminated_active());
        before - actors.len()
    }

    /// Explicitly passivates one local entity actor.
    ///
    /// Returns true when the entity is now stopping or was already stopping. See
    /// [`LocalEntityRoute::passivate_entity_with`] for the stop's bookkeeping.
    #[must_use]
    pub fn passivate_entity(&self, entity_id: &EntityId) -> bool {
        self.passivate_entity_with(entity_id, None)
    }

    /// Explicitly passivates one local entity actor, queueing `stop_message` ahead of
    /// the stop in the same critical section.
    ///
    /// Returns true when the entity is now stopping or was already stopping. Returns
    /// false when no live incarnation exists, or when its mailbox is full and refuses
    /// the stop message; the entity then stays active, and the caller can passivate it
    /// again. Without a stop message a full mailbox does not matter: the entity stops
    /// once it has handled what is queued.
    ///
    /// A task watches the stopping incarnation and spawns the next one when
    /// messages were held for it. When this is called from a thread with no Tokio
    /// runtime, the stop is still queued but no watcher follows it: the next
    /// delivery to the entity, once the old incarnation has terminated, spawns the
    /// next incarnation and hands it whatever was held.
    #[must_use]
    pub fn passivate_entity_with(&self, entity_id: &EntityId, stop_message: Option<M>) -> bool {
        let mut actors = self.lock_actors();
        matches!(
            self.passivate_slot(&mut actors, entity_id, stop_message),
            PassivationOutcome::Stopping | PassivationOutcome::AlreadyStopping
        )
    }

    /// Explicitly passivates every active local entity actor in a shard.
    ///
    /// Returns the number of entities that entered the stopping state. Messages held
    /// for a stopping entity of that shard are dropped with a warning: the shard has
    /// left this node, so its next incarnation must not start here.
    #[must_use]
    pub fn passivate_shard(&self, shard_id: ShardId) -> usize {
        let mut actors = self.lock_actors();
        let entity_ids = actors
            .iter()
            .filter(|(_entity_id, slot)| slot.context().shard_id() == shard_id)
            .map(|(entity_id, _slot)| entity_id.clone())
            .collect::<Vec<_>>();
        let mut passivated = 0;

        for entity_id in entity_ids {
            match actors.get_mut(&entity_id) {
                Some(LocalEntitySlot::Stopping {
                    context,
                    held,
                    reactivate,
                    ..
                }) => {
                    if !held.is_empty() {
                        warn_dropped(context, held.len(), "shard left this node");
                    }
                    held.clear();
                    *reactivate = false;
                }
                _ => {
                    if self.passivate_slot(&mut actors, &entity_id, None)
                        == PassivationOutcome::Stopping
                    {
                        passivated += 1;
                    }
                }
            }
        }

        passivated
    }

    /// Current handoff state for a shard.
    #[must_use]
    pub fn shard_handoff_state(&self, shard_id: ShardId) -> ShardHandoffState {
        self.shard_states
            .lock()
            .expect("local shard state registry mutex poisoned")
            .get(&shard_id)
            .copied()
            .unwrap_or(ShardHandoffState::Owning)
    }

    /// Marks a shard as draining and rejects new local deliveries.
    pub fn mark_shard_draining(&self, shard_id: ShardId) -> usize {
        self.set_shard_state(shard_id, ShardHandoffState::Draining);
        0
    }

    /// Stops local entities for a shard and marks it as transferring.
    pub fn mark_shard_transferring(&self, shard_id: ShardId) -> usize {
        self.set_shard_state(shard_id, ShardHandoffState::Transferring);
        self.passivate_shard(shard_id)
    }

    /// Marks a shard as acquired by this local route.
    pub fn mark_shard_acquired(&self, shard_id: ShardId) -> usize {
        self.set_shard_state(shard_id, ShardHandoffState::Acquired);
        0
    }

    /// Marks a shard as normally owned by this local route.
    pub fn mark_shard_owning(&self, shard_id: ShardId) -> usize {
        self.set_shard_state(shard_id, ShardHandoffState::Owning);
        0
    }

    fn lock_actors(&self) -> std::sync::MutexGuard<'_, SlotRegistry<M>> {
        self.actors
            .lock()
            .expect("local entity registry mutex poisoned")
    }

    /// The current Tokio runtime, when this call runs inside one. Route tasks (the
    /// stop watcher, the idle timer) are spawned only then; on a plain thread the
    /// route degrades to resolving a stop on the next delivery instead of panicking.
    fn runtime_handle() -> Option<tokio::runtime::Handle> {
        tokio::runtime::Handle::try_current().ok()
    }

    /// Delivers one routed message under the registry lock. Returns the context to
    /// report to the activation observer once the lock is released.
    fn deliver_locked(
        &self,
        actors: &mut SlotRegistry<M>,
        message: RoutedEntityMessage<M>,
    ) -> Result<Option<LocalEntityContext>, EntityTellError<M>> {
        let entity_id = message.entity_id().clone();
        let context = LocalEntityContext::new(
            self.local_node_id.clone(),
            message.entity_type().clone(),
            entity_id.clone(),
            message.shard_id(),
        );

        match actors.get_mut(&entity_id) {
            Some(LocalEntitySlot::Active { actor_ref, .. }) if !actor_ref.is_terminated() => {
                let actor_ref = actor_ref.clone();
                if actor_ref.is_stopping() {
                    self.hold_behind_self_stop(actors, &entity_id, message.into_message());
                    return Ok(None);
                }
                // `offer`, not `tell`: a refused message is handed back to the sender
                // or held for the next incarnation, so it is not a dead letter.
                match actor_ref.offer(message.into_message()) {
                    Ok(()) => {
                        self.note_delivery(actors, &entity_id);
                        Ok(Some(context))
                    }
                    Err(TellError::Full(message)) => Err(EntityTellError::Delivery {
                        message,
                        failure: EntityDeliveryFailure::MailboxFull,
                    }),
                    Err(TellError::Closed(message)) if actor_ref.is_terminated() => {
                        actors.remove(&entity_id);
                        self.activate_and_deliver(actors, context, VecDeque::new(), message)
                    }
                    Err(TellError::Closed(message)) => {
                        self.hold_behind_self_stop(actors, &entity_id, message);
                        Ok(None)
                    }
                }
            }
            Some(LocalEntitySlot::Stopping {
                actor_ref, held, ..
            }) if !actor_ref.is_terminated() => {
                if held.len() < self.actor_options.mailbox_capacity {
                    held.push_back(message.into_message());
                    Ok(None)
                } else {
                    Err(EntityTellError::Delivery {
                        message: message.into_message(),
                        failure: EntityDeliveryFailure::MailboxFull,
                    })
                }
            }
            Some(LocalEntitySlot::Stopping { .. }) => {
                // The watcher has not run yet; resolve the stop inline.
                let Some(LocalEntitySlot::Stopping { held, .. }) = actors.remove(&entity_id) else {
                    unreachable!("slot checked above")
                };
                self.activate_and_deliver(actors, context, held, message.into_message())
            }
            _ => {
                actors.remove(&entity_id);
                self.activate_and_deliver(actors, context, VecDeque::new(), message.into_message())
            }
        }
    }

    /// Converts an active slot whose actor is stopping on its own into a stopping slot
    /// holding `message`, and starts the stop watcher.
    fn hold_behind_self_stop(
        &self,
        actors: &mut SlotRegistry<M>,
        entity_id: &EntityId,
        message: M,
    ) {
        let Some(LocalEntitySlot::Active {
            context, actor_ref, ..
        }) = actors.remove(entity_id)
        else {
            unreachable!("caller holds an active slot")
        };
        let mut held = VecDeque::new();
        held.push_back(message);
        actors.insert(
            entity_id.clone(),
            LocalEntitySlot::Stopping {
                context,
                actor_ref: actor_ref.clone(),
                held,
                reactivate: false,
            },
        );
        self.spawn_stop_watcher(entity_id.clone(), actor_ref);
    }

    /// Spawns the next incarnation, hands it `held` in order, then delivers `message`,
    /// which is held too when the incarnation stopped part-way through `held`.
    fn activate_and_deliver(
        &self,
        actors: &mut SlotRegistry<M>,
        context: LocalEntityContext,
        held: VecDeque<M>,
        message: M,
    ) -> Result<Option<LocalEntityContext>, EntityTellError<M>> {
        let actor_ref = match self.activate_slot(actors, context.clone(), held) {
            Ok(actor_ref) => actor_ref,
            Err(failure) => {
                return Err(EntityTellError::Delivery { message, failure });
            }
        };
        if let Some(LocalEntitySlot::Stopping { held, .. }) = actors.get_mut(context.entity_id()) {
            // The incarnation stopped part-way through `held` and the rest is held
            // again. This message goes behind it, in the place of one it took.
            held.push_back(message);
            return Ok(None);
        }
        // The message is handed back to the sender if refused: `offer`, not `tell`.
        match actor_ref.offer(message) {
            Ok(()) => {
                self.note_delivery(actors, context.entity_id());
                Ok(Some(context))
            }
            Err(TellError::Full(message)) => Err(EntityTellError::Delivery {
                message,
                failure: EntityDeliveryFailure::MailboxFull,
            }),
            Err(TellError::Closed(message)) => Err(EntityTellError::Delivery {
                message,
                failure: EntityDeliveryFailure::MailboxClosed,
            }),
        }
    }

    /// Spawns the next incarnation for `context`, hands it `held` in order, and
    /// registers its slot. On a spawn failure the held messages are dropped with a
    /// warning and no slot is registered.
    fn activate_slot(
        &self,
        actors: &mut SlotRegistry<M>,
        context: LocalEntityContext,
        mut held: VecDeque<M>,
    ) -> Result<ActorRef<M>, EntityDeliveryFailure> {
        let actor_ref = match self.spawn_incarnation(&context) {
            Ok(actor_ref) => actor_ref,
            Err(failure) => {
                if !held.is_empty() {
                    warn_dropped(
                        &context,
                        held.len(),
                        "next incarnation could not be spawned",
                    );
                }
                return Err(failure);
            }
        };
        let taken = hand_over(&actor_ref, &mut held);
        self.register_incarnation(actors, context, &actor_ref, taken, held);
        Ok(actor_ref)
    }

    /// Registers the slot of an incarnation that took `taken` held messages and was
    /// not handed the ones in `rest`.
    ///
    /// An incarnation that stopped after taking some of them gets a stopping slot
    /// that holds `rest` for the one after it. It must have taken at least one: each
    /// incarnation then leaves fewer than it was given, so an entity that stops every
    /// time it starts cannot be restarted without end. Otherwise `rest` is dropped.
    ///
    /// Every slot it registers as active starts its idle timer, held messages or not,
    /// so an incarnation started by a remembered-entity replay passivates when it
    /// stays idle.
    fn register_incarnation(
        &self,
        actors: &mut SlotRegistry<M>,
        context: LocalEntityContext,
        actor_ref: &ActorRef<M>,
        taken: usize,
        rest: VecDeque<M>,
    ) {
        let entity_id = context.entity_id().clone();
        if !rest.is_empty() && taken > 0 && actor_ref.is_stopping() {
            actors.insert(
                entity_id.clone(),
                LocalEntitySlot::Stopping {
                    context,
                    actor_ref: actor_ref.clone(),
                    held: rest,
                    reactivate: false,
                },
            );
            self.spawn_stop_watcher(entity_id, actor_ref.clone());
            return;
        }
        drop_refused(&context, actor_ref, rest);
        actors.insert(
            entity_id.clone(),
            LocalEntitySlot::Active {
                context,
                actor_ref: actor_ref.clone(),
                idle_deadline: None,
                timer_armed: false,
            },
        );
        self.note_delivery(actors, &entity_id);
    }

    fn spawn_incarnation(
        &self,
        context: &LocalEntityContext,
    ) -> Result<ActorRef<M>, EntityDeliveryFailure> {
        let context_for_factory = context.clone();
        let factory = self.factory.clone();
        self.system
            .spawn_actor_with_options(
                context.actor_name(),
                move || factory(context_for_factory.clone()),
                self.actor_options.clone(),
            )
            .map_err(|error| EntityDeliveryFailure::SpawnFailed(error.to_string()))
    }

    /// Stops the incarnation in `entity_id`'s slot: queues `stop_message` (if any) and
    /// then the stop, in one critical section, and starts the stop watcher.
    fn passivate_slot(
        &self,
        actors: &mut SlotRegistry<M>,
        entity_id: &EntityId,
        stop_message: Option<M>,
    ) -> PassivationOutcome {
        let actor_ref = match actors.get(entity_id) {
            None => return PassivationOutcome::Absent,
            Some(LocalEntitySlot::Stopping { .. }) => return PassivationOutcome::AlreadyStopping,
            Some(LocalEntitySlot::Active { actor_ref, .. }) => {
                if actor_ref.is_terminated() {
                    actors.remove(entity_id);
                    return PassivationOutcome::Absent;
                }
                actor_ref.clone()
            }
        };

        if let Some(stop_message) = stop_message {
            match actor_ref.tell(stop_message) {
                Ok(()) | Err(TellError::Closed(_)) => {}
                Err(TellError::Full(_)) => return PassivationOutcome::Abandoned,
            }
        }
        let _ = actor_ref.stop();

        let Some(LocalEntitySlot::Active { context, .. }) = actors.remove(entity_id) else {
            unreachable!("slot checked above")
        };
        actors.insert(
            entity_id.clone(),
            LocalEntitySlot::Stopping {
                context,
                actor_ref: actor_ref.clone(),
                held: VecDeque::new(),
                reactivate: false,
            },
        );
        self.spawn_stop_watcher(entity_id.clone(), actor_ref);
        PassivationOutcome::Stopping
    }

    fn spawn_stop_watcher(&self, entity_id: EntityId, actor_ref: ActorRef<M>) {
        let Some(handle) = Self::runtime_handle() else {
            return;
        };
        let route = self.clone();
        handle.spawn(async move {
            let uid = actor_ref.uid();
            let _terminated = actor_ref.when_terminated().await;
            route.on_incarnation_stopped(&entity_id, uid);
        });
    }

    /// Runs once the stopping incarnation `uid` has terminated: spawns the next
    /// incarnation when messages were held or a replay asked for it, otherwise
    /// removes the slot.
    fn on_incarnation_stopped(&self, entity_id: &EntityId, uid: ActorUid) {
        let activated = {
            let mut actors = self.lock_actors();
            let ours = matches!(
                actors.get(entity_id),
                Some(LocalEntitySlot::Stopping { actor_ref, .. }) if actor_ref.uid() == uid
            );
            if !ours {
                return;
            }
            let Some(LocalEntitySlot::Stopping {
                context,
                held,
                reactivate,
                ..
            }) = actors.remove(entity_id)
            else {
                unreachable!("slot checked above")
            };
            if held.is_empty() && !reactivate {
                None
            } else {
                self.activate_slot(&mut actors, context.clone(), held)
                    .ok()
                    .map(|_actor_ref| context)
            }
        };
        if let Some(context) = activated {
            self.observe_activation(context);
        }
    }

    fn activate_existing_or_spawn(
        &self,
        entity_type: &EntityType,
        entity_id: &EntityId,
        shard_id: ShardId,
    ) -> crate::ShardingResult<bool> {
        let replay_error =
            |failure: EntityDeliveryFailure| crate::ShardingError::RememberedEntityReplay {
                entity_type: entity_type.clone(),
                entity_id: entity_id.clone(),
                shard_id,
                message: failure.to_string(),
            };
        self.ensure_serves(entity_type).map_err(replay_error)?;
        let context = LocalEntityContext::new(
            self.local_node_id.clone(),
            entity_type.clone(),
            entity_id.clone(),
            shard_id,
        );
        let observed = {
            let mut actors = self.lock_actors();
            self.ensure_shard_accepts_delivery(shard_id)
                .map_err(replay_error)?;
            match actors.get_mut(entity_id) {
                Some(LocalEntitySlot::Active { actor_ref, .. }) if !actor_ref.is_terminated() => {
                    Some(context)
                }
                Some(LocalEntitySlot::Stopping {
                    actor_ref,
                    reactivate,
                    ..
                }) if !actor_ref.is_terminated() => {
                    *reactivate = true;
                    None
                }
                Some(LocalEntitySlot::Stopping { .. }) => {
                    let Some(LocalEntitySlot::Stopping { held, .. }) = actors.remove(entity_id)
                    else {
                        unreachable!("slot checked above")
                    };
                    self.activate_slot(&mut actors, context.clone(), held)
                        .map_err(replay_error)?;
                    Some(context)
                }
                _ => {
                    actors.remove(entity_id);
                    self.activate_slot(&mut actors, context.clone(), VecDeque::new())
                        .map_err(replay_error)?;
                    Some(context)
                }
            }
        };
        if let Some(context) = observed {
            self.observe_activation(context);
        }
        Ok(true)
    }

    fn set_shard_state(&self, shard_id: ShardId, state: ShardHandoffState) {
        self.shard_states
            .lock()
            .expect("local shard state registry mutex poisoned")
            .insert(shard_id, state);
    }

    /// Refuses every entity type but the first one the route was given.
    fn ensure_serves(&self, entity_type: &EntityType) -> Result<(), EntityDeliveryFailure> {
        let served = self.entity_type.get_or_init(|| entity_type.clone());
        if served == entity_type {
            Ok(())
        } else {
            Err(EntityDeliveryFailure::Rejected(format!(
                "this local route serves entity type {served}, not {entity_type}; \
                 give each entity type a route of its own"
            )))
        }
    }

    fn ensure_shard_accepts_delivery(
        &self,
        shard_id: ShardId,
    ) -> Result<(), EntityDeliveryFailure> {
        match self.shard_handoff_state(shard_id) {
            ShardHandoffState::Owning | ShardHandoffState::Acquired => Ok(()),
            state @ (ShardHandoffState::Draining | ShardHandoffState::Transferring) => {
                Err(EntityDeliveryFailure::ShardHandoff { shard_id, state })
            }
        }
    }

    /// Records a delivery to an active slot, or its start: moves its idle deadline
    /// and, when no timer task is running for this incarnation, starts one.
    fn note_delivery(&self, actors: &mut SlotRegistry<M>, entity_id: &EntityId) {
        let Some(timeout) = self.idle_passivation_timeout else {
            return;
        };
        let Some(LocalEntitySlot::Active {
            actor_ref,
            idle_deadline,
            timer_armed,
            ..
        }) = actors.get_mut(entity_id)
        else {
            return;
        };
        let deadline = Instant::now() + timeout;
        *idle_deadline = Some(deadline);
        if !*timer_armed {
            let Some(handle) = Self::runtime_handle() else {
                return;
            };
            *timer_armed = true;
            self.armed_idle_timers.fetch_add(1, Ordering::AcqRel);
            let route = self.clone();
            let entity_id = entity_id.clone();
            let uid = actor_ref.uid();
            handle.spawn(async move {
                route.run_idle_timer(entity_id, uid, deadline).await;
            });
        }
    }

    /// One timer task per active incarnation: sleeps to the deadline, re-reads it under
    /// the lock, and passivates the incarnation once the deadline has passed. Exits when
    /// the incarnation is gone, stopping, or replaced by another uid.
    async fn run_idle_timer(self, entity_id: EntityId, uid: ActorUid, mut deadline: Instant) {
        loop {
            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
            let next = {
                let mut actors = self.lock_actors();
                let now = Instant::now();
                let mine = match actors.get(&entity_id) {
                    Some(LocalEntitySlot::Active {
                        actor_ref,
                        idle_deadline,
                        ..
                    }) if actor_ref.uid() == uid => Some(*idle_deadline),
                    _ => None,
                };
                match mine {
                    None => None,
                    Some(None) => {
                        if let Some(LocalEntitySlot::Active { timer_armed, .. }) =
                            actors.get_mut(&entity_id)
                        {
                            *timer_armed = false;
                        }
                        None
                    }
                    Some(Some(due)) if due > now => Some(due),
                    Some(Some(_due)) => {
                        self.passivate_slot(&mut actors, &entity_id, None);
                        None
                    }
                }
                .or_else(|| {
                    // Exit is decided under the lock so a reader that sees the slot
                    // stopping or gone also sees the timer as disarmed.
                    self.armed_idle_timers.fetch_sub(1, Ordering::AcqRel);
                    None
                })
            };
            match next {
                Some(due) => deadline = due,
                None => break,
            }
        }
    }

    fn observe_activation(&self, context: LocalEntityContext) {
        if let Some(observer) = &self.activation_observer {
            observer(context);
        }
    }
}

fn remove_if_terminated_active<M>(actors: &mut SlotRegistry<M>, entity_id: &EntityId)
where
    M: Message,
{
    if actors
        .get(entity_id)
        .is_some_and(LocalEntitySlot::is_terminated_active)
    {
        actors.remove(entity_id);
    }
}

/// Hands `held` to `actor_ref` in order until it refuses one, and returns how many it
/// took. The refused message and the ones behind it stay in `held`.
fn hand_over<M>(actor_ref: &ActorRef<M>, held: &mut VecDeque<M>) -> usize
where
    M: Message,
{
    let mut taken = 0;
    while let Some(message) = held.pop_front() {
        match actor_ref.offer(message) {
            Ok(()) => taken += 1,
            Err(TellError::Closed(message) | TellError::Full(message)) => {
                held.push_front(message);
                break;
            }
        }
    }
    taken
}

/// Drops the held messages an incarnation refused: each one is published as a dead
/// letter, and one warning names their count. A full mailbox may have made room
/// again, so each is told once more, which also publishes a refused one.
fn drop_refused<M>(context: &LocalEntityContext, actor_ref: &ActorRef<M>, refused: VecDeque<M>)
where
    M: Message,
{
    let mut dropped = 0;
    let mut reason = "";
    for message in refused {
        match actor_ref.tell(message) {
            Ok(()) => continue,
            Err(TellError::Closed(_)) => {
                reason = "next incarnation stopped before taking held messages";
            }
            Err(TellError::Full(_)) => {
                reason = "next incarnation filled its mailbox before taking held messages";
            }
        }
        dropped += 1;
    }
    if dropped > 0 {
        warn_dropped(context, dropped, reason);
    }
}

/// Warns about held messages the route had to drop. The entity id is deliberately
/// not logged: entity ids carry application identity (tenants, agents, runs) that
/// operators keep out of logs; the entity type and shard id locate the entity
/// without naming it.
fn warn_dropped(context: &LocalEntityContext, dropped: usize, reason: &str) {
    tracing::warn!(
        entity_type = %context.entity_type(),
        shard_id = context.shard_id().as_u32(),
        dropped,
        reason,
        "held entity messages dropped"
    );
}

impl<M, A, F> Clone for LocalEntityRoute<M, A, F>
where
    M: Message,
    A: Actor<Msg = M>,
    F: Fn(LocalEntityContext) -> A + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            local_node_id: self.local_node_id.clone(),
            system: self.system.clone(),
            actor_options: self.actor_options.clone(),
            factory: self.factory.clone(),
            entity_type: self.entity_type.clone(),
            actors: self.actors.clone(),
            shard_states: self.shard_states.clone(),
            armed_idle_timers: self.armed_idle_timers.clone(),
            idle_passivation_timeout: self.idle_passivation_timeout,
            activation_observer: self.activation_observer.clone(),
            _actor: PhantomData,
        }
    }
}

impl<M, A, F> Debug for LocalEntityRoute<M, A, F>
where
    M: Message,
    A: Actor<Msg = M>,
    F: Fn(LocalEntityContext) -> A + Send + Sync + 'static,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalEntityRoute")
            .field("local_node_id", &self.local_node_id)
            .field("entity_count", &self.entity_count())
            .finish_non_exhaustive()
    }
}

impl<M, A, F> EntityRoute<M> for LocalEntityRoute<M, A, F>
where
    M: Message,
    A: Actor<Msg = M>,
    F: Fn(LocalEntityContext) -> A + Send + Sync + 'static,
{
    fn deliver(&self, message: RoutedEntityMessage<M>) -> Result<(), EntityTellError<M>> {
        if message.owner() != &self.local_node_id {
            return Err(EntityTellError::Delivery {
                failure: EntityDeliveryFailure::NotLocal {
                    owner: message.owner().clone(),
                },
                message: message.into_message(),
            });
        }

        if let Err(failure) = self.ensure_serves(message.entity_type()) {
            return Err(EntityTellError::Delivery {
                message: message.into_message(),
                failure,
            });
        }

        let observed = {
            let mut actors = self.lock_actors();
            // Checked under the registry lock so a delivery cannot slip past a shard
            // transfer that already stopped this shard's entities.
            if let Err(failure) = self.ensure_shard_accepts_delivery(message.shard_id()) {
                return Err(EntityTellError::Delivery {
                    message: message.into_message(),
                    failure,
                });
            }
            self.deliver_locked(&mut actors, message)?
        };
        if let Some(context) = observed {
            self.observe_activation(context);
        }
        Ok(())
    }

    fn local_node_id(&self) -> Option<&NodeId> {
        Some(&self.local_node_id)
    }

    fn begin_shard_handoff(&self, shard_id: ShardId) -> crate::ShardingResult<usize> {
        Ok(self.mark_shard_draining(shard_id))
    }

    fn complete_shard_handoff(&self, shard_id: ShardId) -> crate::ShardingResult<usize> {
        Ok(self.mark_shard_transferring(shard_id))
    }

    fn acquire_shard(&self, shard_id: ShardId) -> crate::ShardingResult<usize> {
        Ok(self.mark_shard_acquired(shard_id))
    }

    fn activate_entity(
        &self,
        entity_type: &EntityType,
        entity_id: &EntityId,
        shard_id: ShardId,
    ) -> crate::ShardingResult<bool> {
        self.activate_existing_or_spawn(entity_type, entity_id, shard_id)
    }

    fn shard_handoff_state(&self, shard_id: ShardId) -> Option<ShardHandoffState> {
        Some(LocalEntityRoute::shard_handoff_state(self, shard_id))
    }
}

/// The name of an entity's actor: `shard-<type>-<shard>-<id>`, with the type
/// and the id escaped ([`escape_actor_path_segment`]). Entities that differ
/// in any of the three have different names (issue #334): two that shared one
/// could not run at the same time.
fn local_entity_actor_name(
    entity_type: &EntityType,
    entity_id: &EntityId,
    shard_id: ShardId,
) -> String {
    format!(
        "shard-{}-{}-{}",
        type_segment(entity_type),
        shard_id.as_u32(),
        escape_actor_path_segment(entity_id.as_str())
    )
}

/// The type's part of the name. A hyphen before an all-digit part is escaped
/// too, as in `cart%2D2` for `cart-2`. The first number between hyphens is
/// then the shard, and entity `1-x` in shard 2 of `cart` is not named as entity `x` in
/// shard 1 of `cart-2` is.
fn type_segment(entity_type: &EntityType) -> String {
    let escaped = escape_actor_path_segment(entity_type.as_str());
    let mut parts = escaped.split('-');
    let mut segment = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let number = !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
        segment.push_str(if number { "%2D" } else { "-" });
        segment.push_str(part);
    }
    segment
}

#[cfg(test)]
mod tests {
    use super::*;
    use rakka_core::{actor_future, ActorAction, ActorContext, ActorFuture, DeadLetterReason};
    use tokio::sync::Semaphore;

    #[test]
    fn a_childs_name_is_no_entitys_name() {
        let context = |entity_id: &str| {
            LocalEntityContext::new(
                NodeId::new("rakka-0", "uid-a"),
                EntityType::new("T"),
                EntityId::new(entity_id),
                ShardId::new(0),
            )
        };
        let child = context("task-1").child_actor_name("run");
        assert_eq!(child, "shard-T-0-task-1~run");
        rakka_core::validate_actor_path_segment(&child).expect("an actor can have the name");

        // An entity that asks for the name, and one whose child would share it.
        for entity_id in ["task-1-run", "task-1~run", "task-1%7Erun"] {
            assert_ne!(context(entity_id).actor_name(), child);
        }
        assert_ne!(context("task").child_actor_name("1~run"), child);
        assert_ne!(context("task-1~run").child_actor_name("run"), child);
    }

    fn name_of(entity_type: &str, shard: u32, entity_id: &str) -> String {
        LocalEntityContext::new(
            NodeId::new("rakka-0", "uid-a"),
            EntityType::new(entity_type),
            EntityId::new(entity_id),
            ShardId::new(shard),
        )
        .actor_name()
        .to_string()
    }

    /// Entities that differ in type, shard or id have different names, and a
    /// path takes every one of them (issue #334).
    #[test]
    fn entities_that_differ_have_different_actor_names() {
        let entities = [
            ("T", 0, "a/b"),
            ("T", 0, "a:b"),
            ("T", 0, "a_b"),
            ("T", 0, "a b"),
            // What an id that needs no escape would have to be to look like
            // an escaped one.
            ("T", 0, "a%2Fb"),
            ("T", 0, "a2Fb"),
            // One tenant's task and another's, as the agent crates name them.
            ("T", 0, "acme/north_1"),
            ("T", 0, "acme_north/1"),
            ("T", 0, "acme_north_1"),
            // As many characters each, and none of them Latin.
            ("T", 0, "\u{6ce8}\u{6587}"),
            ("T", 0, "\u{9867}\u{5ba2}"),
            ("T", 0, "__"),
            ("T", 0, ""),
            ("T", 0, "entity"),
            ("T", 0, "%"),
            // The type is escaped too.
            ("T/x", 0, "a"),
            ("T:x", 0, "a"),
            ("T_x", 0, "a"),
            ("", 0, "a"),
            ("entity", 0, "a"),
            // The parts are joined with a character each may hold.
            ("T", 0, "1-x"),
            ("T-0", 1, "x"),
            ("T-0-1", 2, "x"),
            ("T-0", 1, "2-x"),
            ("T", 0, "1-2-x"),
            ("T-", 0, "a"),
            ("T", 0, "-a"),
            ("T", 1, "a/b"),
        ];
        let mut names = std::collections::BTreeMap::new();
        for entity @ (entity_type, shard, entity_id) in entities {
            let name = name_of(entity_type, shard, entity_id);
            rakka_core::validate_actor_path_segment(&name).expect("the path takes the name");
            if let Some(other) = names.insert(name.clone(), entity) {
                panic!("{entity:?} and {other:?} are both named {name}");
            }
        }
    }

    /// A name with nothing to replace is the one it always was.
    #[test]
    fn a_name_with_nothing_to_escape_does_not_change() {
        for (entity_type, shard, entity_id, name) in [
            ("Cart", 7, "cart-42", "shard-Cart-7-cart-42"),
            ("order.v2", 0, "A_1.b-2", "shard-order.v2-0-A_1.b-2"),
            ("agent-run", 12, "7-x", "shard-agent-run-12-7-x"),
            ("run-v2", 3, "..", "shard-run-v2-3-.."),
            // No part of these types is a number.
            ("cart-", 3, "a", "shard-cart--3-a"),
            ("a--b-2x", 3, "a", "shard-a--b-2x-3-a"),
        ] {
            assert_eq!(name_of(entity_type, shard, entity_id), name);
        }
    }

    /// Records each number it takes with its incarnation, once the gate lets it.
    struct Recorder {
        incarnation: usize,
        log: Arc<Mutex<Vec<(usize, u32)>>>,
        gate: Arc<Semaphore>,
    }

    impl Actor for Recorder {
        type Msg = u32;

        fn handle<'a>(
            &'a mut self,
            _ctx: &'a mut ActorContext<Self::Msg>,
            msg: Self::Msg,
        ) -> ActorFuture<'a> {
            actor_future(async move {
                self.gate.acquire().await.expect("gate open").forget();
                self.log.lock().unwrap().push((self.incarnation, msg));
                Ok(ActorAction::Continue)
            })
        }
    }

    type RecorderFactory = Box<dyn Fn(LocalEntityContext) -> Recorder + Send + Sync>;

    struct Fixture {
        route: LocalEntityRoute<u32, Recorder, RecorderFactory>,
        context: LocalEntityContext,
        incarnations: Arc<AtomicUsize>,
        log: Arc<Mutex<Vec<(usize, u32)>>>,
        gate: Arc<Semaphore>,
        dead_letters: tokio::sync::broadcast::Receiver<rakka_core::DeadLetter>,
    }

    fn fixture(name: &str, mailbox_capacity: usize) -> Fixture {
        let system = ActorSystem::new(name);
        let dead_letters = system.subscribe_dead_letters();
        let incarnations = Arc::new(AtomicUsize::new(0));
        let log = Arc::new(Mutex::new(Vec::new()));
        let gate = Arc::new(Semaphore::new(0));
        let factory: RecorderFactory = Box::new({
            let (incarnations, log, gate) = (incarnations.clone(), log.clone(), gate.clone());
            move |_context| Recorder {
                incarnation: incarnations.fetch_add(1, Ordering::SeqCst) + 1,
                log: log.clone(),
                gate: gate.clone(),
            }
        });
        let node = NodeId::new("rakka-0", "uid-a");
        let options = ActorOptions::default().with_mailbox_capacity(mailbox_capacity);
        Fixture {
            route: LocalEntityRoute::new(node.clone(), system, factory).with_actor_options(options),
            context: LocalEntityContext::new(
                node,
                EntityType::new("Recorder"),
                EntityId::new("entity-1"),
                ShardId::new(0),
            ),
            incarnations,
            log,
            gate,
            dead_letters,
        }
    }

    impl Fixture {
        async fn stopped_incarnation(&self) -> ActorRef<u32> {
            let actor = self.route.spawn_incarnation(&self.context).unwrap();
            actor.stop().unwrap();
            actor.when_terminated().await;
            actor
        }

        fn register(&self, actor: &ActorRef<u32>, taken: usize, rest: &[u32]) {
            self.route.register_incarnation(
                &mut self.route.lock_actors(),
                self.context.clone(),
                actor,
                taken,
                rest.iter().copied().collect(),
            );
        }

        /// Dead letters published until none arrives for a while.
        async fn dead_letter_reasons(&mut self) -> Vec<DeadLetterReason> {
            let mut reasons = Vec::new();
            while let Ok(Ok(dead_letter)) =
                tokio::time::timeout(Duration::from_millis(100), self.dead_letters.recv()).await
            {
                reasons.push(dead_letter.reason);
            }
            reasons
        }
    }

    #[tokio::test]
    async fn an_incarnation_that_stopped_after_taking_some_leaves_the_rest_to_the_next() {
        let mut fixture = fixture("rest-held-again", 8);
        let stopped = fixture.stopped_incarnation().await;
        fixture.gate.add_permits(3);

        fixture.register(&stopped, 1, &[1, 2, 3]);

        assert_eq!(fixture.dead_letter_reasons().await, []);
        assert_eq!(*fixture.log.lock().unwrap(), [(2, 1), (2, 2), (2, 3)]);
        assert_eq!(fixture.route.entity_count(), 1);
    }

    /// Without this an entity that stops every time it starts would be started again
    /// and again for the same messages.
    #[tokio::test]
    async fn an_incarnation_that_stopped_before_taking_any_ends_the_chain() {
        let mut fixture = fixture("rest-dropped", 8);
        let stopped = fixture.stopped_incarnation().await;

        fixture.register(&stopped, 0, &[1, 2, 3]);

        assert_eq!(
            fixture.dead_letter_reasons().await,
            [DeadLetterReason::MailboxClosed; 3]
        );
        assert_eq!(fixture.incarnations.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.route.entity_count(), 0);
    }

    /// The incarnation is alive, so the rest must not wait for it to stop.
    #[tokio::test]
    async fn a_full_incarnation_keeps_running_and_the_rest_are_dead_letters() {
        let mut fixture = fixture("rest-refused-full", 1);
        let actor = fixture.route.spawn_incarnation(&fixture.context).unwrap();
        actor.tell(10).unwrap();
        while actor.mailbox_depth() > 0 {
            tokio::task::yield_now().await;
        }
        actor.tell(11).unwrap();

        fixture.register(&actor, 1, &[1, 2]);

        assert_eq!(
            fixture.dead_letter_reasons().await,
            [DeadLetterReason::MailboxFull; 2]
        );
        assert_eq!(
            fixture
                .route
                .entity_actor(fixture.context.entity_id())
                .map(|actor| actor.uid()),
            Some(actor.uid())
        );
        fixture.gate.add_permits(2);
    }
}
