//! Event-sourced actor adapter for the local actor runtime.

use std::any::Any;
use std::collections::VecDeque;
use std::fmt::{self, Debug, Formatter};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::Mutex;

use rakka_core::{
    actor_future, Actor, ActorAction, ActorContext, ActorFuture, ActorOptions, ActorPath, ActorRef,
    ActorSystem, DeadLetterReason, Message, RakkaResult, ReplyTo, StopError, TimerHandle,
};

use crate::effect::DurableSideEffect;
use crate::error::{DurableError, DurableResult};
use crate::store::{
    DurableState, EventJournal, EventRecord, PersistFailureBackoff, PersistenceEvent,
    PersistenceId, RecoveryOptions, RetentionCriteria, SequenceNr, SnapshotRecord,
    SnapshotSelection, SnapshotStore, TaggedEvent,
};

/// Runtime signal emitted by an event-sourced actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersistenceSignal {
    /// Recovery is about to load snapshots and replay events.
    RecoveryStarted {
        /// Durable identity being recovered.
        persistence_id: PersistenceId,
    },
    /// Recovery completed.
    RecoveryCompleted {
        /// Durable identity that recovered.
        persistence_id: PersistenceId,
        /// Highest recovered sequence number.
        sequence_nr: SequenceNr,
    },
    /// Events were persisted.
    EventsPersisted {
        /// Durable identity that persisted events.
        persistence_id: PersistenceId,
        /// First persisted sequence number.
        from: SequenceNr,
        /// Last persisted sequence number.
        to: SequenceNr,
    },
    /// Event persistence failed.
    PersistFailed {
        /// Durable identity being written.
        persistence_id: PersistenceId,
        /// Attempt number, starting at zero.
        attempt: u32,
        /// Stable error code.
        error_code: &'static str,
        /// Human-readable error detail.
        message: String,
    },
    /// A snapshot was saved.
    SnapshotSaved {
        /// Durable identity that saved a snapshot.
        persistence_id: PersistenceId,
        /// Snapshot sequence number.
        sequence_nr: SequenceNr,
    },
    /// A snapshot save failed.
    SnapshotFailed {
        /// Durable identity being snapshotted.
        persistence_id: PersistenceId,
        /// Attempt number, starting at zero.
        attempt: u32,
        /// Stable error code.
        error_code: &'static str,
        /// Human-readable error detail.
        message: String,
    },
    /// The actor is about to recover after a restart.
    PreRestart {
        /// Durable identity being restarted.
        persistence_id: PersistenceId,
    },
    /// The actor stopped.
    PostStop {
        /// Durable identity that stopped.
        persistence_id: PersistenceId,
    },
}

/// The number of commands an event-sourced actor's stash holds unless the
/// actor says otherwise: the default mailbox capacity.
pub const DEFAULT_EVENT_SOURCED_STASH_CAPACITY: usize = rakka_core::DEFAULT_MAILBOX_CAPACITY;

/// Explicit stash directive carried by an event-sourced effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StashDirective {
    /// Do not modify the stash.
    None,
    /// The effect holds a command for the runtime to stash
    /// ([`EventSourcedEffect::stash`]).
    Stash,
    /// Re-deliver every stashed command once the effect commits
    /// ([`EventSourcedEffect::unstash_all`]).
    UnstashAll,
}

/// Boxed future returned by event-sourced actor command handlers.
pub type EventSourcedActorFuture<'a, E> =
    Pin<Box<dyn Future<Output = DurableResult<EventSourcedEffect<E>>> + Send + 'a>>;

/// Wraps an async block as an event-sourced actor future.
pub fn event_sourced_actor_future<'a, E>(
    future: impl Future<Output = DurableResult<EventSourcedEffect<E>>> + Send + 'a,
) -> EventSourcedActorFuture<'a, E>
where
    E: PersistenceEvent,
{
    Box::pin(future)
}

/// Event-sourced actor behavior.
pub trait EventSourcedActor: Send + 'static {
    /// Typed command protocol accepted by this actor.
    type Command: Message;
    /// Persisted event type.
    type Event: PersistenceEvent;
    /// Recovered state type.
    type State: DurableState;

    /// Stable durable identity for this actor instance.
    fn persistence_id(&self) -> PersistenceId;

    /// Empty state used when no events or snapshots exist.
    fn empty_state(&self) -> Self::State;

    /// Handles one command against the current recovered state.
    fn handle_command<'a>(
        &'a mut self,
        ctx: &'a mut EventSourcedActorContext<'a, Self::Command>,
        state: &'a Self::State,
        command: Self::Command,
    ) -> EventSourcedActorFuture<'a, Self::Event>;

    /// Applies one persisted event to a state value.
    fn apply_event(&mut self, state: &Self::State, event: &Self::Event) -> Self::State;

    /// Returns the snapshot retention policy.
    fn retention_criteria(&self) -> RetentionCriteria {
        RetentionCriteria::disabled()
    }

    /// Returns the retry policy used for failed persistence writes.
    fn persist_failure_backoff(&self) -> PersistFailureBackoff {
        PersistFailureBackoff::disabled()
    }

    /// Returns how many commands this actor's stash holds.
    ///
    /// Read once when the runtime is built, and again after a restart. A
    /// command stashed while the stash is full is dropped, and a dead letter
    /// with reason
    /// [`DeadLetterReason::StashFull`]
    /// is published; 0 drops every stash.
    fn stash_capacity(&self) -> usize {
        DEFAULT_EVENT_SOURCED_STASH_CAPACITY
    }

    /// Handles event-sourced runtime signals.
    fn on_signal(&mut self, _signal: PersistenceSignal) -> DurableResult<()> {
        Ok(())
    }
}

/// Event-sourced actor context.
pub struct EventSourcedActorContext<'a, M>
where
    M: Message,
{
    actor_context: &'a mut ActorContext<M>,
    persistence_id: PersistenceId,
    sequence_nr: SequenceNr,
}

impl<'a, M> EventSourcedActorContext<'a, M>
where
    M: Message,
{
    fn new(
        actor_context: &'a mut ActorContext<M>,
        persistence_id: PersistenceId,
        sequence_nr: SequenceNr,
    ) -> Self {
        Self {
            actor_context,
            persistence_id,
            sequence_nr,
        }
    }

    /// Returns the durable persistence id.
    #[must_use]
    pub fn persistence_id(&self) -> &PersistenceId {
        &self.persistence_id
    }

    /// Returns the highest recovered event sequence number.
    #[must_use]
    pub const fn sequence_nr(&self) -> SequenceNr {
        self.sequence_nr
    }

    /// Returns this actor's local actor ref.
    #[must_use]
    pub fn myself(&self) -> &ActorRef<M> {
        self.actor_context.myself()
    }

    /// Schedules a message to this actor once.
    pub fn schedule_once(&self, delay: std::time::Duration, msg: M) -> TimerHandle<M> {
        self.actor_context.schedule_once(delay, msg)
    }

    /// Stops a child actor.
    pub fn stop_child<T>(&self, child: &ActorRef<T>) -> Result<(), StopError>
    where
        T: Message,
    {
        self.actor_context.stop_child(child)
    }

    /// Returns the underlying local actor context for advanced local-runtime operations.
    pub fn actor_context(&mut self) -> &mut ActorContext<M> {
        self.actor_context
    }

    /// Creates a side effect that replies after the event-sourced effect commits.
    pub fn reply_after_persist<R>(
        &self,
        reply_to: ReplyTo<R>,
        reply: R,
    ) -> impl FnOnce() + Send + 'static
    where
        R: Send + 'static,
    {
        move || {
            let _ = reply_to.reply(reply);
        }
    }
}

/// A value an effect stashes, with the name of its type for a refusal.
struct StashedValue {
    value: Box<dyn Any + Send>,
    type_name: &'static str,
}

/// Command effect returned by an event-sourced actor.
pub struct EventSourcedEffect<E>
where
    E: PersistenceEvent,
{
    events: Vec<TaggedEvent<E>>,
    snapshot: bool,
    stop: bool,
    stash: StashDirective,
    stashed: Option<StashedValue>,
    unhandled: bool,
    side_effects: Vec<DurableSideEffect>,
}

impl<E> EventSourcedEffect<E>
where
    E: PersistenceEvent,
{
    /// Persists no events.
    #[must_use]
    pub fn none() -> Self {
        Self {
            events: Vec::new(),
            snapshot: false,
            stop: false,
            stash: StashDirective::None,
            stashed: None,
            unhandled: false,
            side_effects: Vec::new(),
        }
    }

    /// Marks a command as unhandled without persisting an event.
    ///
    /// The runtime publishes a dead letter with reason
    /// [`DeadLetterReason::Unhandled`]
    /// for the actor's path and command type, after the effect's side effects
    /// run.
    #[must_use]
    pub fn unhandled() -> Self {
        Self {
            unhandled: true,
            ..Self::none()
        }
    }

    /// Persists one untagged event.
    #[must_use]
    pub fn persist(event: E) -> Self {
        Self::persist_tagged(TaggedEvent::new(event))
    }

    /// Persists one tagged event.
    #[must_use]
    pub fn persist_tagged(event: TaggedEvent<E>) -> Self {
        Self {
            events: vec![event],
            snapshot: false,
            stop: false,
            stash: StashDirective::None,
            stashed: None,
            unhandled: false,
            side_effects: Vec::new(),
        }
    }

    /// Persists all events in order.
    #[must_use]
    pub fn persist_all<I, T>(events: I) -> Self
    where
        I: IntoIterator<Item = T>,
        T: Into<TaggedEvent<E>>,
    {
        Self {
            events: events.into_iter().map(Into::into).collect(),
            snapshot: false,
            stop: false,
            stash: StashDirective::None,
            stashed: None,
            unhandled: false,
            side_effects: Vec::new(),
        }
    }

    /// Stashes `command` without persisting an event.
    ///
    /// The handler hands the command back, since it took it by value. The
    /// runtime keeps it, unhandled, at the back of the actor's stash until an
    /// effect unstashes ([`unstash_all`](Self::unstash_all),
    /// [`then_unstash_all`](Self::then_unstash_all)). `command` may be the
    /// command being handled or another value of the actor's command type; a
    /// value of any other type is refused when the effect is applied, with
    /// `stash-command-type`, and the actor fails.
    ///
    /// The stash is bounded by
    /// [`EventSourcedActor::stash_capacity`]: a command stashed while it is
    /// full is dropped, with a `StashFull` dead letter. Stashed commands are
    /// not durable: a stop or a restart discards them, each with a
    /// `StashDiscarded` dead letter. A dropped or discarded command drops its
    /// `ReplyTo`, so an asker gets `AskError::ReplyDropped`. A stop discards
    /// them before the actor is reported terminated. A restart discards them
    /// when it replaces the actor, so under
    /// [`SupervisionStrategy::RestartWithBackoff`](rakka_core::SupervisionStrategy::RestartWithBackoff)
    /// an asker waits out the delay first.
    #[must_use]
    pub fn stash<C>(command: C) -> Self
    where
        C: Message,
    {
        Self {
            stash: StashDirective::Stash,
            stashed: Some(StashedValue {
                value: Box::new(command),
                type_name: std::any::type_name::<C>(),
            }),
            ..Self::none()
        }
    }

    /// Re-delivers every stashed command without persisting an event.
    ///
    /// The runtime hands the stashed commands to the command handler again,
    /// oldest first, inside the same message handling, so they are handled
    /// before the actor takes its next mailbox message. A re-delivered command
    /// may stash again: it goes to the back, and this pass does not re-deliver
    /// it unless a later re-delivered command unstashes too, which extends the
    /// pass to everything then stashed. A re-delivered command that stops the
    /// actor ends the pass, and the rest of the stash is discarded.
    ///
    /// A re-delivered command that fails ends the pass too. Under
    /// [`SupervisionStrategy::Resume`](rakka_core::SupervisionStrategy::Resume)
    /// the commands it had not reached stay stashed, in order, unanswered and
    /// with no dead letter, until an effect unstashes again; newer mailbox
    /// messages are handled meanwhile. A restart or a stop discards them with
    /// the rest of the stash.
    #[must_use]
    pub fn unstash_all() -> Self {
        Self {
            stash: StashDirective::UnstashAll,
            ..Self::none()
        }
    }

    /// Re-delivers every stashed command after this effect commits, as
    /// [`unstash_all`](Self::unstash_all) does, under the same rules for a
    /// re-delivered command that stops or fails: for example
    /// `persist(Unlocked).then_unstash_all()`.
    ///
    /// An effect that also stashes a command is refused when applied, with
    /// `stash-conflict`, and the actor fails.
    #[must_use]
    pub fn then_unstash_all(mut self) -> Self {
        self.stash = StashDirective::UnstashAll;
        self
    }

    /// Stops the actor without persisting an event.
    #[must_use]
    pub fn stop() -> Self {
        Self {
            events: Vec::new(),
            snapshot: false,
            stop: true,
            stash: StashDirective::None,
            stashed: None,
            unhandled: false,
            side_effects: Vec::new(),
        }
    }

    /// Saves a snapshot after persisting and applying this effect.
    #[must_use]
    pub fn then_snapshot(mut self) -> Self {
        self.snapshot = true;
        self
    }

    /// Stops the actor after this effect is applied.
    #[must_use]
    pub fn and_stop(mut self) -> Self {
        self.stop = true;
        self
    }

    /// Runs a side effect after selected events and snapshot commit.
    #[must_use]
    pub fn then_run(mut self, side_effect: impl FnOnce() + Send + 'static) -> Self {
        self.side_effects.push(Box::new(side_effect));
        self
    }

    /// Replies after selected events and snapshot commit.
    #[must_use]
    pub fn then_reply<R>(self, reply_to: ReplyTo<R>, reply: R) -> Self
    where
        R: Send + 'static,
    {
        self.then_run(move || {
            let _ = reply_to.reply(reply);
        })
    }

    /// Replies without persisting an event.
    #[must_use]
    pub fn reply<R>(reply_to: ReplyTo<R>, reply: R) -> Self
    where
        R: Send + 'static,
    {
        Self::none().then_reply(reply_to, reply)
    }

    /// Persists no events and sends no reply.
    #[must_use]
    pub fn no_reply() -> Self {
        Self::none()
    }

    /// Returns the selected events.
    #[must_use]
    pub fn events(&self) -> &[TaggedEvent<E>] {
        &self.events
    }

    /// Returns true if this effect should save a snapshot.
    #[must_use]
    pub const fn should_snapshot(&self) -> bool {
        self.snapshot
    }

    /// Returns true if the actor should stop after this effect.
    #[must_use]
    pub const fn should_stop(&self) -> bool {
        self.stop
    }

    /// Returns the stash directive selected by this effect.
    #[must_use]
    pub const fn stash_directive(&self) -> StashDirective {
        self.stash
    }

    /// Returns true when this effect marks a command as unhandled.
    #[must_use]
    pub const fn is_unhandled(&self) -> bool {
        self.unhandled
    }

    /// Takes the command this effect stashes, for testkits and anything else
    /// that applies effects itself; the runtime applies the same rules.
    ///
    /// Answers `Ok(None)` when the effect stashes nothing. Refuses an effect
    /// that both stashes and unstashes with [`DurableError::StashConflict`],
    /// and a held value that is not a `C` with
    /// [`DurableError::StashCommandType`]. A refused value stays in the effect,
    /// so asking again answers the same refusal, and is dropped with it.
    pub fn take_stashed_command<C>(&mut self) -> DurableResult<Option<C>>
    where
        C: Message,
    {
        if self.stashed.is_some() && self.stash == StashDirective::UnstashAll {
            return Err(DurableError::StashConflict);
        }
        let Some(held) = self.stashed.take() else {
            return Ok(None);
        };
        let StashedValue { value, type_name } = held;
        match value.downcast::<C>() {
            Ok(command) => Ok(Some(*command)),
            Err(value) => {
                self.stashed = Some(StashedValue { value, type_name });
                Err(DurableError::StashCommandType {
                    expected: std::any::type_name::<C>(),
                    actual: type_name,
                })
            }
        }
    }

    fn into_parts(self) -> EventSourcedEffectParts<E> {
        (
            self.events,
            self.snapshot,
            self.stop,
            self.stash,
            self.unhandled,
            self.side_effects,
        )
    }

    /// Splits this effect into parts for behavior testkits.
    ///
    /// A command the effect stashes is not among the parts and is dropped
    /// here; take it first with
    /// [`take_stashed_command`](Self::take_stashed_command).
    #[must_use]
    pub fn into_test_parts(self) -> EventSourcedEffectParts<E> {
        self.into_parts()
    }
}

impl<E> Debug for EventSourcedEffect<E>
where
    E: PersistenceEvent + Debug,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSourcedEffect")
            .field("events", &self.events)
            .field("snapshot", &self.snapshot)
            .field("stop", &self.stop)
            .field("stash", &self.stash)
            .field("stashed_command", &self.stashed.is_some())
            .field("unhandled", &self.unhandled)
            .field("side_effect_count", &self.side_effects.len())
            .finish()
    }
}

/// Parts returned by [`EventSourcedEffect::into_test_parts`].
pub type EventSourcedEffectParts<E> = (
    Vec<TaggedEvent<E>>,
    bool,
    bool,
    StashDirective,
    bool,
    Vec<DurableSideEffect>,
);

/// Spawns an event-sourced actor with default local actor and recovery options.
pub fn spawn_event_sourced_actor<A, Journal, Snapshots>(
    system: &ActorSystem,
    name: impl AsRef<str>,
    actor: A,
    journal: Journal,
    snapshots: Snapshots,
) -> RakkaResult<ActorRef<A::Command>>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
{
    spawn_event_sourced_actor_with_options(
        system,
        name,
        actor,
        journal,
        snapshots,
        ActorOptions::default(),
        RecoveryOptions::default(),
    )
}

/// Spawns an event-sourced actor with explicit local actor and recovery options.
pub fn spawn_event_sourced_actor_with_options<A, Journal, Snapshots>(
    system: &ActorSystem,
    name: impl AsRef<str>,
    actor: A,
    journal: Journal,
    snapshots: Snapshots,
    actor_options: ActorOptions,
    recovery_options: RecoveryOptions,
) -> RakkaResult<ActorRef<A::Command>>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
{
    let actor = Mutex::new(Some(actor));
    let journal = Mutex::new(Some(journal));
    let snapshots = Mutex::new(Some(snapshots));
    system.spawn_actor_with_options(
        name,
        move || {
            let actor = actor
                .lock()
                .expect("event-sourced actor factory mutex poisoned")
                .take()
                .expect("single-use event-sourced actor factory cannot restart");
            let journal = journal
                .lock()
                .expect("event journal factory mutex poisoned")
                .take()
                .expect("single-use event journal factory cannot restart");
            let snapshots = snapshots
                .lock()
                .expect("snapshot store factory mutex poisoned")
                .take()
                .expect("single-use snapshot store factory cannot restart");
            EventSourcedActorRuntime::new(actor, journal, snapshots, recovery_options)
        },
        actor_options,
    )
}

/// Spawns a restartable event-sourced actor factory with default options.
pub fn spawn_event_sourced_actor_factory<A, Journal, Snapshots, Factory>(
    system: &ActorSystem,
    name: impl AsRef<str>,
    factory: Factory,
    journal: Journal,
    snapshots: Snapshots,
) -> RakkaResult<ActorRef<A::Command>>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
    Factory: Fn() -> A + Send + Sync + 'static,
{
    spawn_event_sourced_actor_factory_with_options(
        system,
        name,
        factory,
        journal,
        snapshots,
        ActorOptions::default(),
        RecoveryOptions::default(),
    )
}

/// Spawns a restartable event-sourced actor factory with explicit options.
pub fn spawn_event_sourced_actor_factory_with_options<A, Journal, Snapshots, Factory>(
    system: &ActorSystem,
    name: impl AsRef<str>,
    factory: Factory,
    journal: Journal,
    snapshots: Snapshots,
    actor_options: ActorOptions,
    recovery_options: RecoveryOptions,
) -> RakkaResult<ActorRef<A::Command>>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
    Factory: Fn() -> A + Send + Sync + 'static,
{
    system.spawn_actor_with_options(
        name,
        move || {
            EventSourcedActorRuntime::new(
                factory(),
                journal.clone(),
                snapshots.clone(),
                recovery_options,
            )
        },
        actor_options,
    )
}

struct EventSourcedActorRuntime<A, Journal, Snapshots>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
{
    actor: A,
    journal: Journal,
    snapshots: Snapshots,
    persistence_id: PersistenceId,
    recovery_options: RecoveryOptions,
    recovered: Option<RecoveredState<A::State>>,
    /// Commands stashed and not yet re-delivered, oldest first.
    stash: VecDeque<A::Command>,
    stash_capacity: usize,
    /// Where a discarded stash is reported: taken from the context when the
    /// runtime starts or restarts. A runtime that never started holds an empty
    /// stash.
    dead_letters: Option<(ActorSystem, ActorPath)>,
}

/// What applying one effect asks of the runtime next.
struct AppliedEffect {
    action: ActorAction,
    unstash: bool,
}

impl<A, Journal, Snapshots> EventSourcedActorRuntime<A, Journal, Snapshots>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
{
    fn new(
        actor: A,
        journal: Journal,
        snapshots: Snapshots,
        recovery_options: RecoveryOptions,
    ) -> Self {
        let persistence_id = actor.persistence_id();
        let stash_capacity = actor.stash_capacity();
        Self {
            actor,
            journal,
            snapshots,
            persistence_id,
            recovery_options,
            recovered: None,
            stash: VecDeque::new(),
            stash_capacity,
            dead_letters: None,
        }
    }

    async fn recover(&mut self) -> RakkaResult<()> {
        self.actor
            .on_signal(PersistenceSignal::RecoveryStarted {
                persistence_id: self.persistence_id.clone(),
            })
            .map_err(|error| error.into_rakka_error())?;
        let snapshot = self
            .snapshots
            .load(
                &self.persistence_id,
                self.recovery_options.snapshot_selection,
            )
            .await
            .map_err(|error| error.into_rakka_error())?;
        let (mut state, mut sequence_nr) = match snapshot {
            Some(snapshot) => snapshot.into_parts(),
            None => (self.actor.empty_state(), SequenceNr::INITIAL),
        };

        let replay_from = replay_from_after_snapshot(sequence_nr, self.recovery_options);
        if replay_from <= self.recovery_options.replay_to {
            let replayed = self
                .journal
                .replay(
                    &self.persistence_id,
                    replay_from,
                    self.recovery_options.replay_to,
                )
                .await
                .map_err(|error| error.into_rakka_error())?;
            for record in replayed {
                sequence_nr = record.metadata.sequence_nr;
                state = self.actor.apply_event(&state, &record.event);
            }
        }

        self.recovered = Some(RecoveredState { state, sequence_nr });
        self.actor
            .on_signal(PersistenceSignal::RecoveryCompleted {
                persistence_id: self.persistence_id.clone(),
                sequence_nr,
            })
            .map_err(|error| error.into_rakka_error())?;
        Ok(())
    }

    /// Hands one command to the actor's command handler against the current
    /// state.
    async fn command_effect(
        &mut self,
        ctx: &mut ActorContext<A::Command>,
        command: A::Command,
    ) -> RakkaResult<EventSourcedEffect<A::Event>> {
        let recovered = self.recovered.as_ref().ok_or_else(|| {
            crate::DurableError::NotRecovered {
                persistence_id: self.persistence_id.clone(),
            }
            .into_rakka_error()
        })?;
        let state = recovered.state.clone();
        let sequence_nr = recovered.sequence_nr;
        let persistence_id = self.persistence_id.clone();
        let mut event_ctx = EventSourcedActorContext::new(ctx, persistence_id, sequence_nr);
        self.actor
            .handle_command(&mut event_ctx, &state, command)
            .await
            .map_err(|error| error.into_rakka_error())
    }

    /// Drops every stashed command, oldest first, each with a dead letter.
    ///
    /// Dropping a command runs its own code, which can panic. Each panic is
    /// caught, so it neither keeps the rest from being discarded nor ends an
    /// actor that is restarting.
    fn discard_stash(&mut self) {
        let Some((system, path)) = self.dead_letters.as_ref() else {
            return;
        };
        while let Some(command) = self.stash.pop_front() {
            crate::dead_letters::publish::<A::Command>(
                system,
                path,
                DeadLetterReason::StashDiscarded,
            );
            let _ = catch_unwind(AssertUnwindSafe(|| drop(command)));
        }
    }

    /// Re-delivers the stashed commands, oldest first, before the actor takes
    /// its next mailbox message.
    ///
    /// The pass owes the commands stashed when it starts. A command it
    /// re-delivers may stash again, behind the rest; a re-delivered command
    /// that unstashes extends the pass to everything then stashed. The stash
    /// never grows during a pass (each re-delivery takes one command off and
    /// puts at most one back), and only an effect that puts nothing back can
    /// extend it, so the pass ends. A failure leaves the commands it did not
    /// reach stashed, in order.
    async fn unstash_all(
        &mut self,
        ctx: &mut ActorContext<A::Command>,
    ) -> RakkaResult<ActorAction> {
        let mut owed = self.stash.len();
        while owed > 0 {
            let Some(command) = self.stash.pop_front() else {
                break;
            };
            owed -= 1;
            let effect = self.command_effect(ctx, command).await?;
            let applied = self.apply_effect(ctx, effect).await?;
            if matches!(applied.action, ActorAction::Stop) {
                return Ok(ActorAction::Stop);
            }
            if applied.unstash {
                owed = self.stash.len();
            }
        }
        Ok(ActorAction::Continue)
    }

    /// Applies one effect: persists its events, saves its snapshot, runs its
    /// side effects, then reports it unhandled or stashes its command. It
    /// never starts a pass; it says whether one is owed.
    async fn apply_effect(
        &mut self,
        ctx: &ActorContext<A::Command>,
        mut effect: EventSourcedEffect<A::Event>,
    ) -> RakkaResult<AppliedEffect> {
        let stashed = effect
            .take_stashed_command::<A::Command>()
            .map_err(|error| error.into_rakka_error())?;
        let (events, snapshot, stop, stash, unhandled, side_effects) = effect.into_parts();
        let recovered = self.recovered.as_ref().ok_or_else(|| {
            crate::DurableError::NotRecovered {
                persistence_id: self.persistence_id.clone(),
            }
            .into_rakka_error()
        })?;
        let mut state = recovered.state.clone();
        let mut sequence_nr = recovered.sequence_nr;
        let mut persisted_events = false;

        if !events.is_empty() {
            let persisted = self.append_with_backoff(sequence_nr, events).await?;
            let first_sequence_nr = persisted
                .first()
                .map_or(sequence_nr.next(), |record| record.metadata.sequence_nr);
            for record in persisted {
                sequence_nr = record.metadata.sequence_nr;
                state = self.actor.apply_event(&state, &record.event);
            }
            persisted_events = true;
            self.actor
                .on_signal(PersistenceSignal::EventsPersisted {
                    persistence_id: self.persistence_id.clone(),
                    from: first_sequence_nr,
                    to: sequence_nr,
                })
                .map_err(|error| error.into_rakka_error())?;
        }

        let retention = self.actor.retention_criteria();
        if snapshot || (persisted_events && retention.should_snapshot(sequence_nr)) {
            self.save_snapshot_with_backoff(sequence_nr, state.clone())
                .await?;
            self.apply_retention(sequence_nr).await?;
        }

        self.recovered = Some(RecoveredState { state, sequence_nr });

        for side_effect in side_effects {
            side_effect();
        }

        if unhandled {
            crate::dead_letters::publish::<A::Command>(
                ctx.system(),
                ctx.path(),
                DeadLetterReason::Unhandled,
            );
        }

        if let Some(command) = stashed {
            if self.stash.len() < self.stash_capacity {
                self.stash.push_back(command);
            } else {
                drop(command);
                crate::dead_letters::publish::<A::Command>(
                    ctx.system(),
                    ctx.path(),
                    DeadLetterReason::StashFull,
                );
            }
        }

        if stop {
            return Ok(AppliedEffect {
                action: ActorAction::Stop,
                unstash: false,
            });
        }
        Ok(AppliedEffect {
            action: ActorAction::Continue,
            unstash: stash == StashDirective::UnstashAll,
        })
    }

    async fn append_with_backoff(
        &mut self,
        expected_sequence_nr: SequenceNr,
        events: Vec<TaggedEvent<A::Event>>,
    ) -> RakkaResult<Vec<EventRecord<A::Event>>> {
        let backoff = self.actor.persist_failure_backoff();
        let mut attempt = 0;

        loop {
            match self
                .journal
                .append(&self.persistence_id, expected_sequence_nr, events.clone())
                .await
            {
                Ok(records) => return Ok(records),
                Err(error) => {
                    self.actor
                        .on_signal(PersistenceSignal::PersistFailed {
                            persistence_id: self.persistence_id.clone(),
                            attempt,
                            error_code: error.code(),
                            message: error.to_string(),
                        })
                        .map_err(|error| error.into_rakka_error())?;
                    if attempt >= backoff.max_retries() {
                        return Err(error.into_rakka_error());
                    }
                    attempt += 1;
                    tokio::time::sleep(backoff.retry_delay()).await;
                }
            }
        }
    }

    async fn save_snapshot_with_backoff(
        &mut self,
        sequence_nr: SequenceNr,
        state: A::State,
    ) -> RakkaResult<()> {
        let backoff = self.actor.persist_failure_backoff();
        let mut attempt = 0;

        loop {
            match self
                .snapshots
                .save(&self.persistence_id, sequence_nr, state.clone())
                .await
            {
                Ok(_record) => {
                    self.actor
                        .on_signal(PersistenceSignal::SnapshotSaved {
                            persistence_id: self.persistence_id.clone(),
                            sequence_nr,
                        })
                        .map_err(|error| error.into_rakka_error())?;
                    return Ok(());
                }
                Err(error) => {
                    self.actor
                        .on_signal(PersistenceSignal::SnapshotFailed {
                            persistence_id: self.persistence_id.clone(),
                            attempt,
                            error_code: error.code(),
                            message: error.to_string(),
                        })
                        .map_err(|error| error.into_rakka_error())?;
                    if attempt >= backoff.max_retries() {
                        return Err(error.into_rakka_error());
                    }
                    attempt += 1;
                    tokio::time::sleep(backoff.retry_delay()).await;
                }
            }
        }
    }

    async fn apply_retention(
        &mut self,
        latest_snapshot_sequence_nr: SequenceNr,
    ) -> RakkaResult<()> {
        let retention = self.actor.retention_criteria();
        let keep = retention.keep_snapshots_count();

        if keep != usize::MAX {
            let snapshots = self
                .snapshots
                .list(&self.persistence_id, SnapshotSelection::latest())
                .await
                .map_err(|error| error.into_rakka_error())?;
            for metadata in snapshots.iter().skip(keep) {
                self.snapshots
                    .delete(
                        &self.persistence_id,
                        SnapshotSelection::between(metadata.sequence_nr, metadata.sequence_nr),
                    )
                    .await
                    .map_err(|error| error.into_rakka_error())?;
            }
        }

        if retention.should_delete_events_on_snapshot() {
            let delete_to = if keep == 0 {
                latest_snapshot_sequence_nr
            } else {
                let retained = self
                    .snapshots
                    .list(&self.persistence_id, SnapshotSelection::latest())
                    .await
                    .map_err(|error| error.into_rakka_error())?;
                retained
                    .last()
                    .map_or(latest_snapshot_sequence_nr, |metadata| metadata.sequence_nr)
            };
            self.journal
                .delete_to(&self.persistence_id, delete_to)
                .await
                .map_err(|error| error.into_rakka_error())?;
        }

        Ok(())
    }
}

impl<A, Journal, Snapshots> Actor for EventSourcedActorRuntime<A, Journal, Snapshots>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
{
    type Msg = A::Command;

    fn started<'a>(&'a mut self, ctx: &'a mut ActorContext<Self::Msg>) -> ActorFuture<'a> {
        actor_future(async move {
            self.dead_letters = Some((ctx.system().clone(), ctx.path().clone()));
            self.recover().await?;
            Ok(ActorAction::Continue)
        })
    }

    fn restarted<'a>(
        &'a mut self,
        ctx: &'a mut ActorContext<Self::Msg>,
        _failure: &'a rakka_core::ActorFailure,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            self.dead_letters = Some((ctx.system().clone(), ctx.path().clone()));
            self.actor
                .on_signal(PersistenceSignal::PreRestart {
                    persistence_id: self.persistence_id.clone(),
                })
                .map_err(|error| error.into_rakka_error())?;
            self.recover().await?;
            Ok(ActorAction::Continue)
        })
    }

    fn handle<'a>(
        &'a mut self,
        ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            let effect = self.command_effect(ctx, msg).await?;
            let applied = self.apply_effect(ctx, effect).await?;
            if matches!(applied.action, ActorAction::Stop) {
                return Ok(ActorAction::Stop);
            }
            if applied.unstash {
                return self.unstash_all(ctx).await;
            }
            Ok(ActorAction::Continue)
        })
    }

    fn stopped<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _reason: &'a rakka_core::TerminationReason,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            // Here rather than on the drop, which comes after the actor is
            // reported terminated, and before the hook, which may panic.
            self.discard_stash();
            self.actor
                .on_signal(PersistenceSignal::PostStop {
                    persistence_id: self.persistence_id.clone(),
                })
                .map_err(|error| error.into_rakka_error())?;
            Ok(ActorAction::Continue)
        })
    }
}

/// Discards the stash of a runtime that a restart replaces, which the run loop
/// drops with no hook of its own. A stop has discarded it in `stopped`.
impl<A, Journal, Snapshots> Drop for EventSourcedActorRuntime<A, Journal, Snapshots>
where
    A: EventSourcedActor,
    Journal: EventJournal<A::Event>,
    Snapshots: SnapshotStore<A::State>,
{
    fn drop(&mut self) {
        self.discard_stash();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecoveredState<S>
where
    S: DurableState,
{
    state: S,
    sequence_nr: SequenceNr,
}

trait SnapshotRecordExt<S>
where
    S: DurableState,
{
    fn into_parts(self) -> (S, SequenceNr);
}

impl<S> SnapshotRecordExt<S> for SnapshotRecord<S>
where
    S: DurableState,
{
    fn into_parts(self) -> (S, SequenceNr) {
        (self.snapshot, self.metadata.sequence_nr)
    }
}

fn replay_from_after_snapshot(
    snapshot_sequence_nr: SequenceNr,
    options: RecoveryOptions,
) -> SequenceNr {
    let after_snapshot = snapshot_sequence_nr.next();
    if after_snapshot > options.replay_from {
        after_snapshot
    } else {
        options.replay_from
    }
}
