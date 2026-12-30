//! An event-sourced actor's stash and `unhandled()` (issue #287).
//!
//! The fixture is a gate: `Work` is handled while the gate is open. Every
//! command is sent with `tell` and a one-shot reply channel made here, so the
//! order the mailbox sees is the order the test writes, and a reply that never
//! comes is seen as a dropped channel under a timeout, never as a hang.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rakka_core::{
    ActorFailure, ActorOptions, ActorRef, ActorSystem, AskError, DeadLetter, DeadLetterReason,
    ReplyTo, SupervisionStrategy, TerminationReason,
};
use rakka_persistence::{
    event_sourced_actor_future, spawn_event_sourced_actor_factory_with_options,
    spawn_event_sourced_actor_with_options, DurableError, DurableResult, EventJournal,
    EventSourcedActor, EventSourcedActorContext, EventSourcedActorFuture, EventSourcedBehavior,
    EventSourcedEffect, InMemoryEventJournal, InMemorySnapshotStore, PersistenceId,
    PersistenceSignal, RecoveryOptions, SequenceNr, SnapshotSelection, SnapshotStore,
    DEFAULT_EVENT_SOURCED_STASH_CAPACITY,
};
use tokio::sync::{broadcast, oneshot};

/// How long any reply, dead letter or termination may take.
const WAIT: Duration = Duration::from_secs(2);

type Log = Arc<Mutex<Vec<String>>>;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct GateState {
    locked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GateEvent {
    Locked,
    Unlocked,
    Worked(u32),
}

#[derive(Debug)]
enum GateCommand {
    /// Handled while the gate is open, stashed while it is locked.
    Work {
        id: u32,
        reply_to: ReplyTo<u32>,
    },
    Lock,
    Unlock,
    /// `unstash_all()` alone.
    Release,
    /// `persist(Unlocked).then_unstash_all()`.
    UnlockAndRelease,
    /// Unarmed: stashes itself armed, whatever the state. Armed: locks again.
    Relock {
        armed: bool,
    },
    /// Unarmed: stashes itself armed. Armed: unlocks and unstashes.
    ReleaseLater {
        armed: bool,
    },
    /// Unarmed: stashes itself armed. Armed: the handler fails.
    FailLater {
        armed: bool,
    },
    /// Unarmed: stashes itself armed. Armed: the handler panics.
    PanicLater {
        armed: bool,
    },
    /// Unarmed: stashes itself armed. Armed: stops the actor.
    StopLater {
        armed: bool,
    },
    /// Stashed whatever the state, and says how it was dropped.
    Hold(DropProbe),
    /// Stashes itself and stops the actor in one effect.
    StashAndStop {
        reply_to: ReplyTo<u32>,
    },
    StopNow,
    FailNow,
    Ignore,
    /// Stashes a value that is not a `GateCommand`.
    StashWrongType {
        reply_to: ReplyTo<u32>,
    },
    /// Stashes and unstashes in one effect.
    StashAndRelease {
        reply_to: ReplyTo<u32>,
    },
    Log {
        reply_to: ReplyTo<Vec<String>>,
    },
}

/// Records, when it is dropped, whether its actor was already reported
/// terminated.
#[derive(Debug)]
struct DropProbe {
    gate: ActorRef<GateCommand>,
    terminated_first: Arc<Mutex<Option<bool>>>,
    /// Whether dropping it panics, as a message's own code may.
    panics: bool,
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        *self.terminated_first.lock().expect("probe mutex") = Some(self.gate.is_terminated());
        assert!(!self.panics, "the probe panics as it is dropped");
    }
}

struct Gate {
    persistence_id: PersistenceId,
    log: Log,
    stash_capacity: usize,
    /// Whether the gate's `PostStop` hook panics.
    post_stop_panics: bool,
}

impl Gate {
    fn record(&self, entry: impl Into<String>) {
        self.log.lock().expect("log mutex").push(entry.into());
    }

    fn decide(
        &mut self,
        state: &GateState,
        command: GateCommand,
    ) -> DurableResult<EventSourcedEffect<GateEvent>> {
        Ok(match command {
            GateCommand::Work { id, reply_to } if state.locked => {
                self.record(format!("stash-{id}"));
                EventSourcedEffect::stash(GateCommand::Work { id, reply_to })
            }
            GateCommand::Work { id, reply_to } => {
                self.record(format!("work-{id}"));
                EventSourcedEffect::persist(GateEvent::Worked(id)).then_reply(reply_to, id)
            }
            GateCommand::Lock => EventSourcedEffect::persist(GateEvent::Locked),
            GateCommand::Unlock => EventSourcedEffect::persist(GateEvent::Unlocked),
            GateCommand::Release => EventSourcedEffect::unstash_all(),
            GateCommand::UnlockAndRelease => {
                EventSourcedEffect::persist(GateEvent::Unlocked).then_unstash_all()
            }
            GateCommand::Relock { armed } => {
                self.record("relock");
                if armed {
                    EventSourcedEffect::persist(GateEvent::Locked)
                } else {
                    EventSourcedEffect::stash(GateCommand::Relock { armed: true })
                }
            }
            GateCommand::ReleaseLater { armed } => {
                self.record("release-later");
                if armed {
                    EventSourcedEffect::persist(GateEvent::Unlocked).then_unstash_all()
                } else {
                    EventSourcedEffect::stash(GateCommand::ReleaseLater { armed: true })
                }
            }
            GateCommand::FailLater { armed } => {
                self.record("fail-later");
                if armed {
                    return Err(DurableError::store("gate", "fail-later"));
                }
                EventSourcedEffect::stash(GateCommand::FailLater { armed: true })
            }
            GateCommand::PanicLater { armed } => {
                self.record("panic-later");
                assert!(!armed, "the armed command panics");
                EventSourcedEffect::stash(GateCommand::PanicLater { armed: true })
            }
            GateCommand::Hold(probe) => EventSourcedEffect::stash(GateCommand::Hold(probe)),
            GateCommand::StashAndStop { reply_to } => {
                EventSourcedEffect::stash(GateCommand::StashAndStop { reply_to }).and_stop()
            }
            GateCommand::StopLater { armed } => {
                self.record("stop-later");
                if armed {
                    EventSourcedEffect::stop()
                } else {
                    EventSourcedEffect::stash(GateCommand::StopLater { armed: true })
                }
            }
            GateCommand::StopNow => EventSourcedEffect::stop(),
            GateCommand::FailNow => return Err(DurableError::store("gate", "fail-now")),
            GateCommand::Ignore => EventSourcedEffect::unhandled(),
            GateCommand::StashWrongType { reply_to } => {
                EventSourcedEffect::stash(String::from("not a command"))
                    .then_snapshot()
                    .then_reply(reply_to, 0)
            }
            GateCommand::StashAndRelease { reply_to } => {
                EventSourcedEffect::stash(GateCommand::Lock)
                    .then_unstash_all()
                    .then_snapshot()
                    .then_reply(reply_to, 0)
            }
            GateCommand::Log { reply_to } => {
                let log = self.log.lock().expect("log mutex").clone();
                EventSourcedEffect::reply(reply_to, log)
            }
        })
    }
}

impl EventSourcedActor for Gate {
    type Command = GateCommand;
    type Event = GateEvent;
    type State = GateState;

    fn persistence_id(&self) -> PersistenceId {
        self.persistence_id.clone()
    }

    fn empty_state(&self) -> Self::State {
        GateState::default()
    }

    fn handle_command<'a>(
        &'a mut self,
        _ctx: &'a mut EventSourcedActorContext<'a, Self::Command>,
        state: &'a Self::State,
        command: Self::Command,
    ) -> EventSourcedActorFuture<'a, Self::Event> {
        let effect = self.decide(state, command);
        event_sourced_actor_future(async move { effect })
    }

    fn stash_capacity(&self) -> usize {
        self.stash_capacity
    }

    fn on_signal(&mut self, signal: PersistenceSignal) -> DurableResult<()> {
        let stopping = matches!(signal, PersistenceSignal::PostStop { .. });
        assert!(!(stopping && self.post_stop_panics), "the hook panics");
        Ok(())
    }

    fn apply_event(&mut self, state: &Self::State, event: &Self::Event) -> Self::State {
        match event {
            GateEvent::Locked => GateState { locked: true },
            GateEvent::Unlocked => GateState { locked: false },
            GateEvent::Worked(_) => state.clone(),
        }
    }
}

struct Fixture {
    system: ActorSystem,
    gate: ActorRef<GateCommand>,
    journal: InMemoryEventJournal<GateEvent>,
    snapshots: InMemorySnapshotStore<GateState>,
    persistence_id: PersistenceId,
    dead_letters: broadcast::Receiver<DeadLetter>,
}

impl Fixture {
    /// A gate with the default stash capacity and supervision.
    fn gate(name: &str) -> Self {
        Self::spawn(
            name,
            DEFAULT_EVENT_SOURCED_STASH_CAPACITY,
            ActorOptions::default(),
        )
    }

    fn spawn(name: &str, stash_capacity: usize, options: ActorOptions) -> Self {
        Self::spawn_gate(name, stash_capacity, false, options)
    }

    fn with_a_panicking_stop_hook(name: &str) -> Self {
        Self::spawn_gate(
            name,
            DEFAULT_EVENT_SOURCED_STASH_CAPACITY,
            true,
            ActorOptions::default(),
        )
    }

    fn spawn_gate(
        name: &str,
        stash_capacity: usize,
        post_stop_panics: bool,
        options: ActorOptions,
    ) -> Self {
        let system = ActorSystem::new(name);
        let dead_letters = system.subscribe_dead_letters();
        let journal = InMemoryEventJournal::new();
        let snapshots = InMemorySnapshotStore::new();
        let persistence_id = PersistenceId::of("gate", name).expect("id should be valid");
        let gate = spawn_event_sourced_actor_with_options(
            &system,
            "gate",
            Gate {
                persistence_id: persistence_id.clone(),
                log: Log::default(),
                stash_capacity,
                post_stop_panics,
            },
            journal.clone(),
            snapshots.clone(),
            options,
            RecoveryOptions::default(),
        )
        .expect("gate should spawn");
        Self {
            system,
            gate,
            journal,
            snapshots,
            persistence_id,
            dead_letters,
        }
    }

    /// A gate spawned from a factory, so a restart builds a fresh runtime over
    /// the same journal and log.
    fn restartable(name: &str, options: ActorOptions) -> Self {
        let system = ActorSystem::new(name);
        let dead_letters = system.subscribe_dead_letters();
        let journal = InMemoryEventJournal::new();
        let snapshots = InMemorySnapshotStore::new();
        let persistence_id = PersistenceId::of("gate", name).expect("id should be valid");
        let log = Log::default();
        let factory_id = persistence_id.clone();
        let gate = spawn_event_sourced_actor_factory_with_options(
            &system,
            "gate",
            move || Gate {
                persistence_id: factory_id.clone(),
                log: log.clone(),
                stash_capacity: DEFAULT_EVENT_SOURCED_STASH_CAPACITY,
                post_stop_panics: false,
            },
            journal.clone(),
            snapshots.clone(),
            options,
            RecoveryOptions::default(),
        )
        .expect("gate should spawn");
        Self {
            system,
            gate,
            journal,
            snapshots,
            persistence_id,
            dead_letters,
        }
    }

    fn tell(&self, command: GateCommand) {
        self.gate.tell(command).expect("gate should accept");
    }

    /// Sends `Work { id }` and returns where its reply will arrive.
    fn send_work(&self, id: u32) -> oneshot::Receiver<u32> {
        let (sender, receiver) = oneshot::channel();
        self.tell(GateCommand::Work {
            id,
            reply_to: ReplyTo::new(sender),
        });
        receiver
    }

    /// The commands the gate has handled, read after everything sent before.
    async fn log(&self) -> Vec<String> {
        let (sender, receiver) = oneshot::channel();
        self.tell(GateCommand::Log {
            reply_to: ReplyTo::new(sender),
        });
        tokio::time::timeout(WAIT, receiver)
            .await
            .expect("log should answer in time")
            .expect("log should answer")
    }

    async fn next_dead_letter(&mut self) -> DeadLetter {
        tokio::time::timeout(WAIT, self.dead_letters.recv())
            .await
            .expect("a dead letter should arrive")
            .expect("dead-letter channel should be open")
    }

    async fn assert_no_dead_letter(&mut self) {
        let extra =
            tokio::time::timeout(Duration::from_millis(100), self.dead_letters.recv()).await;
        assert!(extra.is_err(), "unexpected dead letter: {extra:?}");
    }

    fn assert_letter(&self, letter: &DeadLetter, reason: DeadLetterReason) {
        assert_eq!(letter.reason, reason);
        assert_eq!(letter.recipient, self.gate.path().clone());
        assert_eq!(letter.message_type, std::any::type_name::<GateCommand>());
    }

    /// The error code the gate failed with; panics unless it terminated
    /// because a command failed.
    async fn failure_code(&self) -> String {
        let terminated = tokio::time::timeout(WAIT, self.gate.when_terminated())
            .await
            .expect("gate should terminate in time");
        match terminated.reason {
            TerminationReason::Failed(ActorFailure::Error(error)) => error.code().to_string(),
            other => panic!("gate should have failed on an error, got {other:?}"),
        }
    }

    async fn highest_sequence_nr(&self) -> SequenceNr {
        self.journal
            .highest_sequence_nr(&self.persistence_id)
            .await
            .expect("journal should answer")
    }

    /// Checks that the gate stored nothing: no event, and no snapshot.
    async fn assert_nothing_persisted(&self) {
        assert_eq!(self.highest_sequence_nr().await, SequenceNr::INITIAL);
        let snapshot = self
            .snapshots
            .load(&self.persistence_id, SnapshotSelection::latest())
            .await
            .expect("snapshot store should answer");
        assert!(snapshot.is_none(), "{snapshot:?}");
    }

    /// Whether the gate was already reported terminated when it dropped a
    /// command it held in its stash.
    async fn terminated_before_its_stash_was_dropped(&self, stop: GateCommand) -> bool {
        let terminated_first = Arc::new(Mutex::new(None));
        self.tell(GateCommand::Hold(DropProbe {
            gate: self.gate.clone(),
            terminated_first: terminated_first.clone(),
            panics: false,
        }));
        self.tell(stop);
        tokio::time::timeout(WAIT, async {
            loop {
                let seen = *terminated_first.lock().expect("probe mutex");
                if let Some(seen) = seen {
                    return seen;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the held command should be dropped in time")
    }
}

/// The reply that arrives on `receiver`, or `None` when its sender was dropped
/// without one. Panics if neither happens in time.
async fn answer<T>(receiver: oneshot::Receiver<T>) -> Option<T> {
    tokio::time::timeout(WAIT, receiver)
        .await
        .expect("a reply or a dropped reply should arrive in time")
        .ok()
}

#[tokio::test]
async fn unhandled_publishes_one_dead_letter_and_persists_nothing() {
    let mut fixture = Fixture::gate("unhandled");

    let work = fixture.send_work(1);
    assert_eq!(answer(work).await, Some(1));
    fixture.tell(GateCommand::Lock);
    fixture.tell(GateCommand::Ignore);
    assert_eq!(fixture.log().await, ["work-1"]);

    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::Unhandled);
    fixture.assert_no_dead_letter().await;
    assert_eq!(fixture.highest_sequence_nr().await, SequenceNr::new(2));
    fixture.system.shutdown();
}

#[tokio::test]
async fn stashed_command_is_handled_after_release_before_the_mailbox() {
    let fixture = Fixture::gate("issue-sequence");

    assert_eq!(answer(fixture.send_work(1)).await, Some(1));
    fixture.tell(GateCommand::Lock);
    let work_2 = fixture.send_work(2);
    fixture.tell(GateCommand::Unlock);
    fixture.tell(GateCommand::Release);
    let work_3 = fixture.send_work(3);

    assert_eq!(answer(work_2).await, Some(2));
    assert_eq!(answer(work_3).await, Some(3));
    assert_eq!(
        fixture.log().await,
        ["work-1", "stash-2", "work-2", "work-3"]
    );
    fixture.system.shutdown();
}

#[tokio::test]
async fn then_unstash_all_redelivers_against_the_new_state() {
    let fixture = Fixture::gate("then-unstash-all");

    fixture.tell(GateCommand::Lock);
    let work = fixture.send_work(1);
    fixture.tell(GateCommand::UnlockAndRelease);

    assert_eq!(answer(work).await, Some(1));
    assert_eq!(fixture.log().await, ["stash-1", "work-1"]);
    fixture.system.shutdown();
}

#[tokio::test]
async fn stashed_commands_come_back_oldest_first() {
    let fixture = Fixture::gate("oldest-first");

    fixture.tell(GateCommand::Lock);
    let works: Vec<_> = (1..=3).map(|id| fixture.send_work(id)).collect();
    fixture.tell(GateCommand::UnlockAndRelease);

    for (id, work) in (1..=3).zip(works) {
        assert_eq!(answer(work).await, Some(id));
    }
    assert_eq!(
        fixture.log().await,
        ["stash-1", "stash-2", "stash-3", "work-1", "work-2", "work-3"]
    );
    fixture.system.shutdown();
}

#[tokio::test]
async fn a_restash_waits_for_the_next_unstash() {
    let fixture = Fixture::gate("restash-waits");

    fixture.tell(GateCommand::Lock);
    fixture.tell(GateCommand::Relock { armed: false });
    let work = fixture.send_work(1);
    fixture.tell(GateCommand::UnlockAndRelease);
    // The pass re-locks the gate, so Work 1 goes back into the stash and this
    // pass does not reach it again.
    assert_eq!(
        fixture.log().await,
        ["relock", "stash-1", "relock", "stash-1"]
    );

    fixture.tell(GateCommand::UnlockAndRelease);
    assert_eq!(answer(work).await, Some(1));
    assert_eq!(
        fixture.log().await,
        ["relock", "stash-1", "relock", "stash-1", "work-1"]
    );
    fixture.system.shutdown();
}

#[tokio::test]
async fn a_later_unstash_in_the_pass_reaches_an_earlier_restash() {
    let fixture = Fixture::gate("later-unstash");

    fixture.tell(GateCommand::Lock);
    fixture.tell(GateCommand::Relock { armed: false });
    let work_1 = fixture.send_work(1);
    fixture.tell(GateCommand::ReleaseLater { armed: false });
    fixture.tell(GateCommand::UnlockAndRelease);
    let work_9 = fixture.send_work(9);

    assert_eq!(answer(work_1).await, Some(1));
    assert_eq!(answer(work_9).await, Some(9));
    assert_eq!(
        fixture.log().await,
        [
            "relock",
            "stash-1",
            "release-later",
            "relock",
            "stash-1",
            "release-later",
            "work-1",
            "work-9",
        ]
    );
    fixture.system.shutdown();
}

#[tokio::test]
async fn a_full_stash_drops_the_next_command_with_a_dead_letter() {
    let mut fixture = Fixture::spawn("full-stash", 2, ActorOptions::default());

    fixture.tell(GateCommand::Lock);
    let work_1 = fixture.send_work(1);
    let work_2 = fixture.send_work(2);
    let work_3 = fixture
        .gate
        .ask(|reply_to| GateCommand::Work { id: 3, reply_to }, WAIT)
        .await;
    assert!(matches!(work_3, Err(AskError::ReplyDropped)), "{work_3:?}");
    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::StashFull);
    fixture.assert_no_dead_letter().await;

    fixture.tell(GateCommand::UnlockAndRelease);
    assert_eq!(answer(work_1).await, Some(1));
    assert_eq!(answer(work_2).await, Some(2));
    assert_eq!(
        fixture.log().await,
        ["stash-1", "stash-2", "stash-3", "work-1", "work-2"]
    );
    fixture.system.shutdown();
}

#[tokio::test]
async fn a_zero_capacity_stash_drops_every_stash() {
    let mut fixture = Fixture::spawn("zero-capacity", 0, ActorOptions::default());

    fixture.tell(GateCommand::Lock);
    assert_eq!(answer(fixture.send_work(1)).await, None);
    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::StashFull);
    fixture.system.shutdown();
}

#[tokio::test]
async fn a_value_of_another_type_is_refused() {
    let fixture = Fixture::gate("wrong-type");
    let (sender, receiver) = oneshot::channel();

    fixture.tell(GateCommand::StashWrongType {
        reply_to: ReplyTo::new(sender),
    });

    assert_eq!(answer(receiver).await, None, "the refused reply never runs");
    assert_eq!(fixture.failure_code().await, "stash-command-type");
    fixture.assert_nothing_persisted().await;
    fixture.system.shutdown();
}

#[tokio::test]
async fn stash_and_unstash_in_one_effect_is_refused() {
    let fixture = Fixture::gate("stash-conflict");
    let (sender, receiver) = oneshot::channel();

    fixture.tell(GateCommand::StashAndRelease {
        reply_to: ReplyTo::new(sender),
    });

    assert_eq!(answer(receiver).await, None, "the refused reply never runs");
    assert_eq!(fixture.failure_code().await, "stash-conflict");
    fixture.assert_nothing_persisted().await;
    fixture.system.shutdown();
}

#[tokio::test]
async fn resume_keeps_the_rest_of_the_stash() {
    let mut fixture = Fixture::spawn(
        "resume",
        DEFAULT_EVENT_SOURCED_STASH_CAPACITY,
        ActorOptions::default().with_supervision(SupervisionStrategy::Resume),
    );

    fixture.tell(GateCommand::Lock);
    let work_1 = fixture.send_work(1);
    fixture.tell(GateCommand::FailLater { armed: false });
    let work_2 = fixture.send_work(2);
    fixture.tell(GateCommand::UnlockAndRelease);
    assert_eq!(answer(work_1).await, Some(1));
    assert_eq!(
        fixture.log().await,
        ["stash-1", "fail-later", "stash-2", "work-1", "fail-later"],
        "the failure ends the pass before Work 2"
    );

    // Work 2 stays stashed, unanswered and unreported, and a newer command
    // goes ahead of it, until an effect unstashes again.
    assert_eq!(answer(fixture.send_work(3)).await, Some(3));
    fixture.assert_no_dead_letter().await;
    fixture.tell(GateCommand::Release);
    assert_eq!(answer(work_2).await, Some(2));
    assert_eq!(
        fixture.log().await,
        [
            "stash-1",
            "fail-later",
            "stash-2",
            "work-1",
            "fail-later",
            "work-3",
            "work-2",
        ]
    );
    fixture.system.shutdown();
}

/// A panic ends the pass as an error does.
#[tokio::test]
async fn a_redelivered_command_that_panics_ends_the_pass() {
    let mut resumed = Fixture::spawn(
        "resume-after-panic",
        DEFAULT_EVENT_SOURCED_STASH_CAPACITY,
        ActorOptions::default().with_supervision(SupervisionStrategy::Resume),
    );
    let mut stopped = Fixture::gate("stop-after-panic");
    let mut held = Vec::new();
    for fixture in [&resumed, &stopped] {
        fixture.tell(GateCommand::Lock);
        let work_1 = fixture.send_work(1);
        fixture.tell(GateCommand::PanicLater { armed: false });
        held.push(fixture.send_work(2));
        fixture.tell(GateCommand::UnlockAndRelease);
        assert_eq!(answer(work_1).await, Some(1));
    }
    let work_2_stopped = held.pop().expect("the stopped gate's Work 2");
    let work_2_resumed = held.pop().expect("the resumed gate's Work 2");

    // Resumed: Work 2 stays stashed until an effect unstashes again.
    assert_eq!(
        resumed.log().await,
        ["stash-1", "panic-later", "stash-2", "work-1", "panic-later"]
    );
    resumed.assert_no_dead_letter().await;
    resumed.tell(GateCommand::Release);
    assert_eq!(answer(work_2_resumed).await, Some(2));

    // Stopped: Work 2 is discarded.
    assert_eq!(answer(work_2_stopped).await, None);
    let letter = stopped.next_dead_letter().await;
    stopped.assert_letter(&letter, DeadLetterReason::StashDiscarded);
    let terminated = tokio::time::timeout(WAIT, stopped.gate.when_terminated())
        .await
        .expect("gate should terminate in time");
    assert_eq!(
        terminated.reason,
        TerminationReason::Failed(ActorFailure::Panic)
    );
    resumed.system.shutdown();
    stopped.system.shutdown();
}

/// A command that stashes again during a pass takes the place it left, so a
/// full stash never drops it.
#[tokio::test]
async fn a_restash_during_a_pass_never_meets_the_bound() {
    let mut fixture = Fixture::spawn("restash-at-the-bound", 1, ActorOptions::default());

    fixture.tell(GateCommand::Lock);
    let work = fixture.send_work(1);
    fixture.tell(GateCommand::Release);
    assert_eq!(fixture.log().await, ["stash-1", "stash-1"]);
    fixture.assert_no_dead_letter().await;

    fixture.tell(GateCommand::UnlockAndRelease);
    assert_eq!(answer(work).await, Some(1));
    fixture.system.shutdown();
}

#[tokio::test]
async fn the_behaviour_builder_stashes_and_unstashes() {
    let system = ActorSystem::new("behaviour-stash");
    let mut dead_letters = system.subscribe_dead_letters();
    let persistence_id = PersistenceId::of("gate", "behaviour").expect("id should be valid");
    let gate = EventSourcedBehavior::builder(persistence_id, GateState::default())
        .on_command(|state: &GateState, command| match command {
            GateCommand::Work { id, reply_to } if state.locked => {
                EventSourcedEffect::stash(GateCommand::Work { id, reply_to })
            }
            GateCommand::Work { id, reply_to } => {
                EventSourcedEffect::persist(GateEvent::Worked(id)).then_reply(reply_to, id)
            }
            GateCommand::Lock => EventSourcedEffect::persist(GateEvent::Locked),
            GateCommand::UnlockAndRelease => {
                EventSourcedEffect::persist(GateEvent::Unlocked).then_unstash_all()
            }
            _ => EventSourcedEffect::none(),
        })
        .on_event(|state: &GateState, event| match event {
            GateEvent::Locked => GateState { locked: true },
            GateEvent::Unlocked => GateState { locked: false },
            GateEvent::Worked(_) => state.clone(),
        })
        .with_stash_capacity(1)
        .build()
        .expect("behaviour should build")
        .spawn(
            &system,
            "gate",
            InMemoryEventJournal::new(),
            InMemorySnapshotStore::new(),
        )
        .expect("behaviour should spawn");

    gate.tell(GateCommand::Lock).expect("gate should accept");
    let (sender, work_1) = oneshot::channel();
    gate.tell(GateCommand::Work {
        id: 1,
        reply_to: ReplyTo::new(sender),
    })
    .expect("gate should accept");
    let work_2 = gate
        .ask(|reply_to| GateCommand::Work { id: 2, reply_to }, WAIT)
        .await;
    assert!(matches!(work_2, Err(AskError::ReplyDropped)), "{work_2:?}");
    let letter = tokio::time::timeout(WAIT, dead_letters.recv())
        .await
        .expect("a dead letter should arrive")
        .expect("dead-letter channel should be open");
    assert_eq!(letter.reason, DeadLetterReason::StashFull);
    assert_eq!(letter.recipient, gate.path().clone());

    gate.tell(GateCommand::UnlockAndRelease)
        .expect("gate should accept");
    assert_eq!(answer(work_1).await, Some(1));
    system.shutdown();
}

#[tokio::test]
async fn stop_discards_the_stash_with_dead_letters() {
    let mut fixture = Fixture::gate("stop-discards");

    fixture.tell(GateCommand::Lock);
    let work_1 = fixture.send_work(1);
    let work_2 = fixture.send_work(2);
    fixture.tell(GateCommand::StopNow);

    assert_eq!(answer(work_1).await, None);
    assert_eq!(answer(work_2).await, None);
    for _ in 0..2 {
        let letter = fixture.next_dead_letter().await;
        fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);
    }
    fixture.assert_no_dead_letter().await;
    fixture.system.shutdown();
}

#[tokio::test]
async fn an_external_stop_discards_the_stash_with_dead_letters() {
    let mut fixture = Fixture::gate("external-stop");

    fixture.tell(GateCommand::Lock);
    let work_1 = fixture.send_work(1);
    let work_2 = fixture.send_work(2);
    assert_eq!(fixture.log().await, ["stash-1", "stash-2"]);
    fixture.gate.stop().expect("gate should accept a stop");

    assert_eq!(answer(work_1).await, None);
    assert_eq!(answer(work_2).await, None);
    for _ in 0..2 {
        let letter = fixture.next_dead_letter().await;
        fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);
    }
    fixture.system.shutdown();
}

#[tokio::test]
async fn a_system_shutdown_discards_the_stash_with_dead_letters() {
    let mut fixture = Fixture::gate("shutdown-discards");

    fixture.tell(GateCommand::Lock);
    let work = fixture.send_work(1);
    assert_eq!(fixture.log().await, ["stash-1"]);
    fixture.system.shutdown();

    assert_eq!(answer(work).await, None);
    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);
}

/// `stash(..).and_stop()` stashes the command, then the stop discards it.
#[tokio::test]
async fn a_command_stashed_by_the_effect_that_stops_is_discarded() {
    let mut fixture = Fixture::gate("stash-and-stop");
    let (sender, receiver) = oneshot::channel();

    fixture.tell(GateCommand::StashAndStop {
        reply_to: ReplyTo::new(sender),
    });

    assert_eq!(answer(receiver).await, None);
    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);
    let terminated = tokio::time::timeout(WAIT, fixture.gate.when_terminated())
        .await
        .expect("gate should terminate in time");
    assert_eq!(terminated.reason, TerminationReason::Stopped);
    fixture.assert_no_dead_letter().await;
    fixture.system.shutdown();
}

/// Whoever waits for the actor to end finds its stash already discarded, on a
/// stop and on a failure alike.
#[tokio::test]
async fn the_stash_is_discarded_before_the_actor_is_reported_terminated() {
    for (name, stop) in [
        ("discard-before-stop", GateCommand::StopNow),
        ("discard-before-failure", GateCommand::FailNow),
    ] {
        let fixture = Fixture::gate(name);
        assert!(
            !fixture.terminated_before_its_stash_was_dropped(stop).await,
            "{name}: the stash outlived the actor's end"
        );
        fixture.system.shutdown();
    }
}

/// The hook a stop runs cannot keep the stash from being discarded in time.
#[tokio::test]
async fn a_stop_hook_that_panics_does_not_delay_the_discard() {
    let fixture = Fixture::with_a_panicking_stop_hook("panicking-hook");
    assert!(
        !fixture
            .terminated_before_its_stash_was_dropped(GateCommand::StopNow)
            .await,
        "the stash outlived the actor's end"
    );
    fixture.system.shutdown();
}

/// Dropping a command runs its own code, which can panic. The rest of the
/// stash is discarded all the same, in time and with its dead letters, and a
/// restart still restarts the actor.
#[tokio::test]
async fn commands_that_panic_as_they_are_dropped_do_not_stop_the_discard() {
    for (name, end, restarts) in [
        ("panicking-drops-stop", GateCommand::StopNow, false),
        ("panicking-drops-restart", GateCommand::FailNow, true),
    ] {
        let mut fixture = Fixture::restartable(
            name,
            ActorOptions::default().with_supervision(SupervisionStrategy::Restart),
        );
        for _ in 0..2 {
            fixture.tell(GateCommand::Hold(DropProbe {
                gate: fixture.gate.clone(),
                terminated_first: Arc::default(),
                panics: true,
            }));
        }
        assert!(
            !fixture.terminated_before_its_stash_was_dropped(end).await,
            "{name}: the last command outlived the actor's end"
        );
        for _ in 0..3 {
            let letter = fixture.next_dead_letter().await;
            fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);
        }
        if restarts {
            assert_eq!(answer(fixture.send_work(1)).await, Some(1), "{name}");
        }
        fixture.system.shutdown();
    }
}

#[tokio::test]
async fn a_redelivered_command_that_stops_ends_the_pass() {
    let mut fixture = Fixture::gate("redelivered-stop");

    fixture.tell(GateCommand::Lock);
    let work_1 = fixture.send_work(1);
    fixture.tell(GateCommand::StopLater { armed: false });
    let work_2 = fixture.send_work(2);
    fixture.tell(GateCommand::UnlockAndRelease);

    assert_eq!(answer(work_1).await, Some(1));
    assert_eq!(answer(work_2).await, None);
    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);
    let terminated = tokio::time::timeout(WAIT, fixture.gate.when_terminated())
        .await
        .expect("gate should terminate in time");
    assert_eq!(terminated.reason, TerminationReason::Stopped);
    fixture.assert_no_dead_letter().await;
    fixture.system.shutdown();
}

#[tokio::test]
async fn restart_discards_the_stash_and_starts_empty() {
    let mut fixture = Fixture::restartable(
        "restart-discards",
        ActorOptions::default().with_supervision(SupervisionStrategy::Restart),
    );

    fixture.tell(GateCommand::Lock);
    let work_1 = fixture.send_work(1);
    fixture.tell(GateCommand::FailNow);

    assert_eq!(answer(work_1).await, None);
    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);

    // The restarted gate recovers locked and holds nothing to re-deliver.
    fixture.tell(GateCommand::UnlockAndRelease);
    assert_eq!(fixture.log().await, ["stash-1"]);
    assert!(!fixture.gate.is_terminated());
    fixture.assert_no_dead_letter().await;
    fixture.system.shutdown();
}

/// A restart with a delay keeps the failed instance, and so its stash, until
/// the delay is over.
#[tokio::test]
async fn a_restart_with_backoff_discards_the_stash_after_the_delay() {
    const DELAY: Duration = Duration::from_millis(200);
    let mut fixture = Fixture::restartable(
        "backoff-discards",
        ActorOptions::default().with_supervision(SupervisionStrategy::RestartWithBackoff {
            min_backoff: DELAY,
            max_backoff: DELAY,
            max_restarts: 1,
        }),
    );

    fixture.tell(GateCommand::Lock);
    let work = fixture.send_work(1);
    assert_eq!(fixture.log().await, ["stash-1"]);
    let failed_after = Instant::now();
    fixture.tell(GateCommand::FailNow);

    assert_eq!(answer(work).await, None);
    assert!(failed_after.elapsed() >= DELAY, "the asker waits it out");
    let letter = fixture.next_dead_letter().await;
    fixture.assert_letter(&letter, DeadLetterReason::StashDiscarded);
    fixture.system.shutdown();
}

/// A refused effect answers the same refusal however often it is asked, and
/// a wrong type is named beside the right one.
#[test]
fn a_refused_stash_is_refused_again() {
    let mut wrong_type: EventSourcedEffect<GateEvent> =
        EventSourcedEffect::stash(String::from("not a command"));
    let mut conflict: EventSourcedEffect<GateEvent> =
        EventSourcedEffect::stash(GateCommand::Lock).then_unstash_all();
    for _ in 0..2 {
        assert_eq!(
            wrong_type.take_stashed_command::<GateCommand>().err(),
            Some(DurableError::StashCommandType {
                expected: std::any::type_name::<GateCommand>(),
                actual: std::any::type_name::<String>(),
            })
        );
        assert_eq!(
            conflict.take_stashed_command::<GateCommand>().err(),
            Some(DurableError::StashConflict)
        );
    }
}

#[tokio::test]
async fn the_behaviour_builder_discards_its_stash_on_restart() {
    let system = ActorSystem::new("behaviour-restart");
    let mut dead_letters = system.subscribe_dead_letters();
    let persistence_id =
        PersistenceId::of("gate", "behaviour-restart").expect("id should be valid");
    let behavior = EventSourcedBehavior::builder(persistence_id, GateState::default())
        .try_on_command(|state: &GateState, command| match command {
            GateCommand::Work { id, reply_to } if state.locked => {
                Ok(EventSourcedEffect::stash(GateCommand::Work {
                    id,
                    reply_to,
                }))
            }
            GateCommand::Lock => Ok(EventSourcedEffect::persist(GateEvent::Locked)),
            GateCommand::FailNow => Err(DurableError::store("gate", "fail-now")),
            _ => Ok(EventSourcedEffect::none()),
        })
        .on_event(|state: &GateState, event| match event {
            GateEvent::Locked => GateState { locked: true },
            GateEvent::Unlocked => GateState { locked: false },
            GateEvent::Worked(_) => state.clone(),
        })
        .build()
        .expect("behaviour should build");
    let gate = spawn_event_sourced_actor_factory_with_options(
        &system,
        "gate",
        move || behavior.clone(),
        InMemoryEventJournal::new(),
        InMemorySnapshotStore::new(),
        ActorOptions::default().with_supervision(SupervisionStrategy::Restart),
        RecoveryOptions::default(),
    )
    .expect("behaviour should spawn");

    gate.tell(GateCommand::Lock).expect("gate should accept");
    let (sender, work_1) = oneshot::channel();
    gate.tell(GateCommand::Work {
        id: 1,
        reply_to: ReplyTo::new(sender),
    })
    .expect("gate should accept");
    gate.tell(GateCommand::FailNow).expect("gate should accept");

    assert_eq!(answer(work_1).await, None);
    let letter = tokio::time::timeout(WAIT, dead_letters.recv())
        .await
        .expect("a dead letter should arrive")
        .expect("dead-letter channel should be open");
    assert_eq!(letter.reason, DeadLetterReason::StashDiscarded);
    assert_eq!(letter.recipient, gate.path().clone());
    system.shutdown();
}
