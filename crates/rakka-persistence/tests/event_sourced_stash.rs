//! An event-sourced actor's stash and `unhandled()` (issue #287).
//!
//! The fixture is a gate: `Work` is handled while the gate is open. Every
//! command is sent with `tell` and a one-shot reply channel made here, so the
//! order the mailbox sees is the order the test writes, and a reply that never
//! comes is seen as a dropped channel under a timeout, never as a hang.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rakka_core::{ActorOptions, ActorRef, ActorSystem, DeadLetter, DeadLetterReason, ReplyTo};
use rakka_persistence::{
    event_sourced_actor_future, spawn_event_sourced_actor_with_options, DurableResult,
    EventJournal, EventSourcedActor, EventSourcedActorContext, EventSourcedActorFuture,
    EventSourcedEffect, InMemoryEventJournal, InMemorySnapshotStore, PersistenceId,
    RecoveryOptions, SequenceNr,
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
    Worked(u32),
}

#[derive(Debug)]
enum GateCommand {
    Work { id: u32, reply_to: ReplyTo<u32> },
    Lock,
    Ignore,
    Log { reply_to: ReplyTo<Vec<String>> },
}

struct Gate {
    persistence_id: PersistenceId,
    log: Log,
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
            GateCommand::Work { id, .. } if state.locked => {
                self.record(format!("refuse-{id}"));
                EventSourcedEffect::unhandled()
            }
            GateCommand::Work { id, reply_to } => {
                self.record(format!("work-{id}"));
                EventSourcedEffect::persist(GateEvent::Worked(id)).then_reply(reply_to, id)
            }
            GateCommand::Lock => EventSourcedEffect::persist(GateEvent::Locked),
            GateCommand::Ignore => EventSourcedEffect::unhandled(),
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

    fn apply_event(&mut self, state: &Self::State, event: &Self::Event) -> Self::State {
        match event {
            GateEvent::Locked => GateState { locked: true },
            GateEvent::Worked(_) => state.clone(),
        }
    }
}

struct Fixture {
    system: ActorSystem,
    gate: ActorRef<GateCommand>,
    journal: InMemoryEventJournal<GateEvent>,
    persistence_id: PersistenceId,
    dead_letters: broadcast::Receiver<DeadLetter>,
}

impl Fixture {
    fn spawn(name: &str, options: ActorOptions) -> Self {
        let system = ActorSystem::new(name);
        let dead_letters = system.subscribe_dead_letters();
        let journal = InMemoryEventJournal::new();
        let persistence_id = PersistenceId::of("gate", name).expect("id should be valid");
        let gate = spawn_event_sourced_actor_with_options(
            &system,
            "gate",
            Gate {
                persistence_id: persistence_id.clone(),
                log: Log::default(),
            },
            journal.clone(),
            InMemorySnapshotStore::new(),
            options,
            RecoveryOptions::default(),
        )
        .expect("gate should spawn");
        Self {
            system,
            gate,
            journal,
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

    async fn highest_sequence_nr(&self) -> SequenceNr {
        self.journal
            .highest_sequence_nr(&self.persistence_id)
            .await
            .expect("journal should answer")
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
    let mut fixture = Fixture::spawn("unhandled", ActorOptions::default());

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
