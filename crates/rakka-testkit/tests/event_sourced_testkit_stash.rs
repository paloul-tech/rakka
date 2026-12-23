//! The event-sourced behaviour testkit keeps what a command stashes, and
//! refuses what the runtime refuses (issue #287).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rakka_persistence::{EventSourcedBehavior, EventSourcedEffect, PersistenceId, StashDirective};
use rakka_testkit::EventSourcedBehaviorTestKit;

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

#[derive(Debug, PartialEq, Eq)]
enum GateCommand {
    Work(u32),
    Lock,
    Unlock,
    /// Stashes a value that is not a `GateCommand`, with a snapshot and a
    /// side effect.
    StashWrongType,
    /// Stashes and unstashes in one effect, with a snapshot and a side effect.
    StashAndRelease,
}

/// A gate kit, and the flag its refused effects' side effect would set.
fn gate_kit() -> (
    EventSourcedBehaviorTestKit<GateCommand, GateEvent, GateState>,
    Arc<AtomicBool>,
) {
    let ran = Arc::new(AtomicBool::new(false));
    let side_effect_ran = ran.clone();
    let behavior = EventSourcedBehavior::builder(
        PersistenceId::of("gate", "testkit").expect("id should be valid"),
        GateState::default(),
    )
    .on_command(move |state: &GateState, command| match command {
        GateCommand::Work(id) if state.locked => EventSourcedEffect::stash(GateCommand::Work(id)),
        GateCommand::Work(id) => EventSourcedEffect::persist(GateEvent::Worked(id)),
        GateCommand::Lock => EventSourcedEffect::persist(GateEvent::Locked),
        GateCommand::Unlock => EventSourcedEffect::persist(GateEvent::Unlocked),
        GateCommand::StashWrongType => {
            let ran = side_effect_ran.clone();
            EventSourcedEffect::stash(String::from("not a command"))
                .then_snapshot()
                .then_run(move || ran.store(true, Ordering::SeqCst))
        }
        GateCommand::StashAndRelease => {
            let ran = side_effect_ran.clone();
            EventSourcedEffect::stash(GateCommand::Lock)
                .then_unstash_all()
                .then_snapshot()
                .then_run(move || ran.store(true, Ordering::SeqCst))
        }
    })
    .on_event(|state: &GateState, event| match event {
        GateEvent::Locked => GateState { locked: true },
        GateEvent::Unlocked => GateState { locked: false },
        GateEvent::Worked(_) => state.clone(),
    })
    .build()
    .expect("behaviour should build");
    (EventSourcedBehaviorTestKit::new(behavior), ran)
}

#[test]
fn the_kit_keeps_a_stashed_command() {
    let (mut kit, _ran) = gate_kit();

    kit.run_command(GateCommand::Lock).expect("lock should run");
    let outcome = kit
        .run_command(GateCommand::Work(1))
        .expect("work should run");
    assert_eq!(outcome.stash, StashDirective::Stash);
    assert!(outcome.events.is_empty());
    assert_eq!(kit.stashed_commands(), [GateCommand::Work(1)]);

    let stashed = kit.take_stashed();
    assert_eq!(stashed, [GateCommand::Work(1)]);
    assert!(kit.stashed_commands().is_empty());

    kit.run_command(GateCommand::Unlock)
        .expect("unlock should run");
    for command in stashed {
        let outcome = kit.run_command(command).expect("work should run");
        assert_eq!(
            outcome
                .events
                .iter()
                .map(|tagged| tagged.event.clone())
                .collect::<Vec<_>>(),
            [GateEvent::Worked(1)]
        );
    }
    assert!(kit.stashed_commands().is_empty());
}

#[test]
fn the_kit_refuses_a_value_of_another_type() {
    let (mut kit, ran) = gate_kit();

    let error = kit
        .run_command(GateCommand::StashWrongType)
        .expect_err("a value of another type should be refused");

    assert_eq!(error.code(), "stash-command-type");
    assert!(
        kit.snapshots().is_empty(),
        "the refused snapshot is not taken"
    );
    assert!(
        !ran.load(Ordering::SeqCst),
        "the refused side effect never runs"
    );
    assert!(kit.stashed_commands().is_empty());
}

#[test]
fn the_kit_refuses_stash_and_unstash_together() {
    let (mut kit, ran) = gate_kit();

    let error = kit
        .run_command(GateCommand::StashAndRelease)
        .expect_err("stash and unstash together should be refused");

    assert_eq!(error.code(), "stash-conflict");
    assert!(
        kit.snapshots().is_empty(),
        "the refused snapshot is not taken"
    );
    assert!(
        !ran.load(Ordering::SeqCst),
        "the refused side effect never runs"
    );
    assert!(kit.stashed_commands().is_empty());
}
