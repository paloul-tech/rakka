# Event-sourced stash and visible unhandled: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** an event-sourced actor's `stash(command)` keeps the command and `unstash_all()` re-delivers it; the stash is bounded and reported on stop and restart; `unhandled()` on both effects publishes a dead letter (issue #287).

**Architecture:** the effect carries the stashed command type-erased; the event-sourced runtime keeps a FIFO per instance, re-delivers inside the same `handle` call, and reports what it never re-delivered from `Drop`. Dead letters go through a new public `ActorSystem::publish_dead_letter`.

**Tech Stack:** Rust 1.88, tokio, rakka-core, rakka-persistence, rakka-testkit.

**Spec:** `docs/superpowers/specs/2026-12-23-event-sourced-stash-design.md`

## Global Constraints

- `EventSourcedEffect::stash()` loses its zero-argument form: `stash<C: Message>(command: C) -> Self`. Deliberately source-breaking.
- New error codes, exactly: `stash-command-type`, `stash-conflict` (subsystem `persistence`).
- New dead-letter reasons, exactly: `DeadLetterReason::Unhandled` (`unhandled`), `StashFull` (`stash-full`), `StashDiscarded` (`stash-discarded`).
- `DEFAULT_EVENT_SOURCED_STASH_CAPACITY` = `rakka_core::DEFAULT_MAILBOX_CAPACITY` (1024).
- A dead letter's `recipient` is the actor's path; `message_type` is `std::any::type_name::<Command>()`.
- `into_test_parts` and `EventSourcedEffectParts` keep their six-part shape. `EventSourcedBehaviorTestOutcome` and `DurableStateBehaviorTestOutcome` are unchanged.
- Workspace lints: `clippy -D warnings`, every public item documented, `unsafe_code` forbidden.
- No stored field, schema or wire change.

## Review Focus

1. **A stashed command that carries a `ReplyTo` and is never re-delivered** (bound, stop, restart, a pass that stops): the asker must get `AskError::ReplyDropped` promptly, never a hang. Pinned in Tasks 3 and 4 by awaiting each such ask under a timeout and matching `ReplyDropped`.
2. **A pass that mixes re-stashes and a later unstash**: it must reach the earlier re-stash and must end. Pinned in Task 3 (`a_later_unstash_in_the_pass_reaches_an_earlier_restash`), every ask under a timeout.
3. **Messages arriving while a pass runs** wait behind every re-delivered command. Pinned in Task 3's first test: Work 3 is sent before the pass starts and is logged after Work 2.
4. **A refused effect writes nothing and runs no side effect**: journal sequence unchanged, the reply in the refused effect's `then_reply` never sent. Pinned in Task 3's two refusal tests.
5. **A restart through the behaviour builder**: `EventSourcedBehavior::spawn` uses the single-use factory, which panics on restart; the restart test must use `spawn_event_sourced_actor_factory`. Pinned in Task 4.

---

### Task 1: Dead letters an actor can publish (rakka-core)

**Files:**
- Modify: `crates/rakka-core/src/dead_letter.rs`
- Modify: `crates/rakka-core/src/system.rs:420-424` (next to `subscribe_dead_letters`)
- Create: `crates/rakka-core/tests/dead_letter_reasons.rs`

**Interfaces:**
- Produces: `DeadLetterReason::{Unhandled, StashFull, StashDiscarded}`; `ActorSystem::publish_dead_letter(&self, dead_letter: DeadLetter)`.

- [ ] **Step 1: Write the failing tests** in `crates/rakka-core/tests/dead_letter_reasons.rs`
  - `a_published_dead_letter_reaches_subscribers`: build an `ActorSystem`, `subscribe_dead_letters()`, `publish_dead_letter(DeadLetter { recipient, message_type: "m".into(), reason: DeadLetterReason::Unhandled })` with a recipient path taken from any spawned actor's `path()`; the receiver gets an equal `DeadLetter`.
  - `publishing_with_no_subscriber_does_not_fail`: publish with no receiver alive; nothing panics.
  - `the_new_reasons_serialize_kebab_case`: `serde_json::to_string(&DeadLetterReason::Unhandled) == "\"unhandled\""`, `StashFull` → `"\"stash-full\""`, `StashDiscarded` → `"\"stash-discarded\""`, and each round-trips through `from_str`.

- [ ] **Step 2: Run and watch them fail**
Run: `cargo test -p rakka-core --test dead_letter_reasons`
Expected: compile errors: no variant `Unhandled`, no method `publish_dead_letter`.

- [ ] **Step 3: Implement**
  - Three variants, each with a doc line: a recipient handled a message as unhandled; a stash was full; a stashed message was discarded when its actor stopped or restarted.
  - `DeadLetter`'s doc: metadata for a local message its recipient did not deliver or did not handle.
  - `ActorSystem::publish_dead_letter`: sends on `self.inner.dead_letters`, ignoring a send error (no subscriber), as the core's private publisher does.

- [ ] **Step 4: Run**
Run: `cargo test -p rakka-core --test dead_letter_reasons --test local_actor_runtime`
Expected: all pass.

- [ ] **Step 5: Commit**
`git commit -m "Core: three dead-letter reasons and ActorSystem::publish_dead_letter (issue #287)"`

### Task 2: `unhandled()` publishes a dead letter, on both effects

**Files:**
- Modify: `crates/rakka-persistence/src/event_sourced.rs` (`apply_effect`, `handle`)
- Modify: `crates/rakka-persistence/src/actor.rs:324-357`, `:457-479`
- Create: `crates/rakka-persistence/tests/event_sourced_stash.rs` (the fixture below; Tasks 3 and 4 add to it)
- Modify: `crates/rakka-persistence/tests/durable_state.rs`

**Interfaces:**
- Consumes: Task 1's `publish_dead_letter`, `DeadLetterReason::Unhandled`.
- Produces: the event-sourced runtime's dead-letter helper, used by Tasks 3 and 4: it publishes with `ctx.system()` and `ctx.path()`.

**The fixture** (shared by Tasks 2-4, in `event_sourced_stash.rs`): an `EventSourcedActor` named `Gate` over `InMemoryEventJournal`/`InMemorySnapshotStore`, holding an `Arc<Mutex<Vec<String>>>` log the test also holds. State `GateState { locked: bool }`; events `Locked`, `Unlocked`, `Worked(u32)`. Commands (`GateCommand`, `Debug`):
- `Work { id, reply_to: ReplyTo<u32> }`: locked → `stash(self)` and log `"stash-<id>"`; unlocked → persist `Worked(id)`, log `"work-<id>"`, reply `id` after persist.
- `Lock` / `Unlock`: persist `Locked` / `Unlocked`; never stashed.
- `Release`: `unstash_all()`. `UnlockAndRelease`: `persist(Unlocked).then_unstash_all()`. Never stashed.
- `Relock { armed: bool }`, `ReleaseLater { armed: bool }`, `StopLater { armed: bool }`, `FailLater { armed: bool }`: unarmed → `stash(<same variant, armed: true>)` whatever the state; armed → lock again (persist `Locked`) / `persist(Unlocked).then_unstash_all()` / `stop()` / return `Err(DurableError::store("gate", "fail"))`. Each logs its name.
- `Ignore`: `unhandled()`. `StopNow`: `stop()`. `FailNow`: `Err(..)`. Never stashed.
- `StashWrongType { reply_to: ReplyTo<u32> }`: `EventSourcedEffect::stash(String::from("x")).then_reply(reply_to, 0)`.
- `StashAndRelease { reply_to: ReplyTo<u32> }`: `stash(GateCommand::Lock).then_unstash_all().then_reply(reply_to, 0)`.
- `Log { reply_to: ReplyTo<Vec<String>> }`: replies a copy of the log; never stashed.
- `stash_capacity()` returns a field set at construction (default 1024).

Helpers: `spawn_gate(system, capacity, options) -> (ActorRef<GateCommand>, Log, InMemoryEventJournal<GateEvent>)` via `spawn_event_sourced_actor_with_options`; `spawn_gate_factory(...)` via `spawn_event_sourced_actor_factory_with_options` sharing journal, snapshots and log; `ask_within(actor, f) -> Result<T, AskError>` with a 2-second timeout; `next_dead_letter(rx) -> DeadLetter` under a 2-second timeout; `log_of(actor) -> Vec<String>` through `Log`.

- [ ] **Step 1: Write the failing tests**
  - `event_sourced_stash.rs::unhandled_publishes_one_dead_letter_and_persists_nothing`: `Ignore`, then `Log`. One dead letter: reason `Unhandled`, recipient `gate.path()`, `message_type == std::any::type_name::<GateCommand>()`; `journal.highest_sequence_nr(&id)` unchanged; no second dead letter within 100 ms.
  - `durable_state.rs::durable_unhandled_publishes_one_dead_letter`: add an `Ignore` command to the file's counter that returns `DurableEffect::unhandled()`; one `Unhandled` dead letter with the counter's path and command type; state and revision unchanged (`get` round-trip).
  - `durable_state.rs::durable_state_behavior_unhandled_publishes_one_dead_letter`: the same through `DurableStateBehavior::builder(..).on_command(..)` and `spawn`.

- [ ] **Step 2: Run and watch them fail**
Run: `cargo test -p rakka-persistence --test event_sourced_stash --test durable_state`
Expected: the three tests time out waiting for a dead letter. Task 2 writes the fixture with only the commands it needs (`Lock`, `Unlock`, `Work` without the stash arm, `Ignore`, `Log`); Task 3 adds the rest, since `stash(command)` does not exist yet.

- [ ] **Step 3: Implement**
  - Event-sourced: after side effects run, an effect with `is_unhandled()` publishes `Unhandled`. `apply_effect` takes the `ActorContext` it needs (or returns the flag to `handle`); builder's choice.
  - Durable: `handle` notes `matches!(effect.state_change(), DurableStateChange::Unhandled)` before applying, and publishes after `apply_effect` returns `Ok`, whether it continues or stops.

- [ ] **Step 4: Run**
Run: `cargo test -p rakka-persistence`
Expected: all pass.

- [ ] **Step 5: Commit**
`git commit -m "unhandled() publishes a dead letter, on both effects (issue #287)"`

### Task 3: The stash, the pass, the bound and the refusals

**Files:**
- Modify: `crates/rakka-persistence/src/event_sourced.rs` (effect, trait, runtime)
- Modify: `crates/rakka-persistence/src/error.rs`
- Modify: `crates/rakka-persistence/src/behavior.rs` (behaviour field, builder field, both `with_stash_capacity`, the trait impl, `new`/`try_new`/`build`)
- Modify: `crates/rakka-persistence/src/lib.rs` (export the constant)
- Test: `crates/rakka-persistence/tests/event_sourced_stash.rs`

**Interfaces:**
- Consumes: Task 2's dead-letter helper.
- Produces:
  - `EventSourcedEffect::stash<C: Message>(command: C) -> Self`; `then_unstash_all(self) -> Self`; `take_stashed_command<C: Message>(&mut self) -> DurableResult<Option<C>>`.
  - `DurableError::StashCommandType { expected: &'static str }` (`stash-command-type`), `DurableError::StashConflict` (`stash-conflict`).
  - `pub const DEFAULT_EVENT_SOURCED_STASH_CAPACITY: usize`; `EventSourcedActor::stash_capacity(&self) -> usize` (default the constant); `EventSourcedBehavior::with_stash_capacity(self, usize) -> Self`; `EventSourcedBehaviorBuilder::with_stash_capacity(self, usize) -> Self`.

- [ ] **Step 1: Write the failing tests** in `event_sourced_stash.rs` (each ask under the 2-second timeout)
  - `stashed_command_is_handled_after_release_before_the_mailbox` (the issue's sequence): `Work 1` (ask, awaited), then without awaiting: `Work 2` is preceded by `Lock`; tell `Lock`, spawn the `Work 2` ask, tell `Unlock`, tell `Release`, spawn the `Work 3` ask; await both. Log `== ["work-1","stash-2","work-2","work-3"]`; the asks answer `Ok(2)` and `Ok(3)`.
  - `then_unstash_all_redelivers_against_the_new_state`: `Lock`, `Work 1`, `UnlockAndRelease`. Log ends `["stash-1","work-1"]`; ask `Ok(1)`.
  - `stashed_commands_come_back_oldest_first`: `Lock`, Works 1-3, `UnlockAndRelease`. Log `== ["stash-1","stash-2","stash-3","work-1","work-2","work-3"]`.
  - `a_restash_waits_for_the_next_unstash`: `Lock`, `Relock{armed:false}`, `Work 1`, `UnlockAndRelease`. Log after a `Log` round-trip: `["relock","stash-1","relock","stash-1"]` and no `"work-1"`. Then `UnlockAndRelease`: `"work-1"` appears; ask `Ok(1)`.
  - `a_later_unstash_in_the_pass_reaches_an_earlier_restash`: `Lock`, `Relock{armed:false}`, `Work 1`, `ReleaseLater{armed:false}`, `UnlockAndRelease`, `Work 9`. Log ends `[..,"relock","stash-1","release-later","work-1","work-9"]`; both asks answer.
  - `a_full_stash_drops_the_next_command_with_a_dead_letter`: capacity 2. `Lock`, Works 1-3. Work 3's ask is `Err(AskError::ReplyDropped)`; one `StashFull` dead letter (path, type). `UnlockAndRelease`: Works 1 and 2 answer; `"work-3"` never logged.
  - `a_zero_capacity_stash_drops_every_stash`: capacity 0. `Lock`, `Work 1`: `ReplyDropped`, one `StashFull`.
  - `a_value_of_another_type_is_refused`: `StashWrongType`. Its ask is `ReplyDropped`; `gate.when_terminated()` (2 s) gives `TerminationReason::Failed(ActorFailure::Error(e))` with `e.code() == "stash-command-type"`; journal sequence unchanged.
  - `stash_and_unstash_in_one_effect_is_refused`: the same with `StashAndRelease`, code `stash-conflict`.
  - `resume_keeps_the_rest_of_the_stash`: options `with_supervision(SupervisionStrategy::Resume)`. `Lock`, `Work 1`, `FailLater{armed:false}`, `Work 2`, `UnlockAndRelease`. Work 1 answers; after a `Log` round-trip no `"work-2"`; `Release`: Work 2 answers.
  - `the_behaviour_builder_stashes_and_unstashes`: an `EventSourcedBehavior` gate (locked flag; `Work` stashes while locked) built `.with_stash_capacity(1)`: `Lock`, `Work 1`, `Work 2` (`ReplyDropped`, one `StashFull`), `UnlockAndRelease`: Work 1 answers.

- [ ] **Step 2: Run and watch them fail**
Run: `cargo test -p rakka-persistence --test event_sourced_stash`
Expected: compile errors for `stash(command)`, `then_unstash_all`, `stash_capacity`, `with_stash_capacity`; then, once those exist as stubs, the stash tests time out or log no re-delivery.

- [ ] **Step 3: Implement the effect and the errors**
  - `EventSourcedEffect` gains `stashed: Option<Box<dyn Any + Send>>`, `None` in every other constructor. `stash` sets `StashDirective::Stash` and boxes the command. `then_unstash_all` sets `StashDirective::UnstashAll` and keeps any held command, so a conflict stays detectable.
  - `take_stashed_command::<C>()`: held command and directive `UnstashAll` → `Err(StashConflict)`; held value not `C` → `Err(StashCommandType { expected: type_name::<C>() })`; held `C` → `Ok(Some)`; nothing held → `Ok(None)`.
  - `Debug` adds `stashed_command: bool`. `into_test_parts`' doc: a held command is dropped; take it first.
  - Both errors' `Display` and `code()`; each variant documented.

- [ ] **Step 4: Implement the runtime**
  - Fields: `stash: VecDeque<A::Command>`, `stash_capacity` (read once in `new` from `actor.stash_capacity()`).
  - Order within an effect (spec "Order within an effect"): `take_stashed_command::<A::Command>()` first (a refusal returns before anything persists or any side effect runs); then events, snapshot and retention, state, side effects; then `Unhandled`; then the stash push or `StashFull` drop; then stop (`ActorAction::Stop`, no pass); then, if `UnstashAll`, the pass.
  - The pass, inside the same `handle` call:

    ```text
    owed = stash.len()
    while owed > 0 and let Some(command) = stash.pop_front():
        owed -= 1
        effect = handle_command(fresh EventSourcedActorContext, current state, command)?
        (action, unstash) = apply(effect)            // applies, never starts a nested pass
        if action is Stop: return Stop
        if unstash: owed = stash.len()               // extend to everything now stashed
    return Continue
    ```

    A `?` out of the pass leaves the commands it did not reach in the stash, in order.

- [ ] **Step 5: Implement the capacity setting**: the trait method with its default; the behaviour field (also in `Clone`, `new`, `try_new` and `build`, default the constant) and both `with_stash_capacity`; export the constant from the crate root.

- [ ] **Step 6: Run**
Run: `cargo test -p rakka-persistence`
Expected: all pass.

- [ ] **Step 7: Commit**
`git commit -m "An event-sourced actor's stash keeps and re-delivers commands (issue #287)"`

### Task 4: A stash is reported when its actor stops or restarts

**Files:**
- Modify: `crates/rakka-persistence/src/event_sourced.rs` (runtime fields, `started`, `restarted`, a `Drop`)
- Test: `crates/rakka-persistence/tests/event_sourced_stash.rs`

**Interfaces:**
- Consumes: Task 3's stash; Task 1's `StashDiscarded`.
- Produces: nothing public.

- [ ] **Step 1: Write the failing tests**
  - `stop_discards_the_stash_with_dead_letters`: `Lock`, Works 1-2, `StopNow`. Two `StashDiscarded` dead letters (path, type); both asks `ReplyDropped`.
  - `an_external_stop_discards_the_stash_with_dead_letters`: the same with `gate.stop()`.
  - `a_redelivered_command_that_stops_ends_the_pass`: `Lock`, `Work 1`, `StopLater{armed:false}`, `Work 2`, `UnlockAndRelease`. Work 1 answers; Work 2 `ReplyDropped`; one `StashDiscarded`; the actor terminates `Stopped`.
  - `restart_discards_the_stash_and_starts_empty`: `spawn_gate_factory` with `SupervisionStrategy::Restart`. `Lock`, `Work 1`, `FailNow`. One `StashDiscarded`; Work 1 `ReplyDropped`. Then `UnlockAndRelease` and a `Log` round-trip: no `"work-1"`; the actor is not terminated.
  - `the_behaviour_builder_discards_its_stash_on_restart`: an `EventSourcedBehavior` gate spawned with `spawn_event_sourced_actor_factory_with_options(.., move || behavior.clone(), ..)` and `Restart` supervision: one stashed command, a failing command, one `StashDiscarded`.

- [ ] **Step 2: Run and watch them fail**
Run: `cargo test -p rakka-persistence --test event_sourced_stash`
Expected: the five tests time out waiting for `StashDiscarded`; the asks already answer `ReplyDropped`, since dropping the runtime drops the commands.

- [ ] **Step 3: Implement**: the runtime keeps `Option<(ActorSystem, ActorPath)>`, taken from the context at the start of `started` and of `restarted`. Its `Drop` publishes one `StashDiscarded` per command still stashed, oldest first, then drops them. A runtime that never started holds an empty stash.

- [ ] **Step 4: Run**
Run: `cargo test -p rakka-persistence`
Expected: all pass.

- [ ] **Step 5: Commit**
`git commit -m "A stash is reported when its actor stops or restarts (issue #287)"`

### Task 5: The behaviour testkit keeps what a command stashes

**Files:**
- Modify: `crates/rakka-testkit/src/lib.rs:765-855`
- Create: `crates/rakka-testkit/tests/event_sourced_testkit_stash.rs`

**Interfaces:**
- Consumes: Task 3's `take_stashed_command`.
- Produces: `EventSourcedBehaviorTestKit::stashed_commands(&self) -> &[C]`, `EventSourcedBehaviorTestKit::take_stashed(&mut self) -> Vec<C>`.

- [ ] **Step 1: Write the failing tests**
  - `the_kit_keeps_a_stashed_command`: a behaviour that stashes while locked. `run_command(Lock)`, `run_command(Work 1)`: outcome `stash == StashDirective::Stash`, no events; `stashed_commands().len() == 1`; `take_stashed()` gives Work 1 back and leaves the kit empty; re-running it after `run_command(Unlock)` persists `Worked(1)`.
  - `the_kit_refuses_a_value_of_another_type`: `run_command` returns `Err(e)` with `e.code() == "stash-command-type"`; no event applied.
  - `the_kit_refuses_stash_and_unstash_together`: `Err` with `stash-conflict`; no event applied.

- [ ] **Step 2: Run and watch them fail**
Run: `cargo test -p rakka-testkit --test event_sourced_testkit_stash`
Expected: compile errors: no method `stashed_commands` / `take_stashed`.

- [ ] **Step 3: Implement**: a `stashed: Vec<C>` field; `run_command` calls `take_stashed_command::<C>()` before applying anything and returns its error; the docs say the kit does not replay on `unstash_all`.

- [ ] **Step 4: Run**
Run: `cargo test -p rakka-testkit --test event_sourced_testkit_stash --test integration_helpers`
Expected: all pass.

- [ ] **Step 5: Commit**
`git commit -m "Testkit keeps what an event-sourced command stashes (issue #287)"`

### Task 6: Docs and validation

**Files:**
- Modify: `CHANGELOG.md` (Unreleased: `### Added` and `### Fixed`)
- Modify: `docs/rakka-akka-parity-migration-notes.md` (after the persistence query paragraph)

- [ ] **Step 1: CHANGELOG**
  - `### Fixed`, **`rakka-persistence`** (issue #287): the stash keeps and re-delivers commands; the bound and its `StashFull`; discard on stop and restart with `StashDiscarded`; `unhandled()` on both effects publishes `Unhandled`. **Source-breaking:** `stash(command)`; `DeadLetterReason` and `DurableError` gain variants and neither is `#[non_exhaustive]`. Design path.
  - `### Added`: `ActorSystem::publish_dead_letter`; `then_unstash_all`; `take_stashed_command`; `stash_capacity` / `with_stash_capacity` / `DEFAULT_EVENT_SOURCED_STASH_CAPACITY`; the testkit's `stashed_commands` / `take_stashed`.
- [ ] **Step 2: Migration notes**: how `Effect.stash`, `unstashAll`, `thenUnstashAll` and `unhandled` map; `stash(command)` hands the command back; the bound and its drop; discard on stop and restart; dead letters as rakka's stand-in for Akka's event stream; one rule for `unhandled()` on both effects.
- [ ] **Step 3: Commit** `git commit -m "Docs: event-sourced stash and unhandled (issue #287)"`
- [ ] **Step 4: Validate**: `scripts/validate.sh > "$W/validate.log" 2>&1; echo $? > "$W/validate.exit"` in the background, on stable 1.100.1 (`T=$(rustup run 1.100.1 rustc --print sysroot); env PATH="$T/bin:$PATH"`).
Expected: exit 0; the only warnings are the existing manifest ones.
