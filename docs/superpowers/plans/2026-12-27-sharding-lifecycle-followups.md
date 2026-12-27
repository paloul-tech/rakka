# Sharding Lifecycle Follow-ups Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix #288's three sharding defects: replayed entities get idle timers, accepted remote asks fail promptly when no reply can be sent, and handed-back messages are not dead-lettered. Also add the missing in-`handle` passivation test.

**Architecture:**
- `LocalEntityRoute::activate_slot` arms the idle timer for every incarnation.
- `RemoteEntityAskInbound`'s reply task sends a failure reply with one of two new codes.
- `rakka-core` gains `ActorRef::offer`, which is `tell` without the dead letter, and the route uses it where it keeps the refused message.

**Tech Stack:** Rust 1.88; `rakka-core`, `rakka-sharding`; tokio tests.

**Spec:** `docs/superpowers/specs/2026-12-27-sharding-lifecycle-followups-design.md`

## Global Constraints

- New names, exactly:
  - `ActorRef::offer(&self, msg: M) -> Result<(), TellError<M>>`
  - `pub const REMOTE_ASK_REPLY_DROPPED_CODE: &str = "remote-ask-reply-dropped"`
  - `pub const REMOTE_ASK_REPLY_ENCODE_CODE: &str = "remote-ask-reply-encode"`
  - The two constants live in `crates/rakka-sharding/src/remote.rs` and are re-exported from the crate root.
- Owner logs never name the entity id or request id (the existing "remote ask rejected" rule).
- Workspace lints: every public item documented, and clippy `-D warnings` clean. Keep `cargo doc` free of new warnings. Never add `-D warnings` to the doc build.
- No new dependencies. Existing error codes are unchanged.
- Run tests per crate. Run `scripts/validate.sh > /private/tmp/claude-501/s/671592990982/scratchpad/validate-288.log 2>&1; echo "exit $?"`, never piped.
- Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- After any CHANGELOG edit, `grep -n "^## \|^### " CHANGELOG.md | head -6` shows one Added, Changed and Fixed under Unreleased.

## Review Focus

1. **An activation that is followed by a delivery** (`activate_and_deliver`) must not start a second timer task. `armed_idle_timers()` stays at one per entity. Test: Task 1, `an_entity_started_by_replay_idle_passivates_without_a_message` checks the count after a replay and after a later message.
2. **A remote ask whose entity drops the reply after the asker's timeout** sends a late failure reply. Check that it is handled no worse than a late success reply (the spec's Non-goals), and that the docs say so truthfully.
3. **The dead-letter channel holds 1,024 entries.** The race test must count `RecvError::Lagged(n)` as `n` dead letters, or drain concurrently, or it will undercount.
4. **`offer` must keep `tell`'s enqueue accounting** (`mark_enqueued` / `mark_dequeued`), so mailbox depth metrics stay right on a refusal. Test: Task 2's core test reads the actor's queue depth after a refused `offer`, if core exposes it; otherwise the review checks this by reading.
5. **A held message dropped by `activate_slot`** (the next incarnation refused it) is still dead-lettered, because that is a real loss. No change there.

---

### Task 1: Every active incarnation has an idle timer; passivating from inside `handle`

**Files:**
- Modify: `crates/rakka-sharding/src/local.rs`: `activate_slot` (about lines 546-595) and its doc comment.
- Test: `crates/rakka-sharding/tests/entity_lifecycle.rs`, `crates/rakka-sharding/tests/sharding_foundation.rs`
- Modify: `docs/rakka-akka-parity-phase-4-cluster-sharding.md` and `CHANGELOG.md` (Unreleased `### Fixed`, at the top).

**Interfaces:**
- Produces: `activate_slot` calls `note_delivery` for the slot it registers, whatever `held` held.

- [ ] **Step 1: Write the failing tests.**
  - `entity_lifecycle.rs`, `an_entity_started_by_replay_idle_passivates_without_a_message`: `fixture(.., FixtureConfig { idle: Some(50 ms), .. })`. Call `EntityRoute::activate_entity(&route, &entity_type, id, shard)`; `entity_count() == 1` and `armed_idle_timers() == 1`. Then `wait_for_entity_count(&route, 0, 1 s)`. A second part: activate again, `record` one message, check `armed_idle_timers() == 1`, then wait for 0.
  - `entity_lifecycle.rs`, `an_entity_respawned_for_a_replay_during_its_stop_idle_passivates`: idle 50 ms, `stop_gate: true`. `record "a"`, `passivate_entity`, `await_entered`, then `activate_entity` (returns `true`), `release.notify_one()` and `wait_for_active`. Then `await_entered()` again: the respawned incarnation enters its stop with no message. Then `release.notify_one()` and `wait_for_entity_count(0, 1 s)`. `incarnations() == 2`.
  - `sharding_foundation.rs`, `remembered_entity_replayed_on_registration_idle_passivates`: copy `remembered_entities_replay_on_local_registration`, adding `.with_idle_passivation(Duration::from_millis(50))`. `wait_for_entity_count_from_facade(.., 1)`, then poll up to 1 s until `local_entity_count() == 0`.
  - `entity_lifecycle.rs`, `an_entity_can_passivate_itself_from_inside_handle`: a test-local entity whose `handle` on `SelfPassivate::Now` calls `sharding.passivate_entity_id(&key, &own_id)` (sharding and key captured by the factory) and sends the result on an `mpsc` channel. `SelfPassivate::Get(ReplyTo<usize>)` replies with the incarnation number. Ask `Get` (1), tell `Now`, receive `true` within 1 s, wait for `local_entity_count() == 0`, then ask `Get` and expect 2.

- [ ] **Step 2: Run to see them fail.**
  - Run: `cargo test -p rakka-sharding --test entity_lifecycle --test sharding_foundation -- idle_passivates passivate_itself`
  - Expected:
    - the two route tests and the facade test fail: the count stays 1, `armed_idle_timers() == 0` after the replay, and the second `await_entered` times out;
    - `an_entity_can_passivate_itself_from_inside_handle` passes, since it holds existing behaviour.

- [ ] **Step 3: Implement.** In `activate_slot`, call `self.note_delivery(actors, &entity_id)` unconditionally after inserting the slot. Its doc says every incarnation it registers starts its idle timer.

- [ ] **Step 4: Run to see them pass.** Run: `cargo test -p rakka-sharding`. Expected: all pass.

- [ ] **Step 5: Docs.**
  - Phase-4 doc: the idle-timer sentence says the timer is armed when an incarnation starts, including one started by replay, and each delivery moves the deadline.
  - CHANGELOG `### Fixed`: `- \`rakka-sharding\` (issue #288): **a remembered entity restarted by replay idle-passivates.** ...`
  - Run the hygiene test (`cargo test -p rakka-testkit --test repository_hygiene`) and the heading check.

- [ ] **Step 6: Commit.** `Sharding: every active incarnation arms its idle timer, including one started by replay (issue #288)`

### Task 2: Handed-back messages are not dead-lettered (`ActorRef::offer`)

**Files:**
- Modify: `crates/rakka-core/src/actor.rs`: `ActorRef::tell` (about line 507) and the new `offer` beside it.
- Modify: `crates/rakka-sharding/src/local.rs`: `deliver_locked` (about line 441) and `activate_and_deliver` (about line 530).
- Test: `crates/rakka-core/tests/dead_letter_reasons.rs`, `crates/rakka-sharding/tests/entity_lifecycle.rs`
- Modify: the phase-4 doc's dead-letter paragraph, and `CHANGELOG.md` (`### Added` for `offer`, `### Changed` for the behaviour).

**Interfaces:**
- Produces: `ActorRef::offer(&self, msg: M) -> Result<(), TellError<M>>`. Same checks and enqueue accounting as `tell`, and no dead letter. `tell` calls `offer`, and on `Err` publishes the dead letter `tell` publishes today: `MailboxClosed` for `Closed`, `MailboxFull` for `Full`.

- [ ] **Step 1: Write the failing tests.**
  - `dead_letter_reasons.rs`, `offer_hands_a_refused_message_back_without_a_dead_letter`:
    - an actor with mailbox capacity 1 that blocks in `handle`: send one (handled, blocking) and one (queued);
    - `offer` a third: `Err(TellError::Full(msg))`, with no dead letter within 200 ms;
    - `tell` a fourth: `Err(Full)`, with one `MailboxFull` dead letter;
    - after `stop` and termination, `offer` returns `Err(Closed)` with no dead letter, and `tell` returns `Err(Closed)` with one `MailboxClosed` dead letter.
  - `entity_lifecycle.rs`, `a_message_refused_for_a_full_mailbox_is_handed_back_without_a_dead_letter`: fixture `mailbox_capacity: Some(1)`, `handle_gate: true`. Record `first` (blocks) and `second` (queued). Recording `third` is `Err(Delivery { message: Record("third"), failure: MailboxFull })`, and no dead letter arrives within 200 ms.
  - `entity_lifecycle.rs`, `messages_held_across_a_self_stop_are_not_dead_lettered`:
    - `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]`, default fixture, and a dead-letter subscriber drained by a task that adds `n` on `Lagged(n)`;
    - R rounds of one `Passivate` and 100 `Record`s through the region, counting accepted and refused sends;
    - once the log stops growing, `handled + dead_letters == accepted`, where `handled` is the log length (it records both `Record` and `passivate`).
    - Pick R so that the race shows on this machine without the fix: start at 2,000, the issue's probe. Record the time; keep the test under 10 s.

- [ ] **Step 2: Run to see them fail.**
  - Run: `cargo test -p rakka-core --test dead_letter_reasons offer` and `cargo test -p rakka-sharding --test entity_lifecycle -- dead_letter`
  - Expected:
    - core: a compile error (`offer` is not defined);
    - route: the full-mailbox test sees one `MailboxFull` dead letter;
    - the race test reports `handled + dead_letters - accepted > 0`.

- [ ] **Step 3: Implement** `offer`, rewrite `tell` over it, and switch `deliver_locked`'s and `activate_and_deliver`'s `tell` calls to `offer`. Leave `activate_slot`'s held-message drain on `tell`. Doc for `offer`: "Sends a message without waiting for a reply, like [`Self::tell`], but a refused message is handed back without being published as a dead letter: the caller still owns it and decides whether it was lost."

- [ ] **Step 4: Run to see them pass.** Run: `cargo test -p rakka-core` and `cargo test -p rakka-sharding`. Expected: all pass, including `self_stopping_entity_drops_queued_messages_as_dead_letters_and_holds_later_ones`.

- [ ] **Step 5: Docs.**
  - Phase-4 doc: a sentence that a message the route hands back (a full mailbox) or holds (behind a self-stop) is not published as a dead letter; only messages dropped are.
  - CHANGELOG: `### Added`, `ActorRef::offer`; `### Changed`, a behaviour-change entry for the fewer dead letters.
  - Run the hygiene test and the heading check.

- [ ] **Step 6: Commit.** `Core/sharding: ActorRef::offer, and the route no longer dead-letters a message it hands back or holds (issue #288)`

### Task 3: An accepted remote ask fails promptly when no reply can be sent

**Files:**
- Modify: `crates/rakka-sharding/src/remote.rs`: the reply task in `handle_request` (about lines 714-729), and the two constants.
- Modify: `crates/rakka-sharding/src/lib.rs`: re-export the constants.
- Test: `crates/rakka-sharding/tests/network_runtime.rs`
- Modify: the phase-4 doc's remote-ask paragraph (about line 105), `docs/rakka-compatibility.md`'s carried-code list (about line 85), and `CHANGELOG.md` (`### Changed`).

**Interfaces:**
- Produces: `REMOTE_ASK_REPLY_DROPPED_CODE`, `REMOTE_ASK_REPLY_ENCODE_CODE`.
- The reply task:
  - on `receiver.await` `Err`, it sends `RemoteEnvelope::failure_reply(request_id, RemoteFailure::new(REMOTE_ASK_REPLY_DROPPED_CODE, msg))`, with source set to the owner's node;
  - on an encode `Err`, it sends the same with `REMOTE_ASK_REPLY_ENCODE_CODE`;
  - each failure logs `tracing::warn!` with `code`, `entity_type`, `shard_id` and `requester`, computed before the spawn.

- [ ] **Step 1: Write the failing tests** in `network_runtime.rs`. Use `build_runtime_pair` and `apply_pair_discovery`, and `register_entity_ask_region` as in `networked_runtime_answers_rejected_remote_ask_and_keeps_connection`.
  - `networked_ask_whose_reply_is_dropped_fails_promptly`: a test-local `DroppingCartEntity` drops `reply_to` when `prefix == "drop"` and replies otherwise.
    - With an ask timeout of 5 s inside `tokio::time::timeout(1 s, ..)`, the error matches `RemoteEntityAskError::Reply { error: RemoteRequestError::Rejected { code, .. } }` with `code == REMOTE_ASK_REPLY_DROPPED_CODE`.
    - A following ask with `prefix "total"` succeeds.
    - `inbound_connections` is unchanged, `inbound_failures() == 0`, and `pending_count() == 0`.
  - `networked_ask_whose_reply_cannot_be_encoded_fails_promptly`: node B built with a registry holding `CartCommand` and `CartGet` but no `CartReply` codec, and `AskCartEntity`. The same 1 s bound gives `code == REMOTE_ASK_REPLY_ENCODE_CODE`.

- [ ] **Step 2: Run to see them fail.**
  - Run: `cargo test -p rakka-sharding --test network_runtime fails_promptly`
  - Expected: a compile error (the constants are not defined). With the constants stubbed in, both tests fail on the outer 1 s timeout.

- [ ] **Step 3: Implement** the constants, the re-export and the reply task's two failure branches. Update `RemoteEntityAskInbound::handle`'s rustdoc to say an accepted ask whose reply is dropped or cannot be encoded is answered with a failure too.

- [ ] **Step 4: Run to see them pass.** Run: `cargo test -p rakka-sharding`. Expected: all pass.

- [ ] **Step 5: Docs and full validation.**
  - Phase-4 doc: the remote-ask paragraph names the two codes, and says a failure reply that arrives after the asker gave up is handled as a late reply is. Before writing that, check in `rakka-remote` what a late reply does on the asker, and state it exactly.
  - Compatibility doc: the carried-code list gains both codes.
  - CHANGELOG `### Changed`: a behaviour-change entry.
  - Run the hygiene test and the heading check.
  - Run: `scripts/validate.sh > /private/tmp/claude-501/s/671592990982/scratchpad/validate-288.log 2>&1; echo "exit $?"`. Expected: `exit 0`.

- [ ] **Step 6: Commit.** `Sharding: an accepted remote ask fails promptly when its reply is dropped or cannot be encoded (issue #288)`
