# What a Run Does When Its Record Is Full — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close issue #266. A run never gets stuck because of its record's size: results are always recorded, and a run that can't start its next work ends `Failed` with `run-state-too-large`.

**Architecture:**
- The four size checks that guard finished work go away. The two that guard new work stay, measure the record without what it owes its stores, and end the run through the existing failed-effect wind-down.
- Three sources of growth get smaller: trace contexts (4 KiB each), the stored inputs of sent delegations and workflow calls, and the session copy of a turn's text.
- A reconciliation checkpoint is never refused by count.

**Tech Stack:** Rust 1.88, crate `crates/rakka-agent`, `serde_json` for every byte measure.

**Spec:** `docs/superpowers/specs/2026-12-19-run-record-full-design.md` (approved 2026-12-20, commit 54ff0b36). Section numbers below are the spec's.

## Global Constraints

- **Lints:** workspace lints are strict: `missing_docs`, `clippy -D warnings`, MSRV 1.88. Every new public item has a doc comment.
- **Fixed values:**
  - Failure code: `run-state-too-large`, carried by the existing `AgentRunTerminalReason::EffectFailed`. No new reason, error or code.
  - Trace context limit: `AGENT_TELEMETRY_CONTEXT_MAX_BYTES = 4 * 1024`, of `serde_json::to_vec(context)`.
  - Session marker: `text_truncated: true`, present only on an entry that was cut.
  - `AGENT_RUN_MATERIALIZED_MAX_BYTES` (208 KiB) and `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES` (128 KiB) do not change. Neither do `check_room`, `room_measure` or `coordination_door_headroom`.
- **Records:** no new field on a durable record, no new enum variant, no schema version change. An older build must read everything this build writes.
- **Never:** a run failing over a store or sink outage; a result lost; a command refused over its telemetry.
- **Public repo:** no deployment, host, customer or personal details in code, tests, docs or commits.
- **Tests first, guards falsified:** after a task passes, remove each new guard in turn, see its named test fail, and restore it. Say so in the task's report.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Toolchain:** run clippy and `scripts/validate.sh` with rustup stable first on PATH: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" ...`. Redirect `validate.sh` output to a file and capture `$?`.
- **Build cache:** run `cargo clean` at each task boundary, never while a cargo job may be live.
- Line numbers are from `main` at `3a23c0f0` and drift as tasks land. Find the function by name.

## Review Focus

1. **A crash, or a lost write, between the refused step and the failing transition.** The next pass ends the run, once, with one `fail` decision event. Task 4: `a_lost_failing_write_is_made_again_once`.
2. **A late result for a memory write on an ended run whose record is over the limit** is still recorded. Task 3: `an_ended_run_records_a_late_result_past_the_limit`.
3. **A trace context over 4 KiB that an older build stored** decodes unchanged, and is cut only when it is next written. Task 1: `a_stored_context_over_the_limit_decodes_unchanged`.
4. **Delegations an older build recorded in earlier turns** lose their inputs at the next turn this build closes, not only the current turn's. Task 5: `an_older_records_sent_inputs_leave_at_the_next_turn`.
5. **Text cut inside multi-byte characters** is cut between characters, and a turn with no text is stored as today. Task 6: `a_cut_never_splits_a_character`, `a_turn_with_no_text_is_stored_as_before`.

## Files

| File | Change |
|---|---|
| `crates/rakka-agent/src/observability.rs`, `src/lib.rs` | the trace limit and its constant (Task 1) |
| `crates/rakka-agent/src/loop_runtime.rs` | `record_checkpoint` (2), `clear_turn` (5), `record_session_turn` (6) |
| `crates/rakka-agent/src/run.rs` | the size checks and the failing transition (3, 4), proofs and constant docs (7) |
| `crates/rakka-agent/tests/run_record_full.rs` (new) | the entity-level tests of Tasks 3, 4 and 5 |
| `docs/`, `CHANGELOG.md` | Task 8 |

---

### Task 1: One trace context is limited to 4 KiB (spec 3)

**Files:**
- Modify: `crates/rakka-agent/src/observability.rs`: `sanitize_agent_telemetry_context` (~187) and its rustdoc; `crates/rakka-agent/src/lib.rs` (~285, the re-export list).
- Modify: `crates/rakka-agent/src/run.rs`: the assertion on `span_links.len()` in `a_writes_growth_bound_covers_its_widest_future` (~16679), and the rustdoc of `widest_effect` (~2028).
- Test: the `tests` module of `observability.rs`; `crates/rakka-agent/tests/telemetry_context.rs`; `crates/rakka-agent/tests/assignment_context.rs`.

**Interfaces:**
- Produces: `pub const AGENT_TELEMETRY_CONTEXT_MAX_BYTES: usize = 4 * 1024;` in `observability.rs`, re-exported from the crate root.

- [ ] **Step 1: Write the failing tests** in `observability.rs`, beside `links_are_capped_keeping_the_newest`, using its `link(span_id)` helper. `size(&context)` is `serde_json::to_vec(context).unwrap().len()`.
  - `a_context_over_its_byte_limit_drops_its_oldest_links`: a `traceparent`, a 512-byte `tracestate`, and eight links each with a 512-byte `tracestate`. Assert `size(&sanitized) <= AGENT_TELEMETRY_CONTEXT_MAX_BYTES`; the `trace_parent` and `trace_state` are kept; the links kept are the newest ones, in their original order, and are more than one and fewer than eight; adding the next older link back would pass the limit.
  - `an_oversized_link_does_not_push_out_the_others`: three links, of which the newest carries 64 attributes of 1,000-byte values. Assert the two older links are kept, in order.
  - `ordinary_links_are_all_kept`: a `traceparent` and eight links with a `rakka.agent.link.kind` attribute and a 100-byte `tracestate`. Assert all eight are kept.
  - `a_context_at_the_limit_is_a_fixed_point`: sanitizing the first test's output again returns it unchanged.
- [ ] **Step 2: Run them and see the first two fail.** `cargo test -p rakka-agent --lib observability` — the first two fail on size and on the missing constant.
- [ ] **Step 3: Implement.** After the existing count cap, walk the links from newest to oldest and keep each one that still fits; a link that does not fit is skipped, not a stopping point. Restore the original order. `trace_parent` and `trace_state` are placed first and never dropped for size. The function stays total. Say in its rustdoc, and the constant's, what is dropped and why (a run's context is copied into every effect).
- [ ] **Step 4: Run the tests; they pass.**
- [ ] **Step 5: Update the growth walk.** A traced walk with a 512-byte escaped `tracestate` no longer reaches eight links. Replace the count assertion with: the last generation's context is at most `AGENT_TELEMETRY_CONTEXT_MAX_BYTES`, and one more link like its last would pass it. Leave `widest_effect`'s count of eight full links as it is, an upper bound, and say so in its rustdoc. Run `cargo test -p rakka-agent --lib growth`.
- [ ] **Step 6: Pin what does not change.**
  - `telemetry_context.rs`, `a_stored_context_over_the_limit_decodes_unchanged`: an `AgentLoopState` whose encoded `telemetry` is replaced by a context of over 4 KiB decodes with every link; `record_telemetry` with the same context then cuts it.
  - `assignment_context.rs`, `a_trace_context_never_decides_whether_a_run_is_accepted`: with `common::assignment_envelope`, pad the assignment's definition so the accepted record, without a context, is exactly `AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES` bytes. Assert it is accepted with no context and with a full 4 KiB one, and that one more byte is refused `run-state-too-large` in both.
  Both pass at once apart from the constant; they hold spec test 12 and Review Focus 3.
- [ ] **Step 7:** `cargo test -p rakka-agent --test telemetry_context --test assignment_context --test telemetry_segments --test otel_span_mapping --test trace_scenarios` passes. Commit: `Limit one trace context to 4 KiB (issue #266)`.

---

### Task 2: An unknown outcome always gets its checkpoint (spec 4)

**Files:**
- Modify: `crates/rakka-agent/src/loop_runtime.rs`: `record_checkpoint` (~1604) and the `open_checkpoints` field doc (~437); `crates/rakka-agent/src/run.rs`: the `open_commanded_gate` rustdoc (~8490).
- Test: the `tests` module of `loop_runtime.rs`; `crates/rakka-agent/tests/private_memory_promotion.rs`.

**Interfaces:**
- `record_checkpoint(&mut self, AgentCheckpoint) -> Result<bool, AgentEffectError>` keeps its signature.

- [ ] **Step 1: Write the failing tests.**
  - `loop_runtime.rs`, `a_reconciliation_checkpoint_is_never_refused_by_count`: hold eight waiting `Approval` checkpoints, then eight reconciliation ones; assert all sixteen are held, and a ninth waiting `Approval` is refused `PendingOverflow { maximum: 8 }`.
  - `loop_runtime.rs`, `closed_gates_do_not_count_toward_the_cap`: eight `Approval` checkpoints with `status = Cancelled` are held; a waiting one is accepted.
  - `private_memory_promotion.rs`: replace `a_gated_promotion_at_the_checkpoint_bound_is_refused_whole` with `parked_writes_do_not_use_up_the_gates`. Keep its setup of eight parked promotions. Then park a ninth and assert its `Indeterminate` result is `Applied` and it holds a reconciliation checkpoint; then assert a gated promotion is `Applied` and opens its gate; then answer each of the nine reconciliation checkpoints with `AgentReconciliationDecision::ConfirmedNotExecuted` or `ConfirmedCompleted` and assert each reply is `Applied`. Delete the old test's `picture` helper if nothing else uses it.
- [ ] **Step 2: Run them; they fail** with `effect-pending-overflow`.
- [ ] **Step 3: Implement.** A checkpoint of kind `IndeterminateEffectReconciliation` is recorded whatever the count. For any other kind, count only held checkpoints that are not reconciliation ones and whose `status.is_waiting()`, against `AGENT_RUN_MAX_PENDING_EFFECTS`.
- [ ] **Step 4:** `cargo test -p rakka-agent --lib checkpoint` and `cargo test -p rakka-agent --test private_memory_promotion --test checkpoints --test checkpoint_run --test checkpoint_reconciliation --test room_under_the_cap` pass. `room_under_the_cap`'s refusal at line 624 comes from the cap on effects and must still hold.
- [ ] **Step 5: Commit:** `Always open a parked call's checkpoint (issue #266)`.

---

### Task 3: Results are always recorded (spec 1)

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`: remove `run.check_bounds(0)?` from `record_turn` (~6026, with the `if session_memory` block that only held it), `decide_continuation` (~6090) and both places in `apply_effect_outcome` (~6754, ~7026). Update `check_bounds`' rustdoc.
- Create: `crates/rakka-agent/tests/run_record_full.rs`, with `mod common;` and a module doc that states the rule in two sentences.

**Interfaces:**
- Produces, in `run_record_full.rs`, for Tasks 4 and 5:
  - copied from `tests/memory_writes_room.rs`: `stored`, `rewrite_run`, `resting_at`, `dispatched_effect`, `answer_effect`, `drive`, `settle`, `drive_to_tools`, `tool_turns_world`, `tool_calling_turn`, `apply_append`, `small_claim`, `resolve_claim_append`, `RecordingClaimAppendExecutor`;
  - `async fn fill_to(fx: &Fixture, bytes: usize)`: rewrites the stored run's `input` to `{"inline": {"input": "x…"}}` so that `AgentRun::materialized_size_bytes()` is exactly `bytes`;
  - `async fn record_bytes(fx: &Fixture) -> usize`;
  - `const OVER: usize = AGENT_RUN_MATERIALIZED_MAX_BYTES + 8 * 1024;`.

- [ ] **Step 1: Write the failing tests.** Each fills the record with `fill_to(&fx, OVER)` just before the step it names, and asserts `AgentRunEntityReply::Applied`.
  - `a_tool_result_is_recorded_past_the_limit`: a turn of two tool calls, both out; answer one. Its effect is `Succeeded`, its result is in `tool_results`, the other is still out.
  - `an_unknown_outcome_is_recorded_past_the_limit`: the same turn; one call's outcome is `AgentRunEffectOutcome::indeterminate(..)`. The effect is `Indeterminate` with a reconciliation checkpoint, and the status is `WaitingForReconciliation`.
  - `a_full_run_still_proposes_its_answer`: the model call is out; its answer is `common::proposing_turn()`. After `fx.pump()` the run and its task are `Completed`. Run it with session memory wired and without.
  - `an_ended_run_records_a_late_result_past_the_limit`: a claim append is out when the run completes; fill the ended record; its result is recorded `Succeeded`.
- [ ] **Step 2: Run them; they fail** `run-state-too-large`. `cargo test -p rakka-agent --test run_record_full`
- [ ] **Step 3: Remove the four checks.** `check_bounds` now serves acceptance and the two new-work sites only.
- [ ] **Step 4: Run them; they pass.** Then `cargo test -p rakka-agent --lib run::` and `cargo test -p rakka-agent --test memory_writes_room --test session_memory --test run_entity --test checkpoint_reconciliation`.
- [ ] **Step 5: Commit:** `Always record the result of a call a run sent (issue #266)`.

---

### Task 4: A run that can't start new work fails (spec 2)

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`: `impl AgentRun` (beside `room_measure`, ~1400), `prepare_context` (~4542), `evaluate_model_output` (~5789), `advance_loop` (~11200), the rustdoc of `AgentRunTerminalReason::EffectFailed` (~530).
- Test: the `tests` module of `run.rs`; `tests/run_record_full.rs`; `tests/failed_run_retries.rs`.

**Interfaces:**
- Consumes: Task 3's helpers; `AgentLoopState::clear_flushed_decisions`, `clear_flushed_session_entries`, `fence_unsent`, `settle_run_disposition`, `owed_run_exchanges`, `effect_id_for`.
- Produces, in `run.rs`:
  - `fn new_work_measure(&self) -> usize` on `AgentRun`: the record's serialized size as if every owed decision event and every owed session entry had been flushed.
  - `fn check_new_work(&self) -> AgentRunResult<()>` on `AgentRun`: `Ok` when `new_work_measure()` is at most `AGENT_RUN_MATERIALIZED_MAX_BYTES`, else `MaterializedStateTooLarge { bytes: new_work_measure, maximum }`. Measure the whole record first and return `Ok` at once if it fits, so the copy is made only near the limit.
  - `fn fail_full_run(state: &mut AgentRunState, now: AgentTimestampMillis) -> AgentRunResult<Vec<AgentExchangeEnvelope>>`.

- [ ] **Step 1: Write the failing unit tests** in `run.rs`, from `small_run_state()`.
  - `owed_entries_do_not_count_against_new_work`: pad the input so the record is over 208 KiB with 8 owed decision events and one owed session entry, and at or under it without them. `check_new_work()` is `Ok`. One more byte of input than the limit allows without them makes it `Err` with code `run-state-too-large`.
- [ ] **Step 2: Write the failing entity tests** in `run_record_full.rs`. "Failed as full" means: status `Failed`; `terminal_reason` is `EffectFailed` with `code == "run-state-too-large"` and `reason`, `attempts` and `max_attempts` all `None`; `effect_id == effect_id_for(&run_scope(), turn, slot)` for the first effect the step would have committed, which the record does not hold; `settle` returns `Ok`.
  - `a_full_run_fails_instead_of_starting_its_next_model_call`: the first turn's tool is out, filled to `OVER`, then answered. Failed as full at turn 2. The budget's consumed and reserved model calls are what they were after turn 1. The task is `Failed` with cause `run-state-too-large`.
  - `a_full_run_fails_instead_of_sending_the_calls_its_model_asked_for`: the model call is out, filled, then answered with two tool calls under a policy that gates them. Failed as full at turn 1: no tool effect, no checkpoint, no reserved attempt, and the dispatcher saw no tool call.
  - `a_full_run_with_calls_and_an_answer_proposes_nothing`: the answer carries a tool call and a proposal. Failed as full; `proposal()` is `None`; the task is `Failed`.
  - `a_full_run_waits_for_a_call_still_out`: a claim append is out when the run fails. The status is `Cancelling` until its result is recorded, then `Failed`, reason unchanged.
  - `a_full_coordinator_cancels_its_children`: a turn delegates twice without awaiting, and the run is filled before the next model call. The status is `Cancelling`, each child is sent its delegation cancel, and the run ends `Failed` when both children's results arrive (`common::child_result_envelope`).
  - `a_full_run_takes_a_turn_that_starts_nothing`: two cases, each filled while turn 2's model call is out. (a) Turn 2 only awaits two live children: the run rests `AwaitingChildren`, not failed, and no child is cancelled. (b) Turn 2's only call delegates a skill the catalog does not have: the turn closes with a refused tool result. In both, the run then fails as full at turn 3, in (a) once the children have answered.
  - `a_session_store_outage_does_not_fail_a_run_near_its_limit`: a `SessionMemoryStore` double that refuses `append` while an `AtomicBool` is set. Fill so that the turn's owed entries take the record over 208 KiB and the record without them is under it, and assert both sizes before going on. While it is down, `settle` errors, and the run is not winding down. Once it is back, the run carries on to `Completed`.
  - `a_sink_outage_does_not_fail_a_run_near_its_limit`: the same with a decision sink that always refuses, as `UnavailableSink` in `tests/operational_query.rs`.
  - `a_lost_failing_write_is_made_again_once`: the failing transition's compare-and-set fails once (the store double `common` uses for crash tests). The next pass ends the run as above, and the decision stream holds one `fail` event.
  - In `failed_run_retries.rs`, `a_full_record_is_not_retried`: `opted_in(1, 2)`, the first run filled while its tool is out, then `assert_not_retried(&fx, Barrier::NotRepeatable, run_failed(&run_scope(), "effect-failed", Some("run-state-too-large"), None))`.
- [ ] **Step 3: Run them; they fail.** Today `settle` returns `run-state-too-large` and the run stays live.
- [ ] **Step 4: Implement the check.** `prepare_context` calls `check_new_work()` where it called `check_bounds(0)`. `evaluate_model_output` calls it only when the plan holds at least one `PlannedCall::Effect`; compute that before the plan is consumed.
- [ ] **Step 5: Implement the failure.**
  - In `advance_loop`, when the rejection is `AgentRunError::MaterializedStateTooLarge`, commit a second `initiate` that calls `fail_full_run`, count it as a transition and go on with the loop. The refused transition was discarded, so the state it starts from is the one before the step. Any other rejection returns as today.
  - `fail_full_run`, on a run that has ended or is winding down, changes nothing. Otherwise: `clear_repeatable`; `fence_unsent(run, &scope, false, now)`; set the terminal reason, with `effect_id_for(&scope, turn, run.loop_state.next_effect_slot())`; `settle_run_disposition`; return `owed_run_exchanges`.
  - The pending turn's tokens are not charged, as when a person cancels a run at the same point.
  - The `EffectFailed` rustdoc says that `run-state-too-large` names the effect the run could not commit, which the record never held.
- [ ] **Step 6: Run all the tests above; they pass.** Then `cargo test -p rakka-agent --test failed_run_retries --test failed_run_ends_task --test fan_out_fan_in --test wind_down_fence --test run_end_waits --test cancellation_propagation`.
- [ ] **Step 7: Falsify,** one at a time: count owed session entries; count owed decisions; check a step that commits nothing; drop `clear_repeatable`; drop `fence_unsent`. Name the test each one fails.
- [ ] **Step 8: Commit:** `Fail a run whose record is too full for its next work (issue #266)`.

---

### Task 5: Sent inputs leave the record (spec 5)

**Files:**
- Modify: `crates/rakka-agent/src/loop_runtime.rs`: `clear_turn` (~2576) and its rustdoc; the `input` field docs of `AgentDelegationRecord` (`src/delegation.rs`) and `AgentWorkflowInvocationRecord` (`src/workflow_tool.rs`); the rustdoc of `AgentWorkflowCancelExecutor` (`src/dispatch.rs`, ~1299).
- Test: the `tests` module of `loop_runtime.rs`; `tests/run_record_full.rs`; `tests/workflow_tool.rs`.

**Interfaces:**
- Consumes: `clear_turn`'s `held` set of effect ids.
- A dropped input is `AgentTaskContent::Inline(serde_json::Value::Null)`, on the wire `{"inline":null}`.

- [ ] **Step 1: Write the failing tests.**
  - `loop_runtime.rs`, `a_sent_input_leaves_when_its_turn_closes`: a delegation cell and a workflow cell whose send effects succeeded. After `clear_turn`, both inputs are `Inline(Null)` and every other field of both records is equal to before. The state encodes, decodes and is equal.
  - `loop_runtime.rs`, `an_input_stays_while_its_send_is_held`: the same cells with their sends `Indeterminate`. After `clear_turn` both inputs are unchanged.
  - `loop_runtime.rs`, `an_older_records_sent_inputs_leave_at_the_next_turn`: cells of turns 1 and 2 with inputs and no effect held, cleared at turn 3; both inputs are gone.
  - `run_record_full.rs`, `a_re_sent_delegation_carries_its_input`: a delegation's send is parked `Indeterminate` and answered `ConfirmedNotExecuted`. The executor's second call sees the original `input`.
  - `run_record_full.rs`, `a_coordinator_with_many_delegations_can_have_its_goal_evaluated`: 16 settled delegations with 1,800-byte inputs over two turns, under a goal with an evaluator, then a third turn. `EvaluateGoal` is `Applied`. If 16 real delegations are too slow to drive, write the cells with `rewrite_run` and let one real turn close.
  - `workflow_tool.rs`, `a_workflow_cancel_carries_no_input`: a started child chased after its turn closed. The cancel executor sees the same `invocation`, `child_run` and `workflow_tool`, and an input of `Inline(Null)`.
- [ ] **Step 2: Run them; the first, third, fifth and sixth fail.**
- [ ] **Step 3: Implement** in `clear_turn`, after `held` is built: for every delegation and workflow cell whose `record.effect` is not in `held`, set `record.input` to the dropped form. Handoff cells are not touched. Document on both `input` fields that a run's own copy is `null` once the call was sent and its turn closed.
- [ ] **Step 4:** the tests pass, and so do `cargo test -p rakka-agent --lib loop_runtime` and `--test fan_out_fan_in --test fan_in_recovery --test delegation_record --test delegation_dispatch --test workflow_tool --test goal_view --test coordination_replay`, and `cargo test -p rakka-a2a`.
- [ ] **Step 5: Commit:** `Drop a delegation's input once it was sent (issue #266)`.

---

### Task 6: A turn can always be closed (spec 6)

**Files:**
- Modify: `crates/rakka-agent/src/loop_runtime.rs`: `record_session_turn` (~2402).
- Test: the `tests` module of `loop_runtime.rs`; `crates/rakka-agent/tests/session_memory.rs`.

**Interfaces:**
- Consumes: `crate::run::bounded_escaped(value, max: usize) -> String`; `AGENT_TASK_INLINE_CONTENT_MAX_BYTES` (8,192).

- [ ] **Step 1: Write the failing tests** in `loop_runtime.rs`. Each records one pending turn and reads its assistant entry from `session_outbox()`.
  - `text_that_grows_when_stored_is_cut_to_fit`: for text of 4,096 `"`, and of 850 `\u{1b}` then 3,246 `x`: recorded; the content serializes to at most 8,192 bytes; `text` is a non-empty prefix of the original; `text_truncated` is `true`. Eight tool calls whose tool names are 256 `"` each, beside the 4,096 quotes, are recorded too, with all eight names.
  - `a_cut_never_splits_a_character`: text alternating `"` and `é` up to 4,096 bytes, preceded by enough `\u{1b}` to pass the limit; `text` is a prefix of the original.
  - `a_turn_that_fits_is_stored_as_before`: 4,096 `x`; the content is exactly `{"text": …, "has_proposal": false, "tool_calls": []}`, with no `text_truncated` key.
  - `a_turn_with_no_text_is_stored_as_before`: `text` is `null`, with no `text_truncated` key.
  - `session_memory.rs`, `a_turn_of_escapes_closes_and_the_run_completes`: a run whose first turn is the 850-escape text and a tool call, with session memory wired, reaches `Completed`.
- [ ] **Step 2: Run them; the first two and the last fail** `memory-encoding-failed`.
- [ ] **Step 3: Implement.** Build the payload as today. Only if it serializes over the limit, rebuild it with `text_truncated: true` and the text cut by `bounded_escaped` to the limit less the size of that payload with an empty text.
- [ ] **Step 4: Run them; they pass,** with the rest of `session_memory` and `private_memory_promotion`.
- [ ] **Step 5: Commit:** `Cut session text that grows past its entry (issue #266)`.

---

### Task 7: The reserve says what it proves (spec 7)

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`: the docs of `AGENT_RUN_MATERIALIZED_MAX_BYTES` (~163) and `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES` (~181), `MaterializedStateTooLarge` (~13594), and the fixtures and tests `maximal_working_set`, `the_growth_reserve_covers_the_maximal_working_set`, `the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox`.
- Test: the `tests` module of `run.rs`.

- [ ] **Step 1: Write `the_growth_reserve_covers_an_ordinary_turn_with_gates_a_trace_and_a_full_outbox`.** Identifiers are UUID-length (`"run-" + 36 characters`), the run has a `traceparent`, and one turn holds eight gated tool calls with arguments at `AGENT_TOOL_ARGUMENTS_MAX_BYTES` within the turn's 16 KiB, eight open gates, eight results at `AGENT_TOOL_RESULT_MAX_BYTES`, and a decision outbox at `AGENT_RUN_DECISION_OUTBOX_MAX_BYTES` plus its container. Build the effects, gates and results with the run's own functions. Assert the growth over the accepted record is at most `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`, with the measured figure in the message. Expected about 115,000 bytes; it passes at once, as a proof of what the docs will claim.
- [ ] **Step 2: Write `what_a_full_run_still_takes_is_bounded`.** From a run whose record is at `AGENT_RUN_MATERIALIZED_MAX_BYTES` with a committed turn of eight gated calls at maximal identifiers, add the widest of everything that can still land without new work: eight results, eight reconciliation checkpoints each with eight 1,024-byte escalation keys, one turn's session entries and a full decision outbox. Assert the total is at most 512 KiB, and record the measured figure.
- [ ] **Step 3: Rewrite the docs** to the spec's claim. 208 KiB is the largest record from which a run starts new work, not the largest record. State the measured figure of step 2 for the largest. The reserve exists so an ordinary turn fits; list what step 1 proves it covers; say it does not cover eight copies of a 4 KiB trace context, escaped identifiers at their limits, or everything at once; and say what happens beyond it (`run-state-too-large`). Keep the 2026-11-03 history. The two older tests stay as measurements, and their comments stop saying "superset of every working set".
- [ ] **Step 4:** `cargo test -p rakka-agent --lib reserve` and `--lib bounded` pass; `cargo doc -p rakka-agent --no-deps` adds no warning. Commit: `Say what the growth reserve covers (issue #266)`.

---

### Task 8: Documentation and validation

**Files:**
- Modify: `docs/rakka-agents.md`, `docs/rakka-compatibility.md`, `docs/rakka-agent-memory-writes-upgrade.md`, `CHANGELOG.md`.
- Modify: `crates/rakka-agent/tests/memory_writes_upgrade_note.rs` if a figure it holds moves.

- [ ] **Step 1: `docs/rakka-agents.md`.**
  - Step 7, "A run that ends without a result" (~632): a run whose record is too full for its next call fails with cause `run-state-too-large`, is not retried, and is never failed by a store outage.
  - Memory, the gate paragraph (~1488): parked writes no longer count toward the limit on open checkpoints.
  - "The room check" (~1556): a coordinator's sent inputs leave the record when the turn closes; what else never leaves stays listed.
  - Session memory (~1458): an entry whose text was cut carries `text_truncated`.
- [ ] **Step 2: `docs/rakka-compatibility.md`,** a new #266 entry after #259's, in its style: the new meaning of 208 KiB and the largest record; the new failure and how a task sees it; a run stuck under an older build recovers or fails on its first pass; the 4 KiB trace limit, which also cuts the links an exported span carries; the ninth checkpoint; `null` inputs in a stored cell and in a workflow cancel; `text_truncated`; mixed builds (same record shape; an older build refuses its next size-checked step on a record over 208 KiB, until this build picks it up).
- [ ] **Step 3: The upgrade note** (~85): correct any sentence that says a full record refuses results, and point to the compatibility entry.
- [ ] **Step 4: `CHANGELOG.md`,** under Unreleased: `AGENT_TELEMETRY_CONTEXT_MAX_BYTES` in Added; the behaviour changes in Changed.
- [ ] **Step 5:** `cargo test -p rakka-agent --test product_doc_currency --test compatibility_currency --test memory_writes_upgrade_note --test crate_shape` passes.
- [ ] **Step 6: Full validation.** `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" scripts/validate.sh > <scratchpad>/validate.log 2>&1; echo $?` prints `0`.
- [ ] **Step 7: Commit:** `Document what a full record means (issue #266)`.
