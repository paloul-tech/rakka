# Memory writes leave room in a run's record — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close issue #259. After this, memory writes and goal evaluations can never leave a run's record unable to record its next turn.

**Architecture:**
- Finished memory writes leave the record whenever a turn is recorded, whatever turn they were stamped with.
- The promotion receipt list gains a byte budget.
- Claim and evaluation evidence references gain a byte bound where they arrive.
- `promote_memory`, `append_claim` and `evaluate_goal` refuse with `run-state-no-room` unless this holds:
  record (less owed decision events) + the growth every unfinished write and evaluation can still add ≤ the acceptance bound.
- The interception door holds the same growth back.

**Tech Stack:** Rust 1.88, crate `crates/rakka-agent`, `serde_json` for every byte measure.

**Spec:** `docs/superpowers/specs/2026-12-14-memory-writes-room-design.md` (approved 2026-12-14, commit 9e32ac04), with **Amendment 1** (owner chose option A, 2026-12-14). The amendment replaces §3's per-kind growth constant with a bound computed per write.

> **Amended 2026-12-14.** Task 4 was built as first written (per-kind constants). Its measurement showed they can't fit, so Tasks 4b, 4c and 4d follow it, and 4d replaces its constants. Tasks 5, 6 and 7 are updated to match.

## Global Constraints

- **Lints:** workspace lints are strict: `missing_docs`, `clippy -D warnings`, MSRV 1.88. Every new public item has a doc comment.
- **Fixed values:**
  - New refusal code: `run-state-no-room`. Error codes are stable once shipped.
  - Receipt list byte budget: `16 * 1024`, measured as the list's serialized JSON. Its count bound stays `AGENT_RUN_MAX_MEMORY_PROMOTIONS` (16).
  - Evidence reference bound for claims and evaluations: 2,048 bytes of `serde_json::to_vec(reference)`.
  - The room bound: `AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`. Neither constant changes.
- **No new durable field, no schema version.** Every new bound applies where a request arrives or a result is built, **never when a stored record is decoded**.
  - `AgentGoalEvaluationRecord` calls `validate()` while it decodes. `AgentGoalEvidenceRef::validate` is reached from it.
  - Neither may gain the new bound.
- **Public repo:** no deployment, host, customer or personal details in code, tests, docs or commits.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Toolchain:** run clippy and `scripts/validate.sh` with rustup stable first on PATH:
  `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" ...`
  Redirect `validate.sh` output to a file and capture `$?`.
- **Build cache:** run `cargo clean` at each task boundary, never while a cargo job may be live.
- **Ruling (plan, amended): principals count at their longest identifier.** `PrincipalRef` strings have no length bound anywhere: `requested_by`, a checkpoint resolver, or an evaluation's `evaluated_by`. A not-yet-known principal string counts at `AGENT_IDENTITY_MAX_LENGTH` (256), filled with the longest-escaping character its validator accepts (Amendment A1). A longer principal is outside the proof, like the spec's `requested_by` non-goal, and Task 7 documents it.
- **Amendment values:**
  - `AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES = 16 * 1024`, with code `evaluation-record-too-large`;
  - `AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES = 1024`, with code `run-checkpoint-operation-id-too-long`;
  - both public, and neither applied on decode.

## Review Focus

1. **A result redelivered after its write left the record** must converge, and must record nothing. It is answered `Duplicate` from the operation log. Task 1 adds `a_result_redelivered_after_its_write_left_is_answered_from_the_log`.
2. **A gated write whose gate was denied**, and so is finished, leaves at the next recorded turn, with its checkpoint. Task 1's unit test asserts the checkpoint goes with it.
3. **A write accepted while the run rests on its result proposal** stays until the next turn or the run's end. An accepted proposal ends the run with it still held. Task 1 adds `a_write_accepted_while_resting_on_a_proposal_stays_when_the_run_ends`.
4. **An ended run's write refused while other writes are unfinished** is accepted once they finish, with no turn recorded. Task 5's unit test `the_room_check_counts_pending_growth` runs its assertions on an ended run too.
5. **An open goal evaluation's growth counts against writes.** A write that fits without the evaluation is refused while it is open. Task 5 adds the unit test `an_open_evaluation_holds_room_against_writes`.

---

### Task 1: Finished memory writes leave when a turn is recorded

**Files:**
- Modify: `crates/rakka-agent/src/loop_runtime.rs`: `AgentLoopState::clear_turn` (~2513) and its rustdoc.
- Test: `crates/rakka-agent/src/loop_runtime.rs` (its `#[cfg(test)]` module).
- Test: create `crates/rakka-agent/tests/memory_writes_room.rs`, with `mod common;`.
  - Copy the helpers it needs from `tests/communal_claim_append.rs`: `apply_append`, `resolve_claim_append`, `settle`, `drive`, `resting_at`, `dispatched_effect`, `answer_effect`, `tool_calling_turn`, `ended_goal_world`.
  - Use `common::unbounded_task_definition()` wherever a test needs more than three turns.

**Interfaces:**
- Produces: `clear_turn` keeps exactly the effects that block settlement, plus finished effects of an earlier turn whose kind is not `AgentRunEffectKind::outside_the_turn()`. Its signature is unchanged.
- Produces (test helper, reused by Task 5): `fn large_claim(space_id: &str, step: usize, evidence: usize) -> AgentClaimAppendRequest`.
  - It carries an inline object value of 4,000 bytes and `evidence` `ArtifactRef`s (at most 16).
  - Each reference's `uri` is padded so its serialized JSON is between 1,900 and 2,048 bytes.
  - `subject` is `format!("finding-{step}")`, so each statement differs.
  - With 8 references a claim is about 20 KiB, so two held at once still pass Task 5's room check. With 16 it is about 37 KiB.

- [ ] **Step 1: Write the failing unit test** `clear_turn_drops_finished_memory_writes_of_every_turn_and_nothing_else` in `loop_runtime.rs`. Build an `AgentLoopState` holding these effects, made with `AgentRunEffect::new` and their status set directly:
  - turn 1 `MemoryPromotion` `Succeeded`
  - turn 1 `ClaimAppend` `Exhausted`
  - turn 1 `ClaimAppend` `Failed`, with an open `Approval` checkpoint bound to it (a denied gate)
  - turn 1 `ClaimAppend` `Indeterminate`
  - turn 1 `ClaimAppend` `Ready`
  - turn 1 `MemoryPromotion` `Pending`, with an open gate
  - turn 1 `Tool` `Succeeded`
  - turn 2 `ClaimAppend` `Succeeded`

  Set the turn to 2 and call `clear_turn()`. Then assert:
  ```rust
  let kept: Vec<_> = state.effects().iter().map(|e| (e.turn, e.kind(), e.status)).collect();
  assert_eq!(kept, vec![
      (1, ClaimAppendCall, Indeterminate),
      (1, ClaimAppendCall, Ready),
      (1, MemoryPromotionCall, Pending),
      (1, ToolCall, Succeeded),
  ]);
  assert!(state.open_checkpoints().iter().all(|c| c.bound_effect.effect_id != failed_append_id));
  assert!(state.open_checkpoints().iter().any(|c| c.bound_effect.effect_id == pending_promotion_id));
  ```

- [ ] **Step 2: Run it.**
  Run: `cargo test -p rakka-agent --lib clear_turn_drops_finished_memory_writes_of_every_turn_and_nothing_else`
  Expected: FAIL. The turn-1 `Succeeded`, `Exhausted` and `Failed` writes are still held.

- [ ] **Step 3: Write the failing integration test** `claim_appends_finishing_after_their_turn_no_longer_fill_the_record` in `tests/memory_writes_room.rs`.
  - Script the adapter with `tool_calling_turn("lookup")` for turns 1 to 12 and `common::proposing_turn()` for turn 13.
  - Use `common::unbounded_task_definition()` and a goal spec whose budget allows 13 turns.
  - For each turn `k` in 1..=12:
    1. Drive to `AwaitingTools` on turn `k`.
    2. `apply_append(&fx, &format!("turn-{k}"), large_claim("space-alpha", k, 8))`, then settle.
    3. Answer the tool effect with `answer_effect`; this records turn `k`.
    4. Resolve the append `Succeeded` with `resolve_claim_append`.
  - Then assert:
    - every `answer_effect` reply is `Applied`, with no `run-state-too-large`;
    - at the end, at most one `ClaimAppendCall` is held, the last one, which finished after turn 12 was recorded;
    - `AgentOperationalSnapshot::derive(...).collaboration.claim_appends` lists at most that one;
    - the record's materialized size is at most `AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`.

- [ ] **Step 4: Write `a_result_redelivered_after_its_write_left_is_answered_from_the_log`.** After an append has left at a recorded turn, apply the same `RecordEffectResult` again, with the same operation id. Assert the reply is `Duplicate` and the stored revision does not move.

- [ ] **Step 5: Write `a_write_accepted_while_resting_on_a_proposal_stays_when_the_run_ends`.**
  1. Drive a run to rest on its proposal.
  2. Apply and resolve an append.
  3. Accept the proposal, so the run ends.
  4. Assert the finished append is still held on the ended record.

- [ ] **Step 6: Write `an_ended_run_keeps_its_finished_writes`.**
  1. Use `ended_goal_world`.
  2. Apply and resolve two post-terminal appends.
  3. Settle twice.
  4. Assert both finished appends are still held.

  This test passes before the change too. It guards spec §2: if `clear_turn` were ever run on an ended run, it would fail.

- [ ] **Step 7: Run the integration tests.**
  Run: `cargo test -p rakka-agent --test memory_writes_room`
  Expected: `claim_appends_finishing_after_their_turn_no_longer_fill_the_record` fails. Twelve claims of about 20 KiB pass 208 KiB, so a tool result near turn 10 is refused `run-state-too-large`.

- [ ] **Step 8: Change the `retain` in `clear_turn`** to keep an effect iff `effect.blocks_settlement() || (effect.turn != turn && !effect.kind().outside_the_turn())`.
  - Leave the grant and checkpoint pruning that follows it as it is.
  - Rewrite the rustdoc: finished memory writes leave at every recorded turn, whatever turn they were stamped with; an ended run records no turn, so it keeps them.

- [ ] **Step 9: Run the unit test and the integration file.** Expected: all pass.

- [ ] **Step 10: Run the neighbouring suites.**
  Run: `cargo test -p rakka-agent --test communal_claim_append --test private_memory_promotion --test effect_dispatch --test goal_evaluation`
  Expected: all pass. A test that asserted a finished earlier-turn write is still held on a live run is now wrong. Update its assertion to the new rule, and give it a `Ruling:` line in the ledger.

- [ ] **Step 11: Commit.**
  `git commit -m "Drop finished memory writes whenever a turn is recorded (issue #259)"`

### Task 2: The receipt list is bounded by bytes

**Files:**
- Modify: `crates/rakka-agent/src/loop_runtime.rs`, near `AGENT_RUN_MAX_MEMORY_PROMOTIONS` (~189) and `record_memory_promotion` (~2316).
- Modify: `crates/rakka-agent/src/lib.rs`: export the new constant beside `AGENT_RUN_MAX_MEMORY_PROMOTIONS` (~230).
- Test: the `loop_runtime.rs` test module, and `tests/memory_writes_room.rs`.

**Interfaces:**
- Produces:
  - `pub const AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES: usize = 16 * 1024;`
  - `pub(crate) fn memory_promotions_bytes(&self) -> usize`: `serde_json::to_vec(&self.memory_promotions)` length, `usize::MAX` on error.
  - `pub(crate) fn trim_memory_promotions(&mut self)`: drops `memory_promotions[0]` while the list is over 16 entries or over the byte budget.
  - `record_memory_promotion` keeps its signature and its idempotence check. After the push it calls `trim_memory_promotions()`, so a receipt larger than the whole budget is dropped last of all. It still returns `true` when the effect id was not already held.

- [ ] **Step 1: Write the failing unit tests.**
  - `receipts_past_the_byte_budget_drop_the_oldest_first`: record receipts of 40 refs each until the list would pass the budget. Assert `memory_promotions_bytes() <= AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES`, the newest receipt is held, and the first one recorded is not.
  - `a_receipt_larger_than_the_whole_budget_is_not_kept`: record one receipt of 64 refs, each id `"x".repeat(AGENT_IDENTITY_MAX_LENGTH)`. Assert `memory_promotions().is_empty()` and that the call returned `true`.
  - `a_stored_receipt_list_over_budget_decodes_unchanged_and_trims_to_budget`:
    1. Push 16 receipts directly into the field, about 9 KiB each.
    2. Serialize the loop state, deserialize it, and assert it equals the original.
    3. Call `trim_memory_promotions()`. Assert the list is within budget and its oldest entries went first.

- [ ] **Step 2: Run them.**
  Run: `cargo test -p rakka-agent --lib receipt`
  Expected: FAIL (the constant and the methods don't exist).

- [ ] **Step 3: Implement** the constant, the two methods and the `record_memory_promotion` change. Update the rustdoc of `AGENT_RUN_MAX_MEMORY_PROMOTIONS` and `memory_promotions()` to name the byte budget.

- [ ] **Step 4: Run them again.** Expected: PASS.

- [ ] **Step 5: Write `an_oversized_promotion_receipt_is_not_kept_and_the_promotion_still_succeeds`** in `tests/memory_writes_room.rs`.
  - Follow the fixture pattern of `tests/private_memory_promotion.rs`: session wired, a committed promotion.
  - Apply `RecordEffectResult` with `AgentRunEffectOutcome::MemoryPromotion { promoted }`, holding 64 refs whose ids are `AGENT_IDENTITY_MAX_LENGTH` long.
  - Assert the effect is `Succeeded` and `memory_promotions()` holds no receipt for it.
  - Run: `cargo test -p rakka-agent --test memory_writes_room an_oversized_promotion_receipt`. Expected: PASS.
  - With the trim call removed from `record_memory_promotion`, it fails. Check this, then restore.

- [ ] **Step 6: Run the promotion suite.**
  Run: `cargo test -p rakka-agent --test private_memory_promotion`
  Expected: PASS.

- [ ] **Step 7: Commit.**
  `git commit -m "Bound the promotion receipt list by bytes as well as count (issue #259)"`

### Task 3: Claim and evaluation evidence references are bounded where they arrive

**Files:**
- Modify: `crates/rakka-agent/src/effect.rs`: `AgentClaimAppendRequest::validate` (~1560).
- Modify: `crates/rakka-agent/src/evaluation.rs`:
  - a new constant;
  - a new error variant, with its `code()` and `Display` (~540-600);
  - a new private `validate_evidence_artifacts`;
  - calls from `AgentGoalEvaluationRequest::validate` (~361) and `AgentGoalEvaluationRecord::new` (~407).
- Modify: `crates/rakka-agent/src/lib.rs`: export the constant.
- Test: the unit modules of `effect.rs` and `evaluation.rs`; create `crates/rakka-agent/tests/evidence_reference_bounds.rs`.

**Interfaces:**
- Produces:
  - `pub const AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES: usize = 2048;` in `evaluation.rs`.
  - `AgentGoalEvaluationError::EvidenceArtifactTooLarge { bytes: usize, maximum: usize }`, with code `"evaluation-evidence-artifact-too-large"`. The enum is already `#[non_exhaustive]`.
  - `fn validate_evidence_artifacts(evidence: &[AgentGoalEvidenceRef]) -> AgentGoalEvaluationResult<()>`. It measures `serde_json::to_vec(artifact)` for each `Some(artifact)`.
  - It is called **only** from `AgentGoalEvaluationRequest::validate` and `AgentGoalEvaluationRecord::new`. Never from `AgentGoalEvaluationRecord::validate`, `AgentGoalEvidenceRef::validate` or `validate_evidence*`.
  - The claim's check refuses an evidence reference longer than `AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES`. It answers `AgentEffectError::InvalidPolicy`, with a message naming the byte count and the bound, as the object-value bound's does.

- [ ] **Step 1: Confirm the call sites.**
  Run: `grep -rn "AgentClaimAppendRequest\|\.validate()" crates/rakka-agent/src | grep -n "append.validate\|evaluation.validate"`
  - Confirm `AgentClaimAppendRequest::validate` and `AgentGoalEvaluationRequest::validate` are reached only at a door or a build, never from a `Deserialize` impl.
  - If a decode path reaches either one, the new bound goes in a separate function that only the door calls. Ledger that as a `Ruling:`.

- [ ] **Step 2: Write the failing unit tests.**
  - `effect.rs` `a_claim_evidence_reference_past_its_byte_bound_is_refused`: one `ArtifactRef` padded to exactly 2,049 serialized bytes is refused, and one padded to exactly 2,048 is accepted. Compute the padding from `serde_json::to_vec`.
  - `evaluation.rs` `an_evaluation_request_artifact_past_its_bound_is_refused`: the same pair. The refusal has code `evaluation-evidence-artifact-too-large`.
  - `evaluation.rs` `a_built_evaluation_record_refuses_an_artifact_past_its_bound`: `AgentGoalEvaluationRecord::new` with a 2,049-byte artifact is `Err`, and with 2,048 is `Ok`.
  - `evaluation.rs` `a_stored_evaluation_record_with_a_large_artifact_still_decodes`:
    1. Serialize a valid record to a `serde_json::Value`.
    2. Set one evidence artifact's `uri` to 3,000 bytes.
    3. `serde_json::from_value::<AgentGoalEvaluationRecord>` is `Ok`.

- [ ] **Step 3: Run them.**
  Run: `cargo test -p rakka-agent --lib evidence`
  Expected: FAIL. The constant and the variant don't exist, and the claim check passes the 2,049-byte reference.

- [ ] **Step 4: Implement** both bounds, the variant, its `code()` and `Display` arms, and the export. Rustdoc each constant with where it applies, and that it never applies on decode.

- [ ] **Step 5: Run them again.** Expected: PASS. The decode test passes both before and after; it guards the rule.

- [ ] **Step 6: Write the integration tests** in `tests/evidence_reference_bounds.rs`.
  - `append_claim_refuses_an_oversized_evidence_reference_at_the_door`:
    - Use the claim-append goal fixture.
    - The reply error's `code()` is `"run-claim-append-invalid"`.
    - The stored record is unchanged: same revision, no `ClaimAppendCall` held.
  - `evaluate_goal_refuses_an_oversized_evidence_artifact_at_the_door`:
    - Use the goal-evaluation fixture.
    - The code is `"run-goal-evaluation-invalid"`, and no `GoalEvaluationCall` is held.
  - `an_evaluator_returning_an_oversized_artifact_fails_the_evaluation`:
    - Use an executor whose finding carries a 2,049-byte artifact.
    - Answer it through the testkit's `evaluation_outcome`.
    - The evaluation effect ends `Failed` with `last_error_code == Some("evaluation-record-invalid")`.
    - The run stays live.

- [ ] **Step 7: Run them.**
  Run: `cargo test -p rakka-agent --test evidence_reference_bounds --test communal_claim_append --test goal_evaluation`
  Expected: PASS.

- [ ] **Step 8: Commit.**
  `git commit -m "Bound claim and evaluation evidence references where they arrive (issue #259)"`

### Task 4: Growth bounds and pending growth

> **Done as first written (fdb49a8d); superseded by Task 4d.** Its measurement found the per-kind constants can't fit (Amendment 1).

**Files:**
- Modify: `crates/rakka-agent/src/loop_runtime.rs`: three constants, `growth_bound` and `pending_growth`.
- Test: the `run.rs` test module, beside `maximal_working_set` (~13908), and the `loop_runtime.rs` test module.

**Interfaces:**
- Consumes:
  - `AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES` and `memory_promotions_bytes()` (Task 2);
  - `AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES` (Task 3).
- Produces:
  - Three crate-private constants: `AGENT_MEMORY_PROMOTION_GROWTH_BOUND_BYTES`, `AGENT_CLAIM_APPEND_GROWTH_BOUND_BYTES` and `AGENT_GOAL_EVALUATION_GROWTH_BOUND_BYTES`.
  - `pub(crate) const fn growth_bound(kind: AgentRunEffectKind) -> Option<usize>`: `Some` for the three kinds, `None` for every other.
  - `pub(crate) fn pending_growth(&self) -> usize` on `AgentLoopState`:
    - the sum of `growth_bound(kind)` over held effects of the three kinds that `blocks_settlement()`;
    - plus, if any held `MemoryPromotionCall` blocks settlement, `AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES.saturating_sub(self.memory_promotions_bytes())`;
    - saturating throughout.

- [ ] **Step 1: Write the failing measurement tests** in `run.rs`. Each builds its case with the maximal identifiers `maximal_working_set` uses, and every principal string at `AGENT_IDENTITY_MAX_LENGTH`.
  - `the_claim_append_growth_bound_covers_its_maximal_growth`:
    1. A run holding one `ClaimAppend` effect, exactly as the command records it, ungated → measure `before`.
    2. The superset → measure `after`:
       - the effect with `attempts = u32::MAX`, `last_fence = Some(u64::MAX)`, `dispatched_at` at `u64::MAX`;
       - `last_error_code` of `AGENT_RUN_DETAIL_MAX_LENGTH` bytes;
       - the maximal `last_error_reason` and `unknown_outcome` that `maximal_working_set` uses;
       - one gate checkpoint, and one grant, for each of its first and next generation;
       - one reconciliation checkpoint.
    3. Measure the superset again after `begin_next_generation`, and take the larger figure.
    4. Assert `after - before <= AGENT_CLAIM_APPEND_GROWTH_BOUND_BYTES`.
  - `the_memory_promotion_growth_bound_covers_its_maximal_growth`: the same, for a promotion. Its receipt is not counted here; the list term covers it.
  - `the_goal_evaluation_growth_bound_covers_its_maximal_growth`: the same, plus the goal-evaluation cell holding a maximal record:
    - 16 evidence items, each with a 128-byte class, an artifact of exactly 2,048 serialized bytes, and a digest;
    - a reason code at `AGENT_GOAL_REASON_MAX_LENGTH`;
    - `evaluated_by` at the maximal principal.

  Measure with `materialized_size_bytes()`, and queue no decision events.

- [ ] **Step 2: Write the failing unit test** `pending_growth_counts_each_unfinished_write_and_the_receipt_lists_free_room` in `loop_runtime.rs`.
  - A state holding a `Pending` claim, an `Indeterminate` promotion, a `Succeeded` claim and a `Ready` tool call: `pending_growth()` is the claim bound, plus the promotion bound, plus `budget - memory_promotions_bytes()`.
  - With the promotion `Succeeded`: the claim bound alone.

- [ ] **Step 3: Run them.**
  Run: `cargo test -p rakka-agent --lib growth_bound pending_growth`
  Expected: FAIL (nothing defined).

- [ ] **Step 4: Implement `growth_bound` and `pending_growth`, with each constant first set to `0`.** Run the measurement tests. Expected: FAIL, and each failure prints the measured growth.

- [ ] **Step 5: Set each constant** to its measured growth rounded up to the next multiple of 1,024. In each rustdoc:
  - record the measurement and its date, as `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES` does;
  - name the test that holds it;
  - state the principal ruling in Global Constraints.

  Run the tests again. Expected: PASS.

- [ ] **Step 6: Commit.**
  `git commit -m "Bound what an unfinished write or evaluation can still add (issue #259)"`

### Task 4b: An evaluation's result has a byte budget (Amendment A2)

**Files:**
- Modify: `crates/rakka-agent/src/evaluation.rs`:
  - a new constant;
  - a new `AgentGoalEvaluationError` variant, with its `code()` and `Display` arms;
  - checks in `AgentGoalEvaluationRequest::validate` and `AgentGoalEvaluationRecord::new`.
- Modify: `crates/rakka-agent/src/lib.rs`: export the constant.
- Test: the `evaluation.rs` unit module, and `crates/rakka-agent/tests/evidence_reference_bounds.rs`.

**Interfaces:**
- Produces:
  - `pub const AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES: usize = 16 * 1024;`
  - `AgentGoalEvaluationError::RecordTooLarge { bytes: usize, maximum: usize }`, with code `"evaluation-record-too-large"`.
  - `AgentGoalEvaluationRecord::new` refuses a record whose `serde_json::to_vec(&record)` length is over the budget.
  - `AgentGoalEvaluationRequest::validate` refuses a request whose `serde_json::to_vec(&self.evidence)` length is over the budget.
  - **Never at decode.** Neither `AgentGoalEvaluationRecord::validate` nor the record's `Deserialize` calls the new check.

- [ ] **Step 1: Write the failing unit tests** in `evaluation.rs`:
  - `a_built_evaluation_record_over_its_byte_budget_is_refused`: 16 evidence items, each with an artifact of exactly `AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES` serialized bytes. `new` is `Err(RecordTooLarge { bytes, maximum })` with `maximum == AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` and `bytes > maximum`. The same record with 4 items is `Ok`.
  - `an_evaluation_request_whose_evidence_exceeds_the_record_budget_is_refused`: the code is `evaluation-record-too-large`.
  - `a_stored_evaluation_record_over_the_budget_still_decodes`:
    1. Serialize a valid record to a `serde_json::Value`.
    2. Grow its evidence to 16 items with 2,048-byte artifacts.
    3. `serde_json::from_value::<AgentGoalEvaluationRecord>` is `Ok`.

- [ ] **Step 2: Run them.**
  Run: `cargo test -p rakka-agent --lib -- evaluation_record_over evidence_exceeds_the_record_budget over_the_budget_still_decodes`
  Expected: FAIL to compile (the constant and the variant don't exist).

- [ ] **Step 3: Implement.** Rustdoc the constant with where it applies, that it never applies on decode, and that it bounds every digest the record holds (Amendment A2).

- [ ] **Step 4: Run them again.** Expected: PASS. The decode test passes before and after; it guards the rule.

- [ ] **Step 5: Write the integration tests** in `tests/evidence_reference_bounds.rs`:
  - `an_evaluator_returning_a_result_over_the_record_budget_fails_the_evaluation`:
    - The executor's finding is 16 items with 2,048-byte artifacts.
    - The evaluation effect ends `Failed`, with `last_error_code == Some("evaluation-record-invalid")`.
    - The run stays live.
  - `evaluate_goal_refuses_evidence_over_the_record_budget_at_the_door`:
    - The code is `"run-goal-evaluation-invalid"`.
    - The stored record is unchanged, and no `GoalEvaluationCall` is held.

  Run: `cargo test -p rakka-agent --test evidence_reference_bounds --test goal_evaluation`
  Expected: PASS. With the check removed from `new`, the first test fails; check this, then restore.

- [ ] **Step 6: Commit.**
  `git commit -m "Give a goal evaluation's result a byte budget (issue #259)"`

### Task 4c: Checkpoint decision keys are capped, and a re-sent effect drops its old grants (Amendments A3, A4)

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`:
  - a new constant;
  - a new `AgentRunError` variant, with its `code()` and `Display` arms;
  - the check at the start of `resolve_checkpoint` (~7227);
  - the call that drops old grants at the reconciliation re-send (~6705, beside `effect.begin_next_generation`).
- Modify: `crates/rakka-agent/src/loop_runtime.rs`: `drop_superseded_grants`, beside `record_grant` (~1702).
- Modify: `crates/rakka-agent/src/lib.rs`: export the constant.
- Test: the `run.rs` test module; and a re-send test beside the existing reconciliation re-send tests. Find them with `grep -rln ConfirmedNotExecuted crates/rakka-agent/tests`.

**Interfaces:**
- Produces:
  - `pub const AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES: usize = 1024;` measured as `operation_id.as_str().len()`, as the conversation's `AGENT_CONVERSATION_OPERATION_ID_MAX_BYTES` is.
  - `AgentRunError::CheckpointOperationIdTooLong { bytes: usize, maximum: usize }`, with code `"run-checkpoint-operation-id-too-long"`. The check is the first thing `resolve_checkpoint` does, so a refusal records nothing. It applies to every checkpoint on a run, live or ended.
  - `pub(crate) fn drop_superseded_grants(&mut self, effect_id: &AgentEffectId, generation: <the grant's generation type>)` on `AgentLoopState`. It removes every grant bound to `effect_id` whose generation is below `generation`.
  - The re-send calls it with the effect's new generation, right after `begin_next_generation`.

- [ ] **Step 1: Write the failing tests.**
  - `run.rs`: `a_checkpoint_decision_key_past_its_byte_bound_is_refused`.
    - Use a run waiting on a gated tool call's approval; follow the fixture of `resolve_checkpoint_refuses_an_ended_runs_checkpoint_on_another_kind`, near run.rs 15861.
    - A `ResolveCheckpoint` whose operation id is exactly 1,025 bytes is `Err` with code `run-checkpoint-operation-id-too-long`, and the state equals its clone from before.
    - One of exactly 1,024 bytes is applied.
  - Re-send test: `a_resent_effect_holds_only_its_current_generations_grant`.
    1. Take a gated write whose spec can reach reconciliation: `AgentEffectSpec` with a NonIdempotent or Reconcileable class, `checkpoint_required: true`, set through `with_claim_append_spec`.
    2. Approve its gate. Dispatch it, and leave its outcome unknown.
    3. Resolve its reconciliation checkpoint `ConfirmedNotExecuted`, so it is re-sent at the next generation.
    4. Approve the re-opened gate.
    5. Repeat steps 2–4 until it reaches generation 4.
    6. Assert `checkpoint_grants()` holds exactly one grant for the effect, at generation 4.

- [ ] **Step 2: Run them.**
  Expected: the first fails to compile; the second fails, holding 4 grants.

- [ ] **Step 3: Implement** both. Rustdoc:
  - the constant: what it bounds and why (Amendment A3);
  - `drop_superseded_grants`: a grant binds only its own generation, so it can never authorize again.

- [ ] **Step 4: Run them again,** then the checkpoint and reconciliation suites. Expected: PASS.
  - Run: `cargo test -p rakka-agent --lib -- checkpoint_decision_key && cargo test -p rakka-agent --test <the re-send test file> --test checkpoints --test effect_dispatch`
  - List the checkpoint test files with `ls crates/rakka-agent/tests | grep -i checkpoint`, and include each.

- [ ] **Step 5: Commit.**
  `git commit -m "Cap checkpoint decision keys and drop a re-sent effect's old grants (issue #259)"`

### Task 4d: A write's growth bound is computed from the write itself (Amendment A1)

This replaces Task 4's per-kind constants, which can't fit: the evaluation's 84,992 bytes is more than the 81,920 bytes of room. Keep Task 4's test helpers (`longest_principal`, `growth_bound_state`, `growth_bound_policies`, `recorded`, `open_gate_and_grant`, `growth_to_its_widest`), and adapt them where needed.

**Files:**
- Modify: `crates/rakka-agent/src/loop_runtime.rs`:
  - remove the three `*_GROWTH_BOUND_BYTES` constants, `growth_bound(kind)` and `AgentLoopState::pending_growth`;
  - keep any piece-measuring helpers the run needs as `pub(crate)`.
- Modify: `crates/rakka-agent/src/run.rs`:
  - `AgentRun::growth_of` and `AgentRun::pending_growth`;
  - replace the three measurement tests.
- Test: the `run.rs` and `loop_runtime.rs` test modules.

**Interfaces:**
- Consumes:
  - `AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` (4b);
  - `AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES` and the single-grant rule (4c);
  - `AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES` and `memory_promotions_bytes()` (Task 2).
- Produces:
  - `pub(crate) fn growth_of(&self, effect: &AgentRunEffect) -> usize` on `AgentRun`.
    - Returns `widest(e) − now(e)`, saturating, exactly as Amendment A1 defines both.
    - Returns 0 for every kind other than `MemoryPromotionCall`, `ClaimAppendCall` and `GoalEvaluationCall`.
    - Computed from the record alone, without running a transition.
    - Not-yet-known strings use the filler rule. Check each string's validator to choose `"` (2 bytes) or a control character (6 bytes), and record the choice per string in the rustdoc.
  - `pub(crate) fn pending_growth(&self) -> usize` on `AgentRun`, the sum of:
    - `growth_of` over held effects of the three kinds that `blocks_settlement()`;
    - the goal-evaluation cell's settle growth (refusal and `reported` at their widest), while its exchange is unsettled after its effect has finished (C7);
    - `AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES.saturating_sub(loop_state.memory_promotions_bytes())` once, while any held promotion blocks settlement.

    It carries `#[cfg_attr(not(test), expect(dead_code, reason = ...))]` until Task 5 calls it.

- [ ] **Step 1: Write the failing tests** in `run.rs`.
  - `a_writes_growth_bound_covers_its_widest_future`, over four shapes:
    - (a) a default-spec claim append;
    - (b) a default-spec memory promotion;
    - (c) a claim append whose spec is gated and can reach reconciliation;
    - (d) a default-spec goal evaluation.

    For each shape:
    1. Accept the write through its real command on a run whose identifiers are at their maximal length, made of `\` (so known strings carry escaping too).
    2. Compute `g = run.growth_of(effect)`.
    3. Drive the widest future through the real transitions: Task 4's `growth_to_its_widest`, with every not-yet-known string at its byte limit in the filler A1 names. Use resolvers at `AGENT_IDENTITY_MAX_LENGTH`, decision keys at `AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES`, every checkpoint's applied-key ring full, and for (d) a record at the A2 budget.
    4. Assert `after - before <= g`, with a message naming the shape and both figures.
  - `growth_counts_only_what_the_writes_own_spec_allows`: for shape (a) at ordinary identifiers, `growth_of` is smaller than for shape (c) with the same identifiers.
  - `small_default_writes_leave_room_for_several`:
    1. Take a run with default policies, ordinary identifiers and a small record.
    2. Hold four `Pending` claim appends, each with a 512-byte object value and no evidence.
    3. Assert `materialized_size_bytes() + pending_growth() <= AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`.
    4. Assert the same with one default goal evaluation held instead.

- [ ] **Step 2: Write the failing unit test** `pending_growth_counts_each_unfinished_write_the_unsettled_cell_and_the_receipt_lists_free_room`. It replaces Task 4's `pending_growth` test.
  - A run holding a `Pending` claim, an `Indeterminate` promotion, a `Succeeded` claim and a `Ready` tool call: `pending_growth()` equals `growth_of(claim) + growth_of(promotion) + (budget - memory_promotions_bytes())`.
  - A `Succeeded` evaluation whose cell's exchange is unsettled adds the cell's settle growth. Once the exchange settles, it adds nothing.

- [ ] **Step 3: Run them.**
  Run: `cargo test -p rakka-agent --lib -- growth pending_growth`
  Expected: FAIL to compile (`growth_of` doesn't exist).

- [ ] **Step 4: Implement** `growth_of` and `pending_growth`, and remove the constants.
  - Rustdoc `growth_of` with Amendment A1's rule, the filler chosen per string, and the principal limit.
  - Record in the report, and in the rustdoc, the measured `growth_of` for each shape at ordinary identifiers and at the test's maximal escaped identifiers.

- [ ] **Step 5: Run the tests again.** Expected: PASS.

- [ ] **Step 6: Falsify, then restore,** and record each falsification in the report:
  - Leave out the reconciliation checkpoint piece: shape (c) fails.
  - Leave out the evaluation cell: shape (d) fails.
  - Leave out the C7 term: the unit test fails.

- [ ] **Step 7: Run the crate's tests.**
  Run: `cargo test -p rakka-agent`
  Expected: PASS.

- [ ] **Step 8: Commit.**
  `git commit -m "Count each unfinished write by what it can really add (issue #259)"`

### Task 5: The three commands check for room

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`:
  - `impl AgentRun`, near `check_bounds` (~1370);
  - the `AgentRunError` enum (~12549), its `code()` (~12821) and its `Display` (~12900);
  - the ends of `promote_memory` (~7659), `append_claim` (~7752) and `evaluate_goal` (~7838).
- Test: the `run.rs` test module, and `tests/memory_writes_room.rs`.

**Interfaces:**
- Consumes: `trim_memory_promotions()` (Task 2), and `AgentRun::pending_growth()` and `AgentRun::growth_of()` (Task 4d).
- Delete the `#[cfg_attr(not(test), expect(dead_code, ...))]` attribute on `AgentRun::pending_growth` (Task 4d): once the commands call it, clippy fails until it is gone.
- Produces:
  - `AgentRunError::NoRoom { bytes: usize, maximum: usize }`, with code `"run-state-no-room"`. Its `Display` says the command was not recorded and can be sent again once the run has room. The enum is already `#[non_exhaustive]`.
  - `pub(crate) fn room_measure(&self) -> usize` on `AgentRun`: the materialized size **as if the decision outbox were empty**. That is `materialized_size_bytes()` less the serialized outbox `Vec`'s length, plus 2 for the empty `[]`.
  - `fn check_room(&self) -> AgentRunResult<()>` on `AgentRun`:
    - `bytes = room_measure() + self.pending_growth()`;
    - `maximum = AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`;
    - `Err(NoRoom { bytes, maximum })` when `bytes > maximum`.
  - Each of the three commands ends with:
    `let run = state.run_mut()?; run.loop_state.trim_memory_promotions(); run.check_room()?;`
    It sits after the effect is recorded and any gate is opened, and before `state.updated_at = now`.

- [ ] **Step 1: Write the failing unit tests** in `run.rs`.
  - `the_room_measure_leaves_out_only_the_owed_decision_events`:
    1. Take a run whose outbox holds at least three queued decisions.
    2. Clone it, and empty the clone's outbox through `clear_flushed_decisions` with every owed operation id.
    3. Assert `run.room_measure() == clone.materialized_size_bytes()`, and that it is less than `run.materialized_size_bytes()`.
  - `the_room_check_counts_pending_growth`:
    1. Start from a small run.
    2. Add `Indeterminate` claim-append effects, which the cap of eight doesn't count, until `room_measure() <= maximum < room_measure() + pending_growth()`. Assert the loop reached that state.
    3. Assert `check_room()` is `Err(NoRoom { bytes, maximum })`, with `bytes == room_measure() + pending_growth()`.
    4. Mark every one `Succeeded`, and assert `check_room()` is `Ok`.
    5. Repeat steps 2 to 4 with the run's status set to a terminal one. An ended run is held to the same bound (spec §3).
  - `an_open_evaluation_holds_room_against_writes`:
    1. Take a small run holding one `Pending` goal evaluation.
    2. Add `Succeeded` claim appends, which have no pending growth, until `room_measure() + c <= maximum < room_measure() + c + growth_of(evaluation)`. Here `c` is `growth_of` of the `Pending` claim append added in step 3, computed on a clone first.
    3. Add one `Pending` claim append. `check_room()` is `Err`.
    4. Set the evaluation `Succeeded`, by status only. `check_room()` is `Ok`.

- [ ] **Step 2: Write the failing integration tests** in `tests/memory_writes_room.rs`.
  - `writes_inside_one_turn_are_refused_once_they_leave_no_room`. This is the spec's reproduction:
    1. Get a live run to `AwaitingTools` with its tool in flight.
    2. Loop: apply `large_claim(.., i, 16)`, settle, and resolve it `Succeeded`, until an apply returns `Err`.
    3. That error's `code()` is `"run-state-no-room"`. The stored record is identical before and after the refused apply, revision included.
    4. Answering the tool is `Applied`, and the turn is recorded.
    5. Re-applying the refused command with its same operation id is now `Applied`.

    On today's code no apply is refused, and the tool result is refused `run-state-too-large`.
  - `an_ended_run_refuses_a_write_past_the_bound`:
    1. Use `ended_goal_world`.
    2. Apply `large_claim(.., i, 16)`s, resolving each `Succeeded`, until one is refused `"run-state-no-room"`.
    3. The stored record is identical before and after the refused apply.
    4. Every finished append is still held: their count equals the number accepted.
  - `evaluate_goal_is_refused_when_it_leaves_no_room`:
    1. Pad a live run with small appends, each a 512-byte object value with no evidence, resolved `Succeeded` within one turn, until one is refused `"run-state-no-room"`.
    2. `EvaluateGoal` is then refused `"run-state-no-room"`.

    The test's doc comment states the inequality it relies on: the evaluation's request plus its `growth_of` exceeds a small append plus its `growth_of`, with the values Task 4d measured at ordinary identifiers.

- [ ] **Step 3: Run them.**
  Run: `cargo test -p rakka-agent --lib room && cargo test -p rakka-agent --test memory_writes_room`
  Expected: FAIL. The variant, `room_measure` and `check_room` don't exist. Once they compile but are not wired, the integration tests fail on `run-state-too-large` or on no refusal.

- [ ] **Step 4: Implement** the variant, `code()`, `Display`, `room_measure`, `check_room`, and the three call sites. Update the three handlers' rustdoc to state the room check and its code.

- [ ] **Step 5: Run them again.** Expected: PASS.

- [ ] **Step 6: Falsify each guard, then restore it.**
  - Remove the check from `append_claim`: `writes_inside_one_turn_are_refused_once_they_leave_no_room` fails.
  - Remove it from `evaluate_goal`: `evaluate_goal_is_refused_when_it_leaves_no_room` fails.
  - Make `check_room` use `materialized_size_bytes()`: `the_room_measure_leaves_out_only_the_owed_decision_events` fails, or the outbox test does.
  - Drop the `pending_growth()` term: `the_room_check_counts_pending_growth` and `an_open_evaluation_holds_room_against_writes` fail.
  - Remove the check from `promote_memory`. Add `a_promotion_is_refused_when_it_leaves_no_room`, the promotion twin of the in-turn test, which pads with large appends then promotes, if no existing test fails.

  Record each falsification in the ledger.

- [ ] **Step 7: Run the memory and goal suites.**
  Run: `cargo test -p rakka-agent --test communal_claim_append --test private_memory_promotion --test goal_evaluation --test effect_dispatch --test memory_writes_room`
  Expected: PASS.

- [ ] **Step 8: Commit.**
  `git commit -m "Refuse a memory write or evaluation that would leave no room (issue #259)"`

### Task 6: The interception door holds pending growth back

**Files:**
- Modify: `crates/rakka-agent/src/run.rs`: `coordination_door_headroom` (~1392) and its rustdoc.
- Test: the `run.rs` test module.

**Interfaces:**
- Consumes: `AgentRun::pending_growth()` (Task 4d).
- Produces: `coordination_door_headroom()` becomes:
  `MAX.saturating_sub(AGENT_RUN_DECISION_OUTBOX_MAX_BYTES).saturating_sub(materialized_size_bytes()).saturating_sub(self.pending_growth())`

- [ ] **Step 1: Write the failing test** `the_interception_door_holds_pending_growth_back`.
  - Take a run holding two `Pending` claim appends.
  - Assert `coordination_door_headroom()` equals the formula above.
  - Mark both `Succeeded`. The headroom then rises by exactly the two claim bounds, less the bytes their status change adds. Compute that difference from `materialized_size_bytes()` before and after.

- [ ] **Step 2: Run it.**
  Run: `cargo test -p rakka-agent --lib the_interception_door_holds_pending_growth_back`
  Expected: FAIL (the headroom ignores pending growth).

- [ ] **Step 3: Implement.** The rustdoc names why: a turn's delegations must not spend the room an unfinished write's growth was counted on.

- [ ] **Step 4: Run the test, then the delegation suites.**
  Run: `cargo test -p rakka-agent --lib the_interception_door && cargo test -p rakka-agent --test delegation_dispatch --test delegation_limits --test delegation_record --test fan_in_recovery --test fan_out_fan_in --test workflow_tool`
  Expected: PASS.

- [ ] **Step 5: Commit.**
  `git commit -m "Hold unfinished writes' growth back at the interception door (issue #259)"`

### Task 7: Docs, changelog and the note for applications

**Files:**
- Modify: `docs/rakka-agents.md`: its memory-promotion and claim-append section, and its goal-evaluation section.
- Modify: `docs/rakka-compatibility.md`: a new `Issue #259` entry, directly after the `Issue #264` entry (~1904), in the same style.
- Modify: `CHANGELOG.md`: Unreleased.
- Modify: rustdoc of `AgentRunCollaborationView::claim_appends` (`query.rs` ~709).
- Create (not committed): `/private/tmp/claude-501/s/769390293429/scratchpad/note-259-applications.md`.

- [ ] **Step 1: Write the guide text** in `docs/rakka-agents.md`.
  - When finished memory writes leave a run's record: live runs at each recorded turn; ended runs never.
  - The room check: the reserve, plus what unfinished writes and evaluations can still add; owed decision events are not counted.
  - `run-state-no-room`: refused before it is recorded; send it again later.
  - The receipt list's 16 KiB byte budget, oldest first. A receipt larger than the budget is not kept, but its promotion still succeeds.
  - The 2,048-byte evidence bounds:
    - for claims, a new refusal: such a claim used to be stored, then never returned by any read;
    - for evaluations, at the request and at the built result.

- [ ] **Step 2: Write the compatibility entry**, following the `Issue #264` entry's style.
  - It says what changes, and that no durable field, schema version or record shape is added.
  - It lists the behavior changes:
    - finished writes leave at turn end on live runs;
    - the new code;
    - fewer receipts are kept;
    - the two new evidence refusals, and `evaluation-evidence-artifact-too-large`;
    - a goal evaluation now needs room for its largest result: its record is held to `AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` (16 KiB, `evaluation-record-too-large`), and its growth is counted from it;
    - a checkpoint decision's operation id is capped at `AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES` (1,024, `run-checkpoint-operation-id-too-long`), on every checkpoint;
    - a re-sent effect drops the grants of its earlier generations;
    - each write is counted by what its own spec lets it add, so a default write costs little;
    - a delegation near the limit is refused sooner while writes are unfinished.
  - Mixed builds: an older build accepts commands this one refuses, and keeps the finished writes and receipts this one drops.
  - The principal limit (Global Constraints).
  - **Applications that read finished write records:** on a live run, a record can now leave before it is read, so counting them is not safe. On an ended run, records stay.

- [ ] **Step 3: Write the `CHANGELOG.md` entry** and the `claim_appends` rustdoc. The rustdoc states when a claim append leaves a live run's view.

- [ ] **Step 4: Draft the application note** in the scratchpad file.
  - Keep it generic: no host or deployment names.
  - It covers what changes for an application that re-sends memory writes by reading a run's records, and the new code to classify.
  - It is not posted anywhere.
  - In the same scratchpad, draft one follow-up issue (`followup-259-reserve-gaps.md`), generic and unfiled, for Amendment A5's three gaps (C4, C5 for the reserve, C8).
  - Also add the sentence Task 2 left out: the `AGENT_RUN_MAX_MEMORY_PROMOTIONS` rustdoc names the byte budget `AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES`.

- [ ] **Step 5: Run the doc checks.**
  Run: `cargo test -p rakka-agent --test product_doc_currency && cargo test -p rakka-agent --features otel --test compatibility_currency && RUSTDOCFLAGS="-D warnings" cargo doc -p rakka-agent --no-deps --all-features`
  Expected: every test passes, and the doc build exits 0.

- [ ] **Step 6: Run the full validation.**
  Run: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" scripts/validate.sh > /private/tmp/claude-501/s/769390293429/scratchpad/i259-validate.log 2>&1; echo $?`
  Expected: `0`.

- [ ] **Step 7: Commit.**
  `git commit -m "Document how memory writes leave room in a run's record (issue #259)"`
