# An epoch's verdict decides its continuous goal — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** When a continuous goal names an evaluator, an epoch run's verdict decides that goal. An evaluator on a person-owned root that will never have a run is refused at creation (issue #293).

**Architecture:**

- The epoch task keeps its run's goal-evaluation record while it is open, in a new optional `AgentTask::epoch_verdict`.
- The epoch's existing result exchange carries the record in a new optional `AgentEpochResult::verdict`.
- The root tries the verdict through the same decision core its own door uses, before `settle_epoch_end`. A verdict never causes the result to be refused.
- `create_task` refuses `task-goal-evaluator-without-run`.
- No exchange kind, history kind or run change.

**Tech Stack:** Rust 1.88 (CI on stable 1.100.1), `crates/rakka-agent`, serde JSON payloads, tokio tests.

**Spec:** `docs/superpowers/specs/2026-12-23-epoch-verdicts-decide-goals-design.md`, approved by the owner on 2026-12-23. Owner rulings: options 2 and 3; an epoch's verdict still decides a goal whose root has already ended.

## Global Constraints

- New error code `task-goal-evaluator-without-run`, from a new variant `AgentTaskError::GoalEvaluatorWithoutRun { evaluator: AgentPolicyRef }`. `AgentTaskError` is `#[non_exhaustive]`. Error codes are stable.
- Both new fields carry `#[serde(default, skip_serializing_if = "Option::is_none")]` and the type `Option<Box<crate::evaluation::AgentGoalEvaluationRecord>>`.
- No new `AgentExchangeKind`, no new `AgentTaskHistoryKind`. No change to `src/run.rs`.
- Refused-verdict history detail: the `EpochSettled` row's existing detail `"{label} {wake}"` gains the suffix ` verdict-refused {code}`, where `{code}` is the refusing `AgentTaskError::code()`. A result with no verdict, or one that decided, keeps today's detail exactly.
- The only verdict-holder is a task with `wake.is_some()` and `goal_state.is_none()`. A task with the goal binding and no wake (a delegated child) still refuses `task-goal-not-coordinated`.
- Workspace lints: every public item documented; `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`; `cargo fmt --all -- --check`.
- Toolchain for validation: `T=$(rustup run 1.100.1 rustc --print sysroot); env PATH="$T/bin:$PATH" …`. Run `scripts/validate.sh` redirected to a file with `$?` captured, never piped into `tail`.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **No refusal from a verdict.** Every error path in the new root code must fall back to the undecided settlement. Only a settlement that would refuse with no verdict may refuse the result. A refused epoch result is never re-sent, so a refusal loses the epoch's budget report for good.
2. **The payload of an initiated epoch result must never change.** A verdict is kept only while the epoch task is open, and `owed_epoch_result` builds only for a terminal task. Check that no path writes `epoch_verdict` on a terminal task, including the journal's replay of an old report after the task ended.
3. **Ordering inside `settle_live_epoch_end` with a decided goal.**
   - The release promotes nothing.
   - Stagnation takes no action (`stagnation_allowed` is false).
   - The failure streak still counts.
   - The #273 end comes on the next settle pass.
   - On an ended root (`settle_ended_epoch_end`), the decision records only the goal's outcome.
4. **Mixed builds.**
   - An earlier root decodes the result and ignores `verdict`.
   - An earlier build rewriting an epoch task drops `epoch_verdict`.
   - A record or result with no verdict encodes with no new key.
5. **The epoch task's room.**
   - A kept verdict leaves the growth reserve.
   - A replaced verdict is measured after replacement.
   - A refusal for room stores nothing.

---

### Task 1: The epoch keeps its run's verdict, and its result carries it

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - `AgentTask` (`:4251`): add `epoch_verdict` beside `wake`.
  - `create_task`'s literal (`:5698`): `epoch_verdict: None`.
  - `AgentEpochResult` (`:7710`): add `verdict`.
  - `owed_epoch_result` (`:7732`): fill it.
  - `apply_goal_evaluation` (`:8846`): the epoch branch.
  - The unit-test literals at `:18287` and in `idle_control_root` (`:18900`).
- Modify: every `AgentEpochResult { … }` literal, which adds `verdict: None`:
  - `tests/` `cancel_closes_the_wake_gate.rs:842`, `operational_query.rs:1114`, `epoch_lifecycle.rs:428,522`, `agent_terminate.rs:3390`, `agent_metrics.rs:177,209`, `goal_lifecycle.rs:63`, `wake_wait_segments.rs:159`, `stranded_epoch_result.rs:219`, `epoch_ownership.rs:143`, `goal_stagnation.rs:120`, `ended_goal_epoch_result.rs:209`, `goal_contract.rs:706`;
  - `examples/continuous-goal-acceptance/src/flow.rs:53`.
- Create: `crates/rakka-agent/tests/epoch_goal_verdict.rs`.
- Test (unit): `#[cfg(test)]` module in `task.rs`.

**Interfaces:**
- Produces:
  - `pub epoch_verdict: Option<Box<AgentGoalEvaluationRecord>>` on `AgentTask`.
  - `pub verdict: Option<Box<AgentGoalEvaluationRecord>>` on `AgentEpochResult`.
  - `fn is_epoch(task: &AgentTask) -> bool`, which is `task.wake.is_some() && task.goal_state.is_none()`.

**Test fixture for `epoch_goal_verdict.rs`** (shared by Tasks 1 and 2):
- Combine the patterns of `decided_continuous_root.rs` (an agent-owned continuous root, `fail_own_run`, `deliver_wake`, `epoch_scopes_for`, `fx.pump_epoch`) and `goal_evaluation.rs` (`ScriptedEvaluator`, `fixture_under`, `answer_evaluation`, `evaluation_effect`), generalised to take an `&AgentRunScope`.
- The root's goal spec is `goal_spec_with_evaluator()` (evaluator `ticket-evaluator`, required evidence `artifact`).
- The epoch's first model turn is a text turn, so its run is live when `EvaluateGoal` is applied with `fx.run_at(&epoch_run)`.
- The request is `goal_evaluation_request(current criteria revision)`, with `goal` set to the root's goal id.
- The scripted evaluator answers from a queue of outcomes, so one test can script `NotSatisfied`, then `Satisfied`.

- [ ] **Step 1: Write the failing tests**

In `tests/epoch_goal_verdict.rs`:
- `an_epochs_run_verdict_is_kept_by_its_task`:
  - The root's own run fails before it evaluates.
  - One epoch is admitted, and its run evaluates `Satisfied` while the epoch task is `InProgress`.
  - Assert the epoch run's evaluation cell settled with no refusal (`reported`, refusal `None`).
  - Assert the epoch task's `epoch_verdict` is `Some` with outcome `Satisfied` and the root's goal id.
  - Assert the root's goal is still `AgentGoalStatus::Active`.
- `a_later_verdict_from_the_same_epoch_replaces_the_earlier`: the same epoch run evaluates `NotSatisfied`, then `Satisfied`. Assert `epoch_verdict`'s outcome is `Satisfied`.
- `a_report_to_an_ended_epoch_is_refused_as_forged`:
  - After the epoch has ended (`pump_epoch`), hand the epoch task a `GoalEvaluation` envelope from its generation-one run with a fresh operation id.
  - Assert the refusal code is `task-goal-evaluation-forged` and `epoch_verdict` is unchanged.
- `an_epoch_with_no_room_refuses_the_verdict`:
  - The epoch definition is made large enough that the record does not fit under `AGENT_TASK_MATERIALIZED_MAX_BYTES - AGENT_TASK_STATE_GROWTH_RESERVE_BYTES`. Size it in the test, and print the measured sizes in the assertion message.
  - Assert the run's cell refusal is `Some("task-state-too-large")` and `epoch_verdict` is `None`.
  - After `pump_epoch`, assert the epoch is `Completed`.
- `a_record_with_no_verdict_encodes_with_no_new_key`:
  - `serde_json::to_value` of an `AgentEpochResult` with `verdict: None` has no `"verdict"` key.
  - A JSON epoch result without the key decodes with `verdict == None`.
  - The stored root task's JSON has no `"epoch_verdict"` key.

In `task.rs` unit tests:
- `an_ended_epoch_keeps_no_verdict`: a hand-built epoch record (`wake` set, no goal state), terminal, whose assignment still names the sending run. `apply_goal_evaluation` refuses `task-terminal` and leaves `epoch_verdict` `None`.
- `a_delegated_child_still_refuses_a_verdict`: a record with the goal binding, no wake, no goal state. The refusal is `task-goal-not-coordinated`.
- `an_ended_epochs_result_carries_its_kept_verdict`: a terminal epoch record with a closed ledger and `epoch_verdict` set. The envelope `owed_epoch_result` returns decodes to an `AgentEpochResult` whose `verdict` equals the kept record.

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --test epoch_goal_verdict` and `cargo test -p rakka-agent --lib -- epoch`.
Expected: compile errors on `epoch_verdict` and `verdict`. Once they compile with the fields added as `None` everywhere, each test fails on its assertion. The kept-verdict test sees the refusal `task-goal-not-coordinated`; the no-room test sees no refusal code.

- [ ] **Step 3: Implement**

- Add the two fields (Global Constraints), and `verdict: None` in every literal listed under Files.
- `owed_epoch_result` sets `verdict: task.epoch_verdict.clone()`.
- In `apply_goal_evaluation`, after the goal-identity fence and before the reason is computed, an epoch task does the following instead of deciding:
  - It refuses `AgentTaskError::Terminal { status }.code()` when `task.status.is_terminal()`.
  - It replaces `epoch_verdict` with the record.
  - It checks `task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)`. On error it restores the previous value and refuses with that error's code.
  - It sets `state.updated_at = now` and replies accepted with the outcome payload holding `None::<AgentGoalOutcome>`.
  - It records no history row.
- Doc comments: the field docs say when it is set and that earlier records load without it. `apply_goal_evaluation`'s doc names the epoch case.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rakka-agent --test epoch_goal_verdict`, `cargo test -p rakka-agent --lib -- epoch`, then `cargo test -p rakka-agent`.
Expected: all pass. Every pre-existing test is unchanged in outcome; the literal edits only add `verdict: None`.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent examples/continuous-goal-acceptance
git commit -m "An epoch keeps its run's verdict and its result carries it (issue #293)"
```

### Task 2: The root decides from an epoch's verdict

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - `apply_goal_evaluation` (`:8846`): its decision tail moves into a shared function.
  - `apply_epoch_result` (`:8745`).
- Test: `crates/rakka-agent/tests/epoch_goal_verdict.rs`.

**Interfaces:**
- Consumes: Task 1's `AgentEpochResult::verdict`, `AgentTask::epoch_verdict`, and `is_epoch`.
- Produces:
  - `fn decide_from_evaluation(state: &mut AgentTaskState, record: &AgentGoalEvaluationRecord, operation_id: &AgentOperationId, now: AgentTimestampMillis) -> AgentTaskResult<()>`. It runs the goal-identity check (mismatch → `task-goal-evaluation-forged`), maps outcome to reason, calls `to_evaluation_ref()`, and calls `apply_goal_decision` at the current status revision. `apply_goal_evaluation`'s root path calls it, with unchanged behaviour.
  - `fn try_epoch_verdict(state: &AgentTaskState, wake: &AgentWakeId, record: &AgentGoalEvaluationRecord, operation_id: &AgentOperationId, now: AgentTimestampMillis) -> Result<AgentTaskState, String>`. It returns the decided copy, or the refusal code. When `task.escrow.child(&epoch_escrow_child(wake)?)` is `None` it refuses `escrow-child-unknown` (`AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN`).

- [ ] **Step 1: Write the failing tests** (in `tests/epoch_goal_verdict.rs`)

- `an_epochs_satisfied_verdict_decides_a_root_whose_own_run_failed`, case (a):
  - Two wakes, the second coalesced behind the first.
  - The first epoch evaluates `Satisfied`, then `pump_epoch`.
  - Assert the goal is `Satisfied` with terminal decision reason `CriteriaSatisfied`.
  - Assert no epoch exists for the coalesced wake.
  - After `settle_root`, the root is `Cancelled` with terminal reason `CancellationRequested { reason: "goal-criteria-satisfied" }` (copy `assert_ended_for(…, CriteriaSatisfied, Satisfied)` from `decided_continuous_root.rs`), and `outstanding_escrow == 0`.
- `an_epochs_verdict_decides_a_human_owned_continuous_root`, case (b):
  - Root from `continuous_goal_control_creation_command(continuous_goal_mode_with_epoch(policy, Some(epoch)), goal_spec_draft(goal_spec_with_evaluator(), true))`.
  - The epoch evaluates `Satisfied` and ends.
  - Assert the goal is `Satisfied` and the root is not terminal.
  - Assert a `SubmitHumanResult` then completes the root (`Completed`).
- `an_epochs_verdict_decides_a_goal_whose_root_has_ended`, case 2b:
  - The human-owned root's person submits while the epoch is out, so the root is `Completed` with its goal `Active`.
  - The epoch then evaluates `Satisfied` and ends.
  - Assert the goal is `Satisfied`, the root is still `Completed`, and `outstanding_escrow == 0`.
- `an_epochs_not_satisfied_verdict_ends_the_goal_unsatisfied`: goal `Unsatisfied`, reason `CriteriaNotMet`.
- `a_stale_epoch_verdict_is_refused_and_the_epoch_still_settles`:
  - Between the evaluation and the epoch's end, `ReviseGoalCriteria`.
  - Assert the goal is `Active`.
  - Assert the last `EpochSettled` detail ends with ` verdict-refused goal-evaluation-stale`.
  - Assert the epoch's escrow is returned, and a coalesced wake's epoch is admitted.
- `a_verdict_and_a_stagnation_trip_in_one_result_decide_satisfied`:
  - `goal_spec_with_stagnation` merged with the evaluator.
  - The repeated-result threshold is set so this epoch's result trips `Terminate`.
  - Assert the goal is `Satisfied`, not `Failed`.
- `the_last_verdict_of_an_epoch_decides`: `NotSatisfied` then `Satisfied` from one epoch. The goal is `Satisfied`.
- `a_verdict_that_crowds_out_the_result_still_decides`:
  - The epoch's verdict leaves no room for its result.
  - Assert the epoch is `Failed` and the goal is `Satisfied`.
  - Size it in the test and print the sizes.
- `a_verdict_the_full_root_cannot_hold_is_refused_and_the_epoch_settles`:
  - The root's input is large enough that the decision's `check_bounds(0)` fails.
  - Assert the goal is `Active` and the detail ends with ` verdict-refused task-state-too-large`.
  - Assert the epoch's escrow is returned and the reply is accepted.
- `a_verdict_from_an_epoch_the_root_never_admitted_is_refused`:
  - Hand the root (as `epoch_ownership.rs::hand_the_root` does) an `AgentEpochResult` for a wake it never admitted, with a `verdict` built from a real record.
  - Assert the reply is accepted, the goal is `Active`, and the detail ends with ` verdict-refused escrow-child-unknown`.

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --test epoch_goal_verdict`.
Expected:
- The new tests fail on the goal status (`Active` where `Satisfied` or `Unsatisfied` is expected).
- The refused-verdict tests fail on the missing ` verdict-refused` suffix.
- Task 1's tests still pass.

- [ ] **Step 3: Implement**

In `apply_epoch_result`, after the forgery fence, replacing the single `settle_epoch_end` call on `scratch`:

```text
detail = "{label} {wake}"
decided = result.verdict.map(|record| try_epoch_verdict(state, wake, record, op, now))
match decided:
  Some(Ok(decided_state)) => settle on decided_state with detail;
                             on Err(e): fall back below with code e.code()
  Some(Err(code))         => fall back below with code
  None                    => settle on a clone of state with detail (today's path)
fall back: settle on a clone of state with detail + " verdict-refused {code}"
commit whichever settlement succeeded; refuse only when the undecided settlement refuses
```

- `try_epoch_verdict` works on its own clone.
- The verdict is tried before `settle_epoch_end` chooses its live or ended path, so an ended root takes it too.
- Comment the fallback after a decided settlement fails: a settlement only shrinks the record, so this is defence, and Review Focus 1 holds it.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rakka-agent --test epoch_goal_verdict`, then `cargo test -p rakka-agent`.
Expected: all pass, including every `goal_evaluation`, `decided_continuous_root`, `goal_stagnation`, `epoch_lifecycle` and `stranded_epoch_result` test unchanged.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent
git commit -m "The root decides its goal from an epoch's verdict (issue #293)"
```

### Task 3: Creation refuses an evaluator no run can reach

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - `create_task`, after the #238 check (`:5551-5560`).
  - `AgentTaskError` (`:17120`): variant, `code()` arm, `Display` arm.
- Create: `crates/rakka-agent/tests/evaluator_without_run.rs`.

**Interfaces:**
- Produces: `AgentTaskError::GoalEvaluatorWithoutRun { evaluator: AgentPolicyRef }` → `"task-goal-evaluator-without-run"`.

- [ ] **Step 1: Write the failing tests** (in `tests/evaluator_without_run.rs`)

- `a_human_owned_finite_root_with_an_evaluator_is_refused`:
  - Human-owned definition, finite mode, `goal_spec_with_evaluator()`.
  - Assert the code is `task-goal-evaluator-without-run` and nothing is stored.
- `a_human_owned_finite_root_without_an_evaluator_is_created`: `goal_spec()`. Applied.
- `a_human_owned_continuous_root_with_an_epoch_and_an_evaluator_is_created`: applied.
- `a_human_owned_continuous_root_with_no_epoch_and_an_evaluator_is_refused`: `continuous_goal_mode_with_epoch(policy, None)`. The new code.
- `an_agent_owned_finite_root_with_an_evaluator_is_created`: applied.
- `a_creation_exchange_without_provenance_is_refused_the_same`:
  - A `Creation` exchange envelope carrying the refused creation, accepted at the task.
  - Assert the refusal code is `task-goal-evaluator-without-run`.

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --test evaluator_without_run`.
Expected: the two refusal tests (and the exchange one) fail because the creation is applied. Once the variant exists they compile; until then they fail on the code assertion. The three "is created" tests pass.

- [ ] **Step 3: Implement**

Refuse when all of these hold:
- `!creation.definition.is_agent_owned()`;
- the goal spec draft's evaluator is `Some`;
- the mode is `Finite`, or `continuous().and_then(|c| c.epoch.as_deref())` is `None`.

The `Display` text names the evaluator and says a human-owned root with no epochs never has a run to evaluate it.

- [ ] **Step 4: Run tests to verify they pass**

Run: `cargo test -p rakka-agent --test evaluator_without_run`, then `cargo test -p rakka-agent`.
Expected: all pass. `delegation_limits.rs` still sees `task-delegation-provenance-invalid` for a provenance-carrying creation with a goal spec.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent
git commit -m "Creation refuses an evaluator no run can reach (issue #293)"
```

### Task 4: Docs and validation

**Files:**
- Modify: `CHANGELOG.md`, top of `### Fixed`: a **Behaviour change, `rakka-agent`** (issue #293) entry. It covers:
  - epoch verdicts now decide, including after the root ended;
  - the new creation refusal and its code;
  - the refused-verdict history detail;
  - the source change: an `AgentEpochResult` literal needs `verdict: None`;
  - mixed builds;
  - the residual.
- Modify: `docs/rakka-agents.md`, "Goals: finite and continuous" (`:1077` onward), near the evaluator paragraph and the #273 paragraph. Who can decide a continuous goal under an evaluator; the ended-root case; the creation refusal; the residual.
- Modify: `docs/rakka-compatibility.md`:
  - A standalone issue #293 entry: Before / Now / Mixed builds / Residual.
  - The "A verdict that lands late" bullet (`:795`) gains one sentence: it covers a root's own run, and an epoch's verdict is covered by the #293 entry.
- Modify: `docs/plans/rakka-agent/spec.md` 8.3: one sentence saying that under a configured evaluator the verdict may come from the root's assigned run or, for a continuous goal, from an epoch's run, carried on the epoch's result.

- [ ] **Step 1: Write the docs**, then run the doc hygiene tests.

Run: `cargo test -p rakka-testkit --test repository_hygiene`.
Expected: PASS.

- [ ] **Step 2: Commit**

```bash
git add CHANGELOG.md docs/rakka-agents.md docs/rakka-compatibility.md docs/plans/rakka-agent/spec.md
git commit -m "Docs: an epoch's verdict decides its continuous goal (issue #293)"
```

- [ ] **Step 3: Validate**

Run: `scripts/validate.sh > "$W/validate.log" 2>&1; echo $? > "$W/validate.exit"` under 1.100.1.
Expected:
- exit 0;
- the only warnings are the existing manifest and unused-dependency ones;
- `cargo doc` adds no rustdoc warning (check the log for `warning: unresolved link` and similar).
