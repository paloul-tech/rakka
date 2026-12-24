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
- **The root door's codes and messages are unchanged.** The refactor in Task 2 must not change any code or message the root's own goal-evaluation door returns today.
- **The shared decision core mutates before it can fail** (`goal.decide`, then `check_bounds(0)` in `apply_goal_decision`). Every new caller runs it on a scratch copy. Scratch copies of `AgentTaskState` on these paths are boxed (`Box<AgentTaskState>`), per the #162 stack rule.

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
5. **The root door's refusal leaves nothing behind.** A refused decision at the root's own door must leave the stored record exactly as it was before the report, including the gate and the goal.
6. **A verdict that fails to decode.** The root must still settle the epoch from the rest of the payload (Task 2's decode fallback). Only a payload whose verdict-free part fails to decode is refused.
7. **The epoch task's room.**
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
  - The unit-test `AgentEpochResult` literal at `:18287`. New unit tests go in `mod epoch_result_tests` (`:18156`), so the `-- epoch` filter matches them. Build their records by mutating `assigned_to_support()` (`:18555`), as `idle_control_root` (`:18900`) does.
  - The rustdoc this change makes false: `AgentEpochResult`'s "never by itself terminates the continuous goal" (`:7703-7704`), the "only one that can make a criteria decision" on `apply_goal_evaluation` (`:8836-8837`), and the "only ingress" on `record_goal_decision` (`:10276`). Task 2 corrects the last two, once the root decides from an epoch's verdict.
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
- **The model script.** Use the ordered `ScriptedDispatcher::new().with_turn(…)` script, as `decided_continuous_root.rs::fixture` does, with `.with_goal_evaluation_executor(…)` added. Do **not** use `goal_evaluation.rs::fixture_under`: its `with_turn_for(1, …)` answers every run's first turn (`testkit.rs:2033-2040`), including the root run's failing tool call. Unscripted turns are empty (`testkit.rs:2041-2045`), so script a proposing turn for every epoch that must end `Completed`.
- **Holding an epoch live.** Hold the epoch as `ended_goal_epoch_result.rs::a_goal_with_an_epoch_running` (`:75-112`) does: admit it and settle until its run exists with its first model call unanswered. Then apply `EvaluateGoal` with `fx.run_at(&epoch_run)`, answer the evaluation effect, and only then `fx.pump_epoch`. `pump_epoch` drives the run to its end (`common/mod.rs:1894-1936`).
- **Evaluation helpers.** Copy `goal_evaluation.rs`'s `ScriptedEvaluator`, `evaluation_effect` and `answer_evaluation`, generalised to take an `&AgentRunScope`. The scripted evaluator answers from a queue of outcomes, so one test can script `NotSatisfied`, then `Satisfied`.
- **The goal.** The root's goal spec is `goal_spec_with_evaluator()` (evaluator `ticket-evaluator`, required evidence `artifact`). The request is `goal_evaluation_request(current criteria revision)`, with `goal` set to the root's goal id.
- **Records.** `AgentGoalEvaluationRecord` has a private field (`evaluation.rs:463-464`). Take a record from a run's cell, or build one with `AgentGoalEvaluationRecord::new` (`:499`).
- **Sizing.** Use the stored-record surgery in `stranded_epoch_result.rs` (`pad_root_to` `:379`, `write_input` `:390`, `size_change_across` `:409`, `past_the_line_after` `:424`), generalised to any task scope and applied after admission. A creation-time input cannot get near the line: creation keeps the 6 KiB reserve and inline input caps at 8 KiB. For a large verdict, use `evidence_reference_bounds.rs`'s `ArtifactEvaluator` (`:216`) and `evidence_items` (`:61`). Print the measured sizes in each sizing assertion's message.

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
  - The epoch run commits an evaluation whose report is held back (an `ExchangeFault` on the courier), and the epoch then ends.
  - Release the report. Assert the run's cell records `task-goal-evaluation-forged` and `epoch_verdict` stays `None`.
  - If the courier cannot hold it, hand the epoch task a `GoalEvaluation` envelope from its generation-one run with a fresh operation id. Assert the reply's code and that `epoch_verdict` is unchanged, and ledger the substitution as a ruling.
- `an_epoch_with_no_room_refuses_the_verdict`:
  - After admission, pad the epoch task's stored record (the surgery under Sizing) until a record with large evidence does not fit under `AGENT_TASK_MATERIALIZED_MAX_BYTES - AGENT_TASK_STATE_GROWTH_RESERVE_BYTES`.
  - Assert the run's cell refusal is `Some("task-state-too-large")` and `epoch_verdict` is `None`.
  - After `pump_epoch`, assert the epoch is `Completed`.
- `an_epoch_of_a_root_with_no_goal_record_keeps_the_verdict`:
  - A continuous root with a goal binding and no goal spec (`continuous_control_creation_command`, `common/mod.rs:593`), the continuous example's shape.
  - Its epoch run's report is now accepted and kept, where today it is refused `task-goal-not-coordinated`.
  - This pins a deliberate change. Task 2 adds the root's side: ` verdict-refused task-goal-not-coordinated`.
- `records_with_no_verdict_keep_their_bytes`, the #139 golden-bytes recipe:
  - **Before changing any code**, at the branch head (docs-only commits on main `1fa0f7ae`, so the code is main's), capture as literals:
    - the JSON of an `AgentEpochResult` with fixed values;
    - the stored JSON of an epoch task (`InProgress`, after admission);
    - the stored JSON of a continuous root with an epoch out.
  - Put them in `tests/epoch_verdict_bytes_before.json` (or three literals), with a comment saying they must never be edited.
  - The test rebuilds the same values on the changed code and asserts byte equality. It also asserts that a JSON epoch result without the key decodes with `verdict == None`.

In `task.rs` unit tests, in `mod epoch_result_tests`:
- `an_ended_epoch_keeps_no_verdict`: a hand-built epoch record (`wake` set, no goal state), terminal, whose assignment still names the sending run. `apply_goal_evaluation` refuses `task-terminal` and leaves `epoch_verdict` `None`.
- `a_delegated_child_still_refuses_a_verdict`: a record with the goal binding, no wake, no goal state. The refusal is `task-goal-not-coordinated`.
- `an_ended_epochs_result_carries_its_kept_verdict`: a terminal epoch record with a closed ledger and `epoch_verdict` set. The envelope `owed_epoch_result` returns decodes to an `AgentEpochResult` whose `verdict` equals the kept record.

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --test epoch_goal_verdict` and `cargo test -p rakka-agent --lib -- epoch`.
Expected: compile errors on `epoch_verdict` and `verdict`. Once the fields exist (as `None` everywhere):
- These fail on their assertions:
  - the kept-verdict tests see the refusal `task-goal-not-coordinated`;
  - the no-room test sees `task-goal-not-coordinated`, not `task-state-too-large`;
  - the no-goal-record test sees `task-goal-not-coordinated`;
  - the carried-verdict unit test sees `verdict == None`;
  - the terminal unit test sees `task-goal-not-coordinated`.
- These pass at once, because they pin today's behaviour: the ended-epoch test, the delegated-child unit test, and the bytes test.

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

Run: `cargo test -p rakka-agent --test epoch_goal_verdict`, `cargo test -p rakka-agent --lib -- epoch`, `cargo test -p rakka-agent`, then `cargo check -p rakka-example-continuous-goal-acceptance --all-targets`.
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
  - `struct VerdictRefusal { code: String, message: String }`, private. It has `From<AgentTaskError>` and `From<AgentGoalEvaluationError>`, which take each error's `code()` and `to_string()`, and a constructor for a literal code and message.
  - `fn decide_from_evaluation(state: &mut AgentTaskState, record: &AgentGoalEvaluationRecord, operation_id: &AgentOperationId, now: AgentTimestampMillis) -> Result<(), VerdictRefusal>`.
    - It runs the goal-identity check: a mismatch refuses `task-goal-evaluation-forged`, with the message the root door uses today.
    - It maps outcome to reason, calls `to_evaluation_ref()`, and calls `apply_goal_decision` at the current status revision.
    - It mutates before it can fail, so callers pass a scratch copy.
  - `apply_goal_evaluation` keeps its sender and goal-identity fences where they are, ahead of Task 1's epoch branch. Its root path then calls `decide_from_evaluation` and maps a refusal to `refuse(state, &refusal.code, refusal.message)`, so codes and messages are unchanged. The root path runs `decide_from_evaluation` on a boxed scratch copy and commits it only on success ("Found alongside" at the end; owner folded it in).
  - `fn try_epoch_verdict(state: &AgentTaskState, wake: &AgentWakeId, record: &AgentGoalEvaluationRecord, operation_id: &AgentOperationId, now: AgentTimestampMillis) -> Result<Box<AgentTaskState>, VerdictRefusal>`.
    - It clones `state` into a box and returns the decided copy.
    - When `task.escrow.child(&epoch_escrow_child(wake)?)` is `None`, it refuses `escrow-child-unknown` (`AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN`). An `epoch_escrow_child` error converts through `From<AgentTaskError>`.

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
  - `goal_spec_with_stagnation(2, Terminate)` with the evaluator set. The repeated-result threshold has a minimum of 2 (`goal.rs:783-790`).
  - Two epochs propose identical results, and the second carries the verdict.
  - Assert the goal is `Satisfied`, not `Failed`.
- `the_last_verdict_of_an_epoch_decides`: `NotSatisfied` then `Satisfied` from one epoch. The goal is `Satisfied`.
- `a_verdict_that_crowds_out_the_result_still_decides`:
  - Pad the epoch task (Sizing) so that the epoch plus a large verdict fits under the reserve line, but adding the epoch's proposed result (near the 8 KiB inline cap) goes over 32 KiB.
  - Assert the epoch is `Failed` and the goal is `Satisfied`.
- `a_verdict_the_full_root_cannot_hold_is_refused_and_the_epoch_settles`:
  - Pad the root's stored record after admission (Sizing) so that the decision's `check_bounds(0)` fails on a large verdict, while the settlement, which only shrinks the record, still fits.
  - Assert the goal is `Active` and the detail ends with ` verdict-refused task-state-too-large`.
  - Assert the epoch's escrow is returned and the reply is accepted.
- `a_verdict_that_fails_to_decode_is_refused_and_the_epoch_settles`:
  - Hand the root an `EpochResult` whose payload JSON carries a `verdict` object that fails `AgentGoalEvaluationRecord`'s validation (for example an over-long `reason_code`) for an epoch it admitted.
  - Assert the reply is accepted, the goal is `Active`, the epoch's escrow is returned, and the detail ends with ` verdict-refused <the decode code>`. Pin the exact code the decode returns.
- `the_root_of_an_epoch_with_no_goal_record_refuses_the_verdict`: Task 1's no-goal-record world run to the epoch's end. The detail ends with ` verdict-refused task-goal-not-coordinated`.
- `a_root_door_decision_that_does_not_fit_leaves_the_goal_undecided` ("Found alongside"):
  - A finite agent-owned root with `goal_spec_with_evaluator()`, padded past the line after creation (Sizing).
  - Its own run evaluates with large evidence (`ArtifactEvaluator`).
  - Assert the goal is still `Active` and the stored record is within `AGENT_TASK_MATERIALIZED_MAX_BYTES`.
  - Assert the run's cell records `task-state-too-large`.
- `a_verdict_from_an_epoch_the_root_never_admitted_is_refused`:
  - Hand the root (as `epoch_ownership.rs::hand_the_root` does) an `AgentEpochResult` for a wake it never admitted, with a `verdict` built from a real record.
  - Assert the reply is accepted, the goal is `Active`, and the detail ends with ` verdict-refused escrow-child-unknown`.

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --test epoch_goal_verdict`.
Expected:
- The deciding tests fail on the goal status (`Active` where `Satisfied` or `Unsatisfied` is expected). The stagnation test sees `Failed`.
- The refused-verdict tests fail on the missing ` verdict-refused` suffix.
- The decode test sees the result refused.
- The root-door test sees the goal stored `Satisfied` and over its bound.
- Task 1's tests still pass.

- [ ] **Step 3: Implement**

In `apply_epoch_result`, the payload decode first:

- Decode into `AgentEpochResult`.
- On failure, decode into a private twin with the same five fields and no `verdict` (serde ignores the unknown key). On success, carry the first decode's code as the verdict's refusal.
- Only when the twin fails too is the result refused, as today.

Then, after the forgery fence, replace the single `settle_epoch_end` call on `scratch`:

```text
detail = "{label} {wake}"
decided = decode_refusal.map(Err)
          .or(result.verdict.map(|record| try_epoch_verdict(state, wake, record, op, now)))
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
- Correct the rustdoc listed under Task 1's Files, at `:7703-7704`, `:8836-8837` and `:10276`: an epoch's verdict is a second way in.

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
  - A `Creation` exchange envelope carrying the refused creation, accepted at the task, as `tests/task_entity.rs:691-733` builds one.
  - Assert the refusal code is `task-goal-evaluator-without-run`, and that no task is created (the refusal itself is held in the journal).

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --test evaluator_without_run`.
Expected: the three refusal tests (two commands, one exchange) fail because the creation is applied. The three "is created" tests pass. The tests compare code strings, so they compile before the variant exists.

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
- Modify: `CHANGELOG.md`:
  - `### Added`: the public variant `AgentTaskError::GoalEvaluatorWithoutRun` and the two public fields. Precedent: #238 listed its variant there.
  - Top of `### Fixed`: a **Behaviour change, `rakka-agent`** (issue #293) entry. It covers:
  - epoch verdicts now decide, including after the root ended;
  - the new creation refusal and its code;
  - the refused-verdict history detail;
  - the source change: an `AgentEpochResult` literal needs `verdict: None`;
  - an epoch of a root with no goal record now has its run's report accepted, and the root's history row shows the refusal;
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

Run, with `W` the plan's workspace (`.superpowers/sdd/2026-12-23-epoch-verdicts-decide-goals`):
- `scripts/validate.sh > "$W/validate.log" 2>&1; echo $? > "$W/validate.exit"` under 1.100.1;
- `scripts/package-check.sh > "$W/package.log" 2>&1; echo $? > "$W/package.exit"`;
- the MSRV check CI runs (`.github/workflows/ci.yml:75`, toolchain 1.88.0), when that toolchain is installed: `cargo +1.88.0 check -p rakka-agent --all-targets --all-features`.

Expected:
- `package.exit` is 0, and so is the MSRV check;
- exit 0;
- the only warnings are the existing manifest and unused-dependency ones;
- `cargo doc` adds no rustdoc warning (check the log for `warning: unresolved link` and similar).

## Found alongside (folded in by the owner, 2026-12-23)

The plan review found a pre-existing defect in the root's own door, not caused by this change. `apply_goal_evaluation` runs `apply_goal_decision` on the host's working state (`task.rs:8927-8944`). A decision that fails its `check_bounds(0)` has already run `decide` and `retire_by_policy`, and the host persists that mutated state with a refused reply (`choreography.rs:2246-2303`). A root near its size line whose evaluator returns large evidence would be stored decided and over its bound, while its run is told `task-state-too-large`. The command path is transactional (`tests/goal_contract.rs:296-335`). This is read from the code and not yet reproduced.

The owner folded it into this branch: Task 2 first adds `a_root_door_decision_that_does_not_fit_leaves_the_goal_undecided` (the root pads past the line via Sizing, its own run evaluates with large evidence; assert the goal is still `Active`, the gate is not retired, the stored record is within its bound, and the run's cell records `task-state-too-large`). It is RED on today's code. Then the root path calls `decide_from_evaluation` on a boxed scratch copy and commits it only on success.

