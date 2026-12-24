# An epoch's verdict decides its continuous goal (issue #293)

## Intent

When a goal names an evaluator (`spec.evaluator`), only that evaluator's verdict can decide it `Satisfied` (`CriteriaSatisfied`) or `Unsatisfied` (`CriteriaNotMet`). Today the verdict has one way in: a goal-evaluation report from the run the root task's assignment names (`apply_goal_evaluation`, `task.rs`). `RecordGoalDecision` refuses a criteria decision under an evaluator (`task-goal-decision-unattested`).

Two kinds of root never have such a run, so their goal can never be decided on its criteria:

- **(a)** an agent-owned continuous root whose own run has ended. The root keeps its ended run (`ended_run.rs`) and keeps admitting epochs.
- **(b)** a human-owned root, finite or continuous. It never holds an assignment. The continuous-goal example's root is human-owned, so this is the normal shape of a continuous goal.

Meanwhile an epoch's run can run the evaluator, and its verdict is thrown away. The epoch run reports to its own epoch task. That task carries the goal binding but no goal record, so the report is refused `task-goal-not-coordinated`, and the root goes on paying for epochs.

The owner picked two of the issue's options:

- **Option 2: an epoch's verdict counts for its root's goal.**
- **Option 3: creation refuses an evaluator on a human-owned root that no run can ever evaluate.**

## Goals

- An epoch run's goal evaluation decides the root's goal, through the same decision core and the same contract fences the root's own door uses: criteria revision, evaluator identity, required evidence, terminality.
- This works for an agent-owned continuous root whose own run has ended, and for a human-owned continuous root.
- A human-owned root whose goal names an evaluator, and which will never have a run, is refused when it is created, directly or by delegation. The refusal comes with a stable code.
- A verdict the root turns down is visible on the root.
- Nothing stored changes shape for a record that has no verdict. Every new field is optional and left out when empty, so old records stay readable.

## Non-goals

- A verdict from a delegated child task. Such a task also carries the goal binding, and its run's report stays refused `task-goal-not-coordinated`. Spec 8.3: "Child-run or workflow completion is evidence for the parent. It is not by itself proof that the root goal is satisfied."
- An operator door (the issue's option 1). `RecordGoalDecision` keeps refusing criteria decisions under an evaluator.
- Repairing records created earlier with an evaluator on a human-owned finite root. A cancel, a decision that needs no evaluation, or a deadline still ends their goal.
- Changing the run. Its report goes to its own task, as today.
- Changing when a finite root takes a verdict (`docs/rakka-compatibility.md`, "A verdict that lands late").

## Anti-goals

- A verdict that decides a goal without passing every fence the root's own door applies.
- An epoch task that wedges because a verdict took the room its own lifecycle needs.
- An epoch result refused, or left unsettled, because of its verdict. The epoch's budget must still come home and its wake must still be released.

## Constraints

- Error codes are stable and part of the compatibility surface. The new code is `task-goal-evaluator-without-run`.
- New durable fields: `#[serde(default, skip_serializing_if = "Option::is_none")]`. Adding an optional field is allowed; changing a field's type is not.
- Workspace lints: every public item documented; clippy `-D warnings`.
- Record user-facing changes in `CHANGELOG.md`; update `docs/rakka-agents.md`, `docs/rakka-compatibility.md` and spec 8.3.
- MSRV 1.88.

## Approaches

1. **An operator relays the verdict.** `RecordGoalDecision` takes a criteria decision when no run can evaluate. Small, but nothing moves until someone acts, epochs keep running, and attestation weakens to "an authorized commander says so".
2. **An epoch's verdict counts.** It rides on the epoch's result to the root. This covers both continuous cases automatically, but not a human-owned finite root, which has no epochs.
3. **Creation refuses an evaluator no run can reach.** Precedent: #238's `task-epoch-not-agent-owned`. On its own it cannot close (a), because an agent-owned continuous root's run may still evaluate.
4. **Document it as intended.**

**Picked: 2 and 3.**

For option 2, the delivery route was the main choice:

- **Ride on the epoch's result (chosen).** The epoch result is an existing exchange, and the root already fences it to the epoch its wake derives. The verdict is applied in the same transition as the epoch's settlement, so ordering against the wake release, stagnation and the ledger is decided in one place. No exchange kind is added.
- **A new forwarding exchange from the epoch task to the root.** Rejected. It needs a new exchange kind, a new sender fence that also holds after the epoch has ended, and its own handling for older builds. All of that buys a decision earlier than the epoch's end, and #273 already makes a decided root wait for a running epoch.

## Design

### 1. The epoch task keeps its run's verdict

In `apply_goal_evaluation`, once the existing fences pass (the sender is the current assignment's run, and the record's goal is the task's goal), a task that is an **epoch** keeps the record instead of deciding. An epoch is a task with `wake: Some(_)` and no goal record (`goal_state: None`).

- It takes the verdict only while it is **open**, that is, not terminal. A report reaching an epoch task that has ended is refused `task-terminal`. Its result has already been accepted or ended, and its epoch result may already be owed, so the verdict could no longer ride.
  - In practice an accepted result clears the assignment, so the existing `task-goal-evaluation-forged` refusal answers first, as it does for a finite task.
  - The explicit check covers an epoch that ended any other way, such as failed or cancelled with its assignment kept.
- It keeps the **whole record** (`AgentGoalEvaluationRecord`) in a new optional field on `AgentTask`, `epoch_verdict: Option<Box<AgentGoalEvaluationRecord>>`. A later verdict from the same open epoch replaces an earlier one, so the last verdict the epoch's task took is the one that rides.
- Keeping the record must leave the lifecycle's growth reserve. The task checks `check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)` after storing it.
  - When the record does not fit, nothing is stored and the report is refused `task-state-too-large` (`TASK_STATE_TOO_LARGE_CODE`). The run's evaluation cell records that code, as it records any door refusal.
  - The epoch's later assignment, terminal-reason and result writes keep the room the reserve holds for them.
- The reply is accepted, with the existing outcome payload type and `None` as its outcome: the goal's outcome is not known yet. The run's settle reads only accepted or refused.
- The epoch task records no history row for it. Two records already show what happened: the run's cell shows the report was taken, and the root's rows show what came of it (sections 3 and 4).

A task with the goal binding and no `wake` (a delegated child) is unchanged: `task-goal-not-coordinated`.

### 2. The epoch's result carries it

`AgentEpochResult` gains `verdict: Option<Box<AgentGoalEvaluationRecord>>` (serde default, left out when `None`). `owed_epoch_result` fills it from `epoch_verdict`.

- The epoch result is owed only once the epoch task is terminal and its ledger is closed, and a verdict is kept only while the task is open. So a kept verdict is always in place before the result's payload is built, and the payload of an initiated epoch result never changes.
- The record is at most `AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` (16 KiB). The epoch result stays under `AGENT_EXCHANGE_PAYLOAD_MAX_BYTES` (32 KiB).

### 3. The root decides from it, before the settlement

In `apply_epoch_result`, after the existing forgery fence and before `settle_epoch_end`, a result that carries a verdict is tried against the goal:

- The core of `apply_goal_evaluation` is shared, not copied. It checks that the record's goal is the task's goal, maps outcome to reason (`Satisfied` → `CriteriaSatisfied`, `NotSatisfied` → `CriteriaNotMet`), builds `to_evaluation_ref()`, and decides with `apply_goal_decision`, with the status revision read in this same transition.
- The attempt runs on its own scratch copy. On success the copy is kept: the goal is decided, a continuous gate is retired, and a `GoalDecided` row is recorded under the epoch result's operation id. On refusal the copy is dropped and the refusal's code is kept for the settlement's history row (section 4).
- Then `settle_epoch_end` runs as today. Because the decision retired the gate first:
  - the release promotes no parked occurrence;
  - stagnation sees a goal that is no longer `Active` or `Waiting` and takes no action;
  - a decided agent-owned continuous root whose ledger this settlement emptied ends on its next settle pass (issue #273).
  A human-owned continuous root stays open, as it does today after any decision, and a person can still submit its result.
- If `settle_epoch_end` itself refuses, the whole result is refused as today, decision included. The epoch task re-drives the identical envelope, and the verdict is tried again.

Both verdicts count, as at the root's own door: `NotSatisfied` decides the goal `Unsatisfied`, which is terminal. An evaluation is a proposal that the goal is complete (spec 8.3), and a continuous goal's epochs are held to the same rule as its root's run.

### 4. A verdict the root turns down

A refused verdict leaves the goal as it was, and the epoch's result applies in full. Examples: stale criteria, a different evaluator, missing evidence, a goal already decided, a `Proposed` goal, or no room on the root.

The refusal is visible on the root: the `EpochSettled` history row's detail gains ` verdict-refused <code>`. A result with no verdict, or with one that decided the goal, keeps the detail it has today, so no existing row changes.

### 5. Creation refuses an evaluator no run can reach

In `create_task`, beside the #238 check, a creation is refused `task-goal-evaluator-without-run` (new `AgentTaskError::GoalEvaluatorWithoutRun { evaluator }`) when all of these hold:

- its definition is human-owned;
- its goal spec names an evaluator;
- it will never have a run to evaluate it, which means its goal mode is finite, or it is continuous with no epoch spec.

`create_task` serves both the command and the delegated creation exchange, so a delegated creation is refused with the same code. A human-owned continuous root that declares an epoch is created as before: its epochs can evaluate.

### What does not change

- The root's own door: a report from the run the assignment names decides as today.
- `RecordGoalDecision`'s refusal of criteria decisions under an evaluator.
- The run: what it evaluates, where it reports, its exchange order, its cell.
- A delegated child's report.
- Records with no verdict, which serialize to the same bytes.

### Mixed builds and rollback

- **An earlier-build epoch task** refuses its run's report `task-goal-not-coordinated`, as today. That verdict is lost, and the goal stays as it would have before.
- **An earlier-build root** decodes the epoch result and ignores the unknown `verdict` field. The goal stays undecided, as before.
- **An earlier build that writes an epoch task holding a kept verdict** drops the field it does not know. That epoch's verdict is lost.
- **An earlier build** creates the refused root shapes, as before.
- None of these makes anything worse than today's behaviour.

## Tests that pin it

New file `crates/rakka-agent/tests/epoch_goal_verdict.rs`. It builds on `tests/decided_continuous_root.rs` and `tests/goal_evaluation.rs` fixtures, with an evaluator that answers as scripted.

1. **(a)** An agent-owned continuous root with an evaluator; its own run fails before evaluating. An epoch run evaluates `Satisfied`. After the epoch's result:
   - goal `Satisfied`, reason `CriteriaSatisfied`;
   - gate retired, and an occurrence parked behind the epoch is not admitted;
   - on the next settle pass the root ends `Cancelled` with code `goal-criteria-satisfied` (#273).
2. **(b) continuous.** A human-owned continuous root with an evaluator. An epoch evaluates `Satisfied`. The goal is `Satisfied`, the root stays open, and a person's submission completes it.
3. **`NotSatisfied`** from an epoch decides the goal `Unsatisfied`.
4. **Refused verdict.** Criteria revised between the evaluation and the epoch's end:
   - goal still `Active`;
   - `EpochSettled` detail ends ` verdict-refused goal-evaluation-stale`;
   - the epoch's budget is settled and the next occurrence is admitted.
5. **Verdict and stagnation together.** A `Satisfied` verdict and a stagnation `Terminate` trip in the same result: the goal is `Satisfied`, not `Failed`.
6. **Last verdict rides.** `NotSatisfied`, then `Satisfied`, from the same open epoch: the goal is `Satisfied`.
7. **Late report.** A report reaching an epoch task that has ended is refused (`task-goal-evaluation-forged` after acceptance; `task-terminal` for a failed epoch). The run's cell records the code and the goal is untouched.
8. **No room.** An epoch task whose input leaves no room for the record refuses the report `task-state-too-large`. Nothing is kept, and the epoch completes normally.
9. **Delegated child.** A delegated child's run's report is still refused `task-goal-not-coordinated`.
10. **Creation (b, finite).**
    - A human-owned finite root with an evaluator is refused `task-goal-evaluator-without-run`, directly and by delegation.
    - Without an evaluator it is created.
    - A human-owned continuous root with an epoch and an evaluator is created; with an evaluator and no epoch spec it is refused.
11. **Bytes.** An `AgentEpochResult` and an `AgentTask` with no verdict encode to the same bytes as before the change (the #139 golden-bytes recipe).

## My calls (for the owner to check)

- **The verdict decides when the epoch ends, not when it is evaluated.** It rides on the result, and #273 already makes a decided root wait for its running epoch.
- **The last verdict an open epoch's task took is the one that rides,** not the first.
- **A verdict counts whatever the epoch's own outcome was** (completed, failed or cancelled). It assesses the goal's criteria against durable evidence, not the epoch.
- **No history kind is added, and the epoch task records no row for a kept verdict.** A new kind would be a schema addition that an earlier build could not read back from the history sink. A `GoalDecided` row on a task with no goal would mislead.
- **The run is not changed.** A failed epoch run whose report lands after its epoch task has ended loses the verdict, as a finite run's late verdict does today.
- **The creation refusal also covers a human-owned continuous root that declares no epoch,** since it will never have a run either.

## Left to the builder

- Names of private helpers, and how the shared core is split out of `apply_goal_evaluation`.
- Exact wording of messages and docs.
- Fixture construction for the no-room test.
