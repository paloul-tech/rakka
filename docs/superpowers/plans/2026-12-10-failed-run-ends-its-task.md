# Failed Run Ends Its Task Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A task whose run ended without ending the task ends itself, naming the run and the cause. A goal parked for budget waits instead, and a definition can opt in to a bounded number of retries (issue #254).

**Architecture:**
- The task's closed escrow ledger proves its accepted run is over. The task then sends that run its existing `RunCancel` exchange under a new operation id. An ended run only answers, and its receipt gains an optional `end` that says how it ended.
- On the settle pass, after the drive, the task reads the settled answer from its own journal and acts in one transition: cancel, release the assignment, or end `Failed`.
- The task record moves to schema version 2, stamped only when it holds something version 1 can't.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent` only, plus docs.

**Spec:** `docs/superpowers/specs/2026-12-10-failed-run-ends-its-task-design.md`

## Global Constraints

- No new `AgentExchangeKind`, history kind, metric or `AgentTaskError` variant. The release reuses `AgentTaskHistoryKind::AssignmentReleased`.
- Exact strings: ask reason `run-ended`; task cancel reason `run-cancelled`; terminal code `run-failed`; missing-answer code `unreported`; operation-id label `run-outcome`.
- `AgentTaskTerminalReason` gains exactly one variant, `RunFailed`. `max_run_retries` defaults to 0 and is omitted from the encoding at 0.
- A record that holds none of the new content encodes byte for byte as before, at schema version 1.
- The ask cancels a live run. Nothing may send it except through `ended_run` (Task 3).
- Recorded codes pass through `bounded_detail`. Logs and warnings carry no tenant, task, run or goal id.
- A settle pass over a task whose run isn't over, or that has already ended, writes nothing.
- Each new facade step computes "would anything change" from `self.state()?` first, holds no cloned state across an `.await`, and commits through `initiate_observing_wait`. `examples/coordination-capability-acceptance/tests/stack_margin.rs` must stay green.
- Every public item has a doc comment, and `clippy -D warnings` passes. Don't add `-D warnings` to the doc build; do check your own doc comments with `RUSTDOCFLAGS="-D warnings" cargo doc -p rakka-agent --all-features --no-deps`.
- Run clippy under rustup stable: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`.
- `cargo clean` between tasks, never while another cargo run may be live. Write long runs to a file and read `$?`, never through `tail`.
- Don't push, open a PR, post or publish anything. Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A person cancels the task between the ask and the answer.** Their reason is kept, and the answer changes nothing. Test in Task 3.
2. **The history sink is down when the answer is acted on.** The pass fails with `task-history-backlog` or the sink's error, nothing is half-written, and a later pass ends the task. Test in Task 3.
3. **Two replicas settle the same task at once.** The losing write conflicts, and the record shows one end. Test in Task 3.
4. **The old run's settlement or return is delivered again after a retry has started.** The new run's escrow and assignment don't move. Test in Task 6.
5. **The goal is already satisfied when the root's run fails with retries left.** The task ends instead of waiting unassigned. Test in Task 6.

## File Structure

| File | Responsibility |
|---|---|
| `src/task/ended_run.rs` (new, `mod ended_run;` in `task.rs`) | every pure decision about an ended run: the proof, the ask, reading the answer, what to do |
| `src/task.rs` | the public types, the two facade steps, the version stamp |
| `src/run.rs`, `src/loop_runtime.rs`, `src/effect.rs` | the run's answer and its repeatable flag |
| `src/goal.rs` | one accessor: was this goal resumed by a person |
| `src/schema.rs`, `src/lib.rs` | version constants, exports |
| `tests/run_end_report.rs`, `tests/task_state_version.rs`, `tests/failed_run_ends_task.rs`, `tests/failed_run_waiters.rs`, `tests/failed_run_retries.rs` (new), `tests/goal_budget.rs` | one concern each |

Paths are under `crates/rakka-agent/`. A child module can use `task.rs`'s private items through `super::`.

---

### Task 1: An ended run says how it ended

**Files:**
- Modify: `src/task.rs` (beside `AgentRunCancelReceipt`, `:3591`, and `run_cancel_operation_id`, `:4999`), `src/run.rs` (`accept_run_cancel` `:2321`; `EffectFailed` set at `:5860`; denial `:7064`; abandon `:7092`; expiry `:7709`), `src/loop_runtime.rs` (`AgentLoopState`, `started`, `record_effect` `:1615`), `src/effect.rs`, `src/failure.rs` (module doc), `src/testkit.rs:796`, `src/lib.rs`
- Create: `tests/run_end_report.rs`

**Interfaces — Produces:**

```rust
// task.rs, both pub and exported
pub struct AgentRunEndReport {
    pub code: String,                              // AgentRunTerminalReason::code()
    pub cause: Option<String>,                     // omitted when None
    pub reason: Option<AgentFailureReason>,        // omitted when None
    pub exhausted: Option<AgentBudgetDimension>,   // omitted when None
    pub repeatable: bool,                          // serde default
}
pub fn run_outcome_operation_id(scope: &AgentTaskScope, generation: AgentAssignmentGeneration)
    -> Result<AgentOperationId, AgentIdentityError>;  // Cancellation, [tenant, task, "run-outcome", generation]
// AgentRunCancelReceipt gains: pub end: Option<AgentRunEndReport>  (serde default, omitted when None)

// run.rs
impl AgentRunTerminalReason { pub(crate) fn end_report(&self, repeatable: bool) -> AgentRunEndReport; }
// loop_runtime.rs: field `repeatable: Option<bool>` (serde default, omitted when None)
impl AgentLoopState {
    pub(crate) fn is_repeatable(&self) -> bool;      // Some(true) only
    pub(crate) fn clear_repeatable(&mut self);       // Some(_) -> Some(false); None stays None
}
// effect.rs
impl AgentRunEffect { pub(crate) fn is_repeatable(&self) -> bool; }
```

Rules the signatures leave open:
- `cause` is set for `EffectFailed`, `TaskRefusedProposal` and `UndecodableDecision` only. `reason` comes from `EffectFailed`, `exhausted` from `BudgetExhausted`.
- `end_report` sets `repeatable` only for `EffectFailed`.
- `AgentRunEffect::is_repeatable`: a model call or goal evaluation, whatever its class; a tool call whose `safety` class is `ReadOnly`; nothing else. Match every `AgentRunEffectKind` by name so a new kind fails to compile.
- `started` sets `Some(true)`. `record_effect` clears it where it pushes a non-repeatable effect, after both early returns.
- Also cleared: where `EffectFailed` is recorded, if `outcome.failure_reason()` is definitive; and at the denial, abandon and expiry arms, before `apply_effect_outcome`.
- `accept_run_cancel` fills `end` only when the run's status is terminal.
- Add this to the list of live-reason decisions in `failure.rs`'s module doc: a missing marker reads as retryable, which costs at most a wasted run of model calls and reads.

- [ ] **Step 1: Write the failing tests** in `tests/run_end_report.rs`. A helper `ask(&Fixture) -> AgentRunCancelReceipt` delivers a `RunCancel` from `task_scope()` to `run_scope()` under `run_outcome_operation_id` and decodes the receipt.

```rust
// an_ended_run_reports_how_it_ended: default policies, with_tool_failure(TOOL, "tool-unavailable", ..)
assert_eq!(receipt.status, AgentRunStatus::Failed);
assert_eq!(end.code, "effect-failed");
assert_eq!(end.cause.as_deref(), Some("tool-unavailable"));
assert!(!end.repeatable, "the default tool spec is not read-only");
assert_eq!(snapshot_after_ask, snapshot_before_ask);
// a_run_that_only_read_is_repeatable: AgentEffectSpec::read_only() for the tool -> end.repeatable
// an_unsafe_call_in_an_earlier_turn_is_remembered: turn 1 calls an idempotent tool that succeeds,
//   turn 2's read-only tool fails -> !end.repeatable
// a_definitive_failure_is_not_repeatable: read-only tool, definitive reason (failure_reason_records.rs
//   shows how to produce one) -> !repeatable, end.reason.unwrap().is_definitive()
// a_denied_call_is_not_repeatable / an_expired_approval_is_not_repeatable: read-only tool with
//   with_checkpoint_required() -> causes "checkpoint-denied" / "checkpoint-expired", !repeatable
// an_abandoned_call_is_not_repeatable: a NonIdempotent model call parked and abandoned
//   -> cause "reconciliation-abandoned", !repeatable
// a_spent_budget_names_its_dimension: code "budget-exhausted", exhausted == Some(LoopIterations), !repeatable
// a_run_record_without_the_flag_is_not_repeatable: remove "repeatable" from the stored loop state -> false
// a_live_run_answers_without_an_end: receipt.end.is_none(), and its JSON has no "end" key
// a_receipt_from_an_older_replica_decodes: JSON without "end" -> end == None
```

- [ ] **Step 2: Run them.** `cargo test -p rakka-agent --test run_end_report`. Expected: compile failure on the new names.
- [ ] **Step 3: Implement** the interfaces above.
- [ ] **Step 4: Run** the same command, then `cargo test -p rakka-agent --lib`. Expected: all pass.
- [ ] **Step 5: Falsify.** Remove each `clear_repeatable` call in turn; the test named for it must fail. Restore.
- [ ] **Step 6: Commit** `An ended run reports how it ended (issue #254)`.

---

### Task 2: The task record can hold the new content, at schema version 2

**Files:**
- Modify: `src/schema.rs:36`, `src/task.rs` (`AgentTaskLimits` `:1332`, `AgentTaskTerminalReason` `:2009`, `AgentTask` `:4103`, `AgentTaskState::uncreated` `:4537`, `impl AgentExchangeParticipant for AgentTaskParticipant`), `src/lib.rs`, `docs/rakka-compatibility.md` (the schema table's `agent-task-state` row, and the list "The records above version 1")
- Create: `tests/task_state_version.rs`

**Interfaces — Produces:**

```rust
// schema.rs, pub and exported
pub const INITIAL_AGENT_TASK_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(1);
pub const CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(2);
// task.rs
AgentTaskTerminalReason::RunFailed {
    agent: AgentId, run: AgentRunId, code: String,
    cause: Option<String>, reason: Option<AgentFailureReason>,   // both omitted when None
}                                                                // code() "run-failed", status() Failed
AgentTaskLimits { .., pub max_run_retries: u32 }                 // serde default, omitted when 0
pub const fn with_max_run_retries(mut self, maximum: u32) -> Self
AgentTask { .., pub run_retries: u32 }                           // serde default, omitted when 0
```

Rules:
- `uncreated` stamps `INITIAL`. `AgentTaskParticipant` implements `seal`: if the state holds `RunFailed` (as `terminal_reason`), `run_retries > 0`, or `max_run_retries > 0` in its own definition or in the continuous goal's epoch definition, raise `schema_version` to 2. Never lower it.
- `AgentTaskLimits::validate` refuses `max_run_retries >= max_assignments` as `InvalidDefinition`, after the zero-assignments check.

- [ ] **Step 1: Write the failing tests** in `tests/task_state_version.rs`.

```rust
// a_task_with_no_new_content_stays_at_version_1: created, assigned and completed; at every stored
//   write schema_version == 1 and the JSON holds neither "max_run_retries" nor "run_retries"
// a_definition_that_opts_in_is_stored_at_version_2: with_max_run_retries(1)
// an_epoch_definition_that_opts_in_raises_its_root: continuous root, opt-in only on the epoch's definition
// a_version_1_build_refuses_a_version_2_task: policy with n_plus_one(1) for AgentRecordKind::TaskState
//   -> code "schema-version-ahead"
// a_version_1_record_still_loads_and_keeps_its_version_on_a_plain_write
// a_retry_limit_must_be_below_the_assignment_limit: 3 of 3 -> "invalid-task-definition"; 2 of 3 is valid
// run_failed_reads_back: code() == "run-failed", status() == Failed, JSON round trip, None fields omitted
```

- [ ] **Step 2: Run** `cargo test -p rakka-agent --test task_state_version`. Expected: compile failure.
- [ ] **Step 3: Implement**, and set the documented row to 2 with one bullet on what version 2 carries and that it is stamped by content.
- [ ] **Step 4: Run** that test, then `--test schema_compatibility --test compatibility_currency --test task_entity`. Expected: all pass.
- [ ] **Step 5: Falsify.** Empty the `seal` body; the two version-2 tests must fail. Restore.
- [ ] **Step 6: Commit** `The task record can name a failed run, at schema version 2 (issue #254)`.

---

### Task 3: The task asks its ended run, and ends

**Files:**
- Create: `src/task/ended_run.rs`, `tests/failed_run_ends_task.rs`
- Modify: `src/task.rs` (`make_local_progress` `:13943`, `settle_side_effects` `:14804`, two facade steps beside `settle_owed_epoch_ends`), `src/lib.rs`, and the pins `tests/agent_terminate.rs:1269`, `tests/run_entity.rs:990`

**Interfaces:**
- Consumes: Tasks 1 and 2.
- Produces, in `ended_run.rs`:

```rust
pub const AGENT_RUN_CANCELLED_REASON: &str = "run-cancelled";      // re-exported by task.rs and lib.rs
pub const AGENT_RUN_END_UNREPORTED_CODE: &str = "unreported";      // likewise

pub(super) fn ended_run(task: &AgentTask) -> Option<&AgentTaskAssignment>;
pub(super) fn owed_run_outcome_ask(state: &AgentTaskState, now: AgentTimestampMillis)
    -> AgentTaskResult<Option<AgentExchangeEnvelope>>;
pub(super) enum EndedRunAnswer {
    Ended { status: AgentRunStatus, end: Option<AgentRunEndReport> },
    Refused { code: String },
}
pub(super) fn ended_run_answer(state: &AgentTaskState) -> Option<EndedRunAnswer>;
pub(super) fn settle_ended_run(state: &mut AgentTaskState, now: AgentTimestampMillis)
    -> AgentTaskResult<Vec<AgentExchangeEnvelope>>;
// task.rs, on AgentTaskEntityStore
async fn ask_ended_run(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()>;
async fn act_on_ended_run(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()>;
```

Rules:
- `ended_run` is spec 5.1, all four conditions: not terminal and no cancellation marker; assignment `Accepted`; `escrow.outstanding()` empty; goal mode not continuous.
- `owed_run_outcome_ask` is `owed_run_cancel`'s envelope under `run_outcome_operation_id`, reason `run-ended`, and `None` once `journal.has_initiated(..)`.
- `ended_run_answer` is `None` unless `ended_run` holds and `journal.settled_result(..)` has an answer. An accepted receipt that doesn't decode reads as `Ended { status: Failed, end: None }`.
- `settle_ended_run`, under the ask's operation id:
  - status `Cancelled`, `Cancelling` or `WaitingForReconciliation`: `request_task_cancellation` with `CancellationRequested { reason: "run-cancelled" }`.
  - anything else: `terminate` with `RunFailed`, then `owed_child_reports(state, now, 0)`. With `end: None` the code is `unreported`; with `Refused` it is the refusal's code.
- `ask_ended_run` runs in `make_local_progress` and in `settle_side_effects` just before `decide_assignment`. `act_on_ended_run` runs in `settle_side_effects` just after `settle_owed_epoch_ends`. When it would act, it calls `require_history_headroom` first, and it calls `record_goal_status_transition` around the commit.

- [ ] **Step 1: Write the failing tests** in `tests/failed_run_ends_task.rs`. A helper `converge(&Fixture)` alternates `fx.run()` recover-and-settle with `fx.settle_task_at(&task_scope())`, up to 16 rounds, until both report nothing outstanding and the task's stored revision stops moving.

```rust
// a_failed_tool_call_ends_its_task
assert_eq!(task.status, AgentTaskStatus::Failed);
assert_eq!(terminal_reason, AgentTaskTerminalReason::RunFailed {
    agent: agent_id(), run: run_scope().run().clone(),
    code: "effect-failed".into(), cause: Some("tool-unavailable".into()), reason: None });
assert_eq!(task.outstanding_escrow, 0);
assert_eq!(run_outcome_asks_in_journal, 1);
assert_eq!(revision_after_one_more_pass, revision_before_it);
```

  The other endings, one test each, same shape, checking `code` and `cause`:
  - `a_spent_budget_ends_its_task` (a wall-clock deadline), `a_compensated_call_ends_its_task`, `an_undecodable_decision_ends_its_task`, `a_refused_proposal_ends_its_task` (a result too large for the task's record);
  - `a_source_run_that_had_already_stopped_ends_its_task`: a refused handoff restores it.

  Cancelled, repaired and mixed-build records:
  - `a_run_cancelled_directly_cancels_its_task`: status `Cancelled`, reason `run-cancelled`, and for a goal root the goal is `Cancelled`.
  - `a_task_an_earlier_build_left_stuck_is_repaired`: after the failure, remove the ask from the stored journal's pending list; converging gives the real reason.
  - `an_answer_without_an_end_is_unreported`: a transport that strips `end` from receipts; code `unreported`, cause `None`.
  - `an_answer_settled_by_an_older_replica_is_acted_on`: crash the act's write once; the next pass ends the task with one ask in the journal.
  - `a_missing_run_record_ends_the_task`: route the ask to an empty run store; code `run-cancel-unassigned`.
  - `a_crash_at_any_task_write_converges`: sweep every task-store write with `sweep_crash_points`; same final record, one ask, one `Terminated` entry.

  Other reasons win, and what is left alone:
  - `a_passed_goal_deadline_keeps_its_reason`, `a_terminated_agent_keeps_its_reason`.
  - `a_cancel_between_the_ask_and_the_answer_keeps_its_reason` (Review Focus 1).
  - `a_failing_history_sink_delays_the_end_and_loses_nothing` (Review Focus 2).
  - `a_conflicting_writer_leaves_one_end` (Review Focus 3).
  - `a_live_run_is_never_asked`: no `run-outcome` operation in the journal on any pass before the ledger closes, and the run completes.
  - `a_handed_off_task_asks_only_after_both_runs_return_their_budget`.
  - `a_continuous_root_whose_own_run_failed_keeps_admitting_epochs`: start from `goal_budget.rs`'s agent-owned continuous root.

- [ ] **Step 2: Run** `cargo test -p rakka-agent --test failed_run_ends_task`. Expected: the tests compile and fail with the task still `InProgress`; the "left alone" ones pass.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the file again, then the whole crate: `cargo test -p rakka-agent --all-features > $SCRATCH/t3.log 2>&1; echo $?`. Expected: the new file passes. For every other failure, decide whether the test pins behaviour the spec changes (update it and say so in the commit) or shows a defect (fix the code). Known pins: `run_entity.rs:990` becomes `Cancelled` once the task settles, with its comment rewritten; the message at `agent_terminate.rs:1269` becomes "the task waits for its ledger".
- [ ] **Step 5: Falsify.** (a) Drop the closed-ledger condition from `ended_run`: `a_live_run_is_never_asked` must fail. (b) Drop the continuous condition: the continuous-root test must fail. (c) Skip `act_on_ended_run`: `a_failed_tool_call_ends_its_task` must fail. Restore each.
- [ ] **Step 6: Commit** `A failed run ends its task (issue #254)`.

---

### Task 4: Everyone waiting on the task hears

**Files:**
- Create: `tests/failed_run_waiters.rs`. Expected source change: none. A failure here is a defect in Task 3's use of `owed_child_reports`.

**Interfaces:** Consumes Task 3's behaviour. Reuse the worlds in `fan_out_fan_in.rs`/`common` (`create_real_child`), `dependency_registry.rs`, `team_terminal_notice.rs` and `epoch_lifecycle.rs` (`pump_epoch`). Each test makes a real run fail on a tool; none injects a result.

- [ ] **Step 1: Write the tests.**

```rust
// a_delegating_run_hears_before_its_deadline: the child's run fails; the parent's fan-in resolves with
//   the child failed while `now` is still before the group's deadline
// a_dependent_is_cancelled: default policy -> dependent Cancelled, DependencyNotSatisfied { outcome: Failed }
// a_board_entry_closes: the claimed task's entry is closed on the team
// a_failed_epoch_frees_its_slot_and_backs_off
assert!(controller.active().is_empty());
assert_eq!(controller.lifecycle().consecutive_failures(), 1);   // was 0
assert_eq!(goal.status(), AgentGoalStatus::Active);
//   then the parked backoff re-wake, once due, admits the next epoch
// an_epoch_whose_run_is_cancelled_frees_its_slot_only: the slot is free, consecutive_failures() stays 0,
//   and the goal stays Active
```

- [ ] **Step 2: Run** `cargo test -p rakka-agent --test failed_run_waiters`. Expected: pass.
- [ ] **Step 3: Falsify.** Make `ended_run` return `None`; all five must fail. Restore.
- [ ] **Step 4: Commit** `Test that everyone waiting on a failed run's task hears (issue #254)`.

---

### Task 5: A goal parked for budget waits, and a top-up starts a new run

**Files:**
- Modify: `src/goal.rs` (beside `changed_by`, `:1147`), `src/task/ended_run.rs`, `tests/goal_budget.rs`

**Interfaces — Produces:**

```rust
// goal.rs, on AgentGoalState: Active, changed_by set, and status_revision past INITIAL.next()
pub(crate) fn resumed_by_a_person(&self) -> bool;
// ended_run.rs
fn waits_for_budget(task: &AgentTask, end: Option<&AgentRunEndReport>) -> bool;
fn release_ended_run(state: &mut AgentTaskState, operation_id: &AgentOperationId, code: &str,
    now: AgentTimestampMillis) -> AgentTaskResult<()>;
```

Rules:
- `waits_for_budget` is spec 5.3's two cases. First: the goal is `Waiting` on `BudgetExhausted` or `Escalated`, and `end` is `None` or its code is `budget-exhausted`. Second: code `budget-exhausted`, `exhausted` is conserved (`is_conserved`), the goal's `action_for` it is `Park` or `Escalate`, and `resumed_by_a_person`. It is false with no goal, or once `assignments >= max_assignments`.
- In `settle_ended_run` it comes after the cancelled case and before the end. A refused ask never waits.
- `release_ended_run` clears `assignment`, sets `Created` or `Blocked` from `dependencies_satisfied()`, and records `AssignmentReleased` with the assignment and `code`. It touches neither `assignee` nor `last_refusal`.

- [ ] **Step 1: Write the failing tests** in `tests/goal_budget.rs`, and rewrite the end of `a_zero_grant_top_up_parks_the_goal_and_a_topped_up_resume_reactivates_it`: the task is released while parked, and the resume assigns generation 2.

```rust
// a_parked_goal_is_released_and_a_top_up_starts_generation_2  (Park, and again for Escalate)
assert_eq!(parked.status, AgentTaskStatus::Created);
assert!(parked.assignment.is_none());
assert_eq!(parked_goal.status(), AgentGoalStatus::Waiting);
assert_eq!(after_top_up.assignment.unwrap().generation, AgentAssignmentGeneration::new(2));
// a_top_up_that_lands_before_the_answer_starts_generation_2: resume between the ask and the act
// a_parked_goal_survives_an_answer_without_an_end: the `end`-stripping transport -> still Waiting
// a_wall_clock_end_does_not_wait: Park policy, deadline passed -> Failed, goal ExecutionFailed
// a_budget_end_on_a_goal_only_ever_activated_ends_it: Proposed goal activated by command; a transport
//   answers the run's top-up with a refusal, so the goal never parks -> RunFailed, one assignment
// a_parked_goal_with_no_assignment_left_ends: max_assignments 1 -> RunFailed
// a_release_with_an_open_dependency_is_blocked: status Blocked, and it assigns once the dependency completes
// children_the_old_run_left_open_are_not_cancelled: no DelegationCancel is owed after the release
// the_terminate_policy_is_unchanged: the existing test stays as it is
```

- [ ] **Step 2: Run** `cargo test -p rakka-agent --test goal_budget`. Expected: the new tests fail with the task `Failed`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it again, then `--test goal_contract --test goal_lifecycle --test failed_run_ends_task`. Expected: all pass.
- [ ] **Step 5: Falsify.** Remove the revision part of `resumed_by_a_person`; the only-ever-activated test must fail. Remove the second case; the top-up-first test must fail. Restore.
- [ ] **Step 6: Commit** `A goal parked for budget keeps waiting, and a top-up starts a new run (issue #254)`.

---

### Task 6: Opt-in retries

**Files:**
- Modify: `src/task/ended_run.rs`
- Create: `tests/failed_run_retries.rs`

**Interfaces:**
- Consumes: `release_ended_run` (Task 5), `AgentRunEndReport::repeatable`, `max_run_retries`, `run_retries`.
- Produces: `fn may_retry(task: &AgentTask, end: Option<&AgentRunEndReport>) -> bool` in `ended_run.rs`.

Rules:
- `may_retry` needs all of: `end` present and `repeatable`; `run_retries < max_run_retries`; `assignments < max_assignments`; `task_budget_refusal(task)` is `None`; no goal, or a goal whose status `permits_work()`.
- It comes after `waits_for_budget`. A retry adds 1 to `run_retries` in the same commit as the release.

- [ ] **Step 1: Write the failing tests.** Each uses a read-only tool spec unless it says otherwise.

```rust
// a_failed_run_is_retried_up_to_its_limit: max_run_retries 2, max_assignments 4, tool always fails
assert_eq!(task.assignments, 3);
assert_eq!(task.run_retries, 2);
assert!(matches!(reason, AgentTaskTerminalReason::RunFailed { run, .. } if run == third_run));
// a_retry_that_succeeds_completes_the_task: the tool fails once -> Completed, run_retries 1
// retries_are_off_by_default: one assignment, RunFailed
// one test per refusal, each ending after one run with run_retries 0:
//   an_unsafe_call_is_not_retried (idempotent tool), a_definitive_failure_is_not_retried,
//   a_denial_is_not_retried, a_spent_budget_is_not_retried, an_unreported_end_is_not_retried
// a_retry_the_ledger_cannot_pay_for_ends_the_task: model-call budget for one run only
//   -> RunFailed, never left assignable
// a_retry_waits_for_a_suspended_agent: suspended -> Created and assignable; resumed -> generation 2
// a_retry_goes_to_the_agent_whose_run_failed: after an accepted handoff, the target is retried
// a_late_settlement_from_the_old_run_moves_nothing: redeliver generation 1's settlement and return;
//   generation 2's escrow child and assignment are unchanged (Review Focus 4)
// a_satisfied_goal_is_not_retried: goal Satisfied, then the run fails -> RunFailed (Review Focus 5)
// a_failed_epoch_is_retried_before_it_is_reported: the epoch definition opts in; the streak stays 0
//   while a retry runs, and is 1 once the last one fails
```

- [ ] **Step 2: Run** `cargo test -p rakka-agent --test failed_run_retries`. Expected: the retrying tests fail with one assignment; the refusals pass.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it again. Expected: pass.
- [ ] **Step 5: Falsify.** Drop each condition of `may_retry` in turn; its test must fail. Restore.
- [ ] **Step 6: Commit** `Opt-in retries for a failed run (issue #254)`.

---

### Task 7: Docs, and the whole workspace

**Files:**
- Modify: `docs/rakka-agents.md`, `docs/rakka-compatibility.md`, `CHANGELOG.md`, the spec (section 11, "As built"), and rustdoc made wrong by this change (search `src/` for "failed run", "stays bound" and "AssignmentReleased")

- [ ] **Step 1: `docs/rakka-agents.md`.**
  - "A run, from ingress to terminal": a run that ends without ending its task; the ask, the reason `run-failed`, and a cancelled run cancelling its task.
  - The same section: `max_run_retries`, its default, exactly what is repeatable, and why an idempotent tool isn't.
  - "Goals: finite and continuous": a parked goal is released, a top-up starts a new run from the beginning, children the old run left open carry on so shared work can be done twice, and a continuous root is left alone.
- [ ] **Step 2: `docs/rakka-compatibility.md`.** One entry covering spec 5.7 and 5.8: what changes on the first pass after an upgrade, the version 2 stamp, turning retries on only after the rollout, `unreported`, rollback, and the source-breaking fields (`AgentTaskLimits`, `AgentTask` and `AgentRunCancelReceipt`). In the issue #231 entry, mark the sentence that a failed run leaves its task open as true before this change.
- [ ] **Step 3: `CHANGELOG.md`.** The behaviour change under "Changed", first; the additions under "Added".
- [ ] **Step 4: Check the docs.** `cargo test -p rakka-agent --test product_doc_currency --test compatibility_currency`, then the rustdoc command in Global Constraints. Read `git diff` for `-` lines you didn't intend.
- [ ] **Step 5: Validate.** `scripts/validate.sh > $SCRATCH/validate.log 2>&1; echo $?` and `scripts/package-check.sh > $SCRATCH/package.log 2>&1; echo $?`. Expected: 0 and 0. If the one-shot workspace test is killed, run it per crate. Then the PostgreSQL suites for `rakka-agent-postgres` and `rakka-a2a` against a throwaway container on a spare port, never the running ones.
- [ ] **Step 6: Run the two examples** that drive agents through faults: `cargo run -p rakka-example-multi-pod-agent-fault-soak` and `cargo run -p rakka-example-continuous-goal-acceptance`. Expected: exit 0, with the output their READMEs document.
- [ ] **Step 7: Write the spec's "As built"** section, listing only where the build differs from the design. Commit `Document that a failed run ends its task (issue #254)`.
