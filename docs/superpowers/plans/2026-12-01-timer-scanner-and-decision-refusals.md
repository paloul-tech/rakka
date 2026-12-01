# One failing timer, one refused decision: implementation plan (issue #241)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** a timer that cannot fire no longer stops `AgentTimerScanner` for every run, and a refused human decision is no longer stranded in the run's inbox.

**Architecture:**
- **The scanner** (`timers.rs`) reloads its store each pass and walks its own workflow's due timers. It records each failure and keeps going, and treats a lost compare-and-set on a mark as contention.
- **`submit_decision`** (`checkpoints.rs`):
  - it looks for an existing inbox entry by reading;
  - it checks a new decision before writing it, using a crate-private pre-check shared with `AgentStepRunner::resolve_human_checkpoint` (`runner.rs`);
  - it re-drives a stored decision that is still `Pending`;
  - it marks an applied decision `Completed`.

**Tech Stack:** Rust 1.88 (MSRV), tokio tests, `rakka-persistence` in-memory stores, `rakka-workflow` durable inbox.

**Spec:** `docs/superpowers/specs/2026-12-01-timer-scanner-and-decision-refusals-design.md` (committed `260472c4`). Read it before starting. The plan argues from it, and section references (§) are to it.

## Global Constraints

- MSRV 1.88. `cargo clippy --workspace --all-targets --all-features -- -D warnings` must stay clean. Every public item needs a doc comment (`missing_docs`), and `unsafe_code` is forbidden.
- **No durable shape change.** No field, status or variant is added to `AgentTimerEntry`, `AgentTimerStatus`, `AgentTimerStoreState`, `AgentRunState`, `HumanCheckpoint` or the inbox entry. `InboxStatus::Completed` already exists and is the only new value written.
- **No new error codes or variants.** Failures reuse `AgentTimerError` and `AgentHumanCheckpointError`. The key-reuse refusal is `AgentHumanCheckpointError::InvalidDecision { field: "checkpoint_id", reason: "command id or deduplication key was already used for another command" }` (code `invalid-human-decision`).
- **Metric labels.**
  - `rakka.agent_workflow.timers` failures: `outcome="failed"`, `detail=<AgentTimerError::code()>`, `timer_status="pending"`.
  - `rakka.agent_workflow.human.checkpoints` re-drive: `operation="decision"`, `outcome=<resolved status label>`, `detail="redriven"`.
- **Source break allowed for one type only:** `AgentTimerScan` gains `pub failed: Vec<AgentTimerFailure>`. Do not add `#[non_exhaustive]`.
- **Disk.** Run `cargo clean` between tasks, at the task boundary only, never while a subagent's cargo run may be live. Run tests per crate (`-p rakka-agent-workflow`).
- **Validation.** Run `scripts/validate.sh` in the background with its output redirected to a file, and read the exit code from the file. Never report it from a pipe.
- No publishing of any crate or artifact.

## Review Focus

1. **Several failing timers ahead of the batch bound.** The good timers behind them still fire in the same pass. Owned by Task 1, test `failures_never_fill_the_batch`.
2. **A timer whose run is on another definition version.** It is refused every pass and stays `Pending`, and its `TimerFired` inbox entry is written once, not once per pass. Owned by Task 1, test `run_on_another_definition_version_fails_every_pass`.
3. **A decision stranded on an *escalated* checkpoint.** Escalated counts as waiting, so it is re-driven. Owned by Task 5, test `stranded_decision_on_escalated_checkpoint_is_redriven`.
4. **A resend after a different decision already resolved the checkpoint.** It is a plain duplicate, with no transition and no error, carrying the checkpoint as resolved. Owned by Task 5, test `resend_after_another_decision_won_is_a_plain_duplicate`.
5. **A decision for a run with no state.** It is refused `missing-run-state` and leaves no inbox record. Owned by Task 3, test `decision_for_run_without_state_records_nothing`.

---

### Task 1: The scanner keeps going past a failing timer

**Files:**
- Modify: `crates/rakka-agent-workflow/src/timers.rs`. This covers `scan_due` (`:777-796`), `fire_timer` (`:798-829`), `resume_waiting_run` (`:831-851`), `AgentTimerScan` (`:877-890`) and the module doc (`:1-5`).
- Modify: `crates/rakka-agent-workflow/src/lib.rs:325-329` and the facade prelude list near `:443`. Export `AgentTimerFailure` next to `AgentTimerFiring` in both.
- Test: `crates/rakka-agent-workflow/tests/timers.rs`.

**Interfaces:**
- Produces:
  - `pub struct AgentTimerFailure { pub timer: AgentTimerEntry, pub error: AgentTimerError }`, deriving `Debug, Clone, PartialEq, Eq`. `timer` is the entry as the pass read it.
  - `AgentTimerScan.failed: Vec<AgentTimerFailure>`, in due order.
  - A private `fn deliver(&self, entry, now) -> AgentTimerResult<(AgentInboxAcceptance, Option<AgentRunTransition>)>` on the scanner. It reads the run, accepts `TimerFired` and resumes, and does no timer-store write. Task 2 wraps the mark that follows it.

- [ ] **Step 1: Write the failing tests** in `tests/timers.rs`. Reuse its `put_run_in_timer_wait`, `timer`, `workflow` and `ts` helpers. Each scanner is built once and kept across passes.

```rust
#[tokio::test]
async fn failing_timer_does_not_stop_later_timers() {
    // timer-a due 400 for run-missing (no state); timer-b due 500 for run-live (WaitingForTimer).
    // clock 600, InMemoryMetricsRecorder, batch 8.
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.fired.len(), 1);
    assert_eq!(scan.fired[0].timer.timer_id, AgentTimerId::new("timer-b"));
    assert_eq!(scan.failed.len(), 1);
    assert_eq!(scan.failed[0].timer.timer_id, AgentTimerId::new("timer-a"));
    assert_eq!(scan.failed[0].error.code(), "missing-run-state");
    assert_eq!(recover_run(&workflow, &run_store, &run_live).await.status, AgentRunStatus::Running);
    let again = scanner.scan_due().await.expect("second pass should complete");
    assert!(again.fired.is_empty());
    assert_eq!(again.failed[0].timer.timer_id, AgentTimerId::new("timer-a"));
    // timer-a is still Pending in a freshly recovered AgentTimerStore.
    // metrics: a METRIC_AGENT_TIMERS observation with ("outcome","failed"), ("detail","missing-run-state"), ("timer_status","pending").
}

#[tokio::test]
async fn failures_never_fill_the_batch() {
    // three timers due 300/310/320 for runs with no state, two due 400/410 for waiting runs; batch 2.
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.fired.len(), 2);   // both good timers fire in the first pass
    assert_eq!(scan.failed.len(), 3);
    assert_eq!(scan.due_timer_count, 5);
    assert!(!scan.backpressure_limited);
}

#[tokio::test]
async fn long_lived_scanner_reads_timers_scheduled_after_its_first_pass() {
    // The issue's probe as a test.
    // timer-a due 300 (run-a) and timer-c due 700 (run-c) are scheduled; the scanner is built; pass at 200 fires nothing.
    // Then a second AgentTimerStore handle on the same backend schedules timer-b due 400 (run-b).
    // A pass at 500 fires timer-a and timer-b, with failed empty.
    // A pass at 800 fires timer-c. All three runs end Running.
}

#[tokio::test]
async fn other_workflow_timers_are_left_alone() {
    // A timer due 300 whose workflow_id is "workflow-other" (run in no particular state),
    // and a timer due 400 for this workflow's waiting run; batch 1.
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.fired.len(), 1);
    assert!(scan.failed.is_empty());
    assert_eq!(scan.due_timer_count, 1);
    // the other workflow's timer is still Pending.
}

#[tokio::test]
async fn missing_run_timer_writes_no_inbox_entry() {
    // one timer for run-missing; after the pass, AgentRunInbox for run-missing
    // recovers with no entry for message id "timer-fired:<timer id>".
}

#[tokio::test]
async fn run_on_another_definition_version_fails_every_pass() {
    // run started with workflow() at definition "v1" and put in a timer wait;
    // scanner built with the same workflow_id but definition_version "v2".
    // Two passes: each has failed[0].error.code() == "workflow-mismatch", no firing, timer Pending,
    // and the run's inbox holds exactly one TimerFired entry.
}
```

- [ ] **Step 2: Run them and see them fail.** Run `cargo test -p rakka-agent-workflow --test timers`. Expected: compile errors on `scan.failed`, then (once the field exists) the `?` path returns `Err` and the long-lived test gets `revision-conflict`.

- [ ] **Step 3: Implement.** In `timers.rs`:
  - **The pass.** `scan_due` calls `self.timers.recover(now).await?` first. It builds the due list from `self.timers.state()?`: pending timers with `is_due(now)` and `workflow_id == self.workflow.workflow_id`, sorted `due_at, timer_id`, not truncated. `due_timer_count` is that list's length.
  - **The walk.** It stops when `fired.len() == max_batch_size`. It skips a listed timer that the current record no longer holds as `Pending`.
  - **Each timer.** It calls `deliver`. `Err(error)` becomes an `AgentTimerFailure`, recorded with `record_timer_metric("failed", error.code(), &entry, now)`, and the walk continues. `Ok` is followed by `self.timers.mark_fired(..).await?` (Task 2 replaces that `?`).
  - **`backpressure_limited`** is true when the walk stopped at the batch bound with listed timers it never visited.
  - **`deliver`** recovers the runner first and returns `MissingRunState` before any inbox write. It then accepts `TimerFired`, and resumes only a `WaitingForTimer` run. Keep the defensive `workflow_id` check in `deliver`.
  - **Docs.** Update the doc comments of `scan_due`, `AgentTimerScan` (`due_timer_count`, `backpressure_limited`, `failed`) and the module doc (§4: own workflow, keeps going, failure stays pending, operator cancels via `timers_mut().cancel_timer`).

- [ ] **Step 4: Run the tests and see them pass.** Run `cargo test -p rakka-agent-workflow --test timers`. Expected: all pass, including the three existing tests.

- [ ] **Step 5: Falsify each new test**, one at a time, and revert each:
  - restore `?` on the firing (the keep-going and no-batch-slot tests fail);
  - count failures toward the bound (`failures_never_fill_the_batch` fails);
  - drop the per-pass `recover` (the long-lived test fails);
  - drop the workflow filter (`other_workflow_timers_are_left_alone` fails);
  - put the inbox accept before the run read (`missing_run_timer_writes_no_inbox_entry` fails).

- [ ] **Step 6: Run the crate's other scanner users.** Run `cargo test -p rakka-agent-workflow --test load_backpressure_cardinality --test failure_injection --test workflow_registry`. Expected: pass.

- [ ] **Step 7: Commit.**

```bash
git add crates/rakka-agent-workflow/src/timers.rs crates/rakka-agent-workflow/src/lib.rs crates/rakka-agent-workflow/tests/timers.rs
git commit -m "A failing timer no longer stops the timer scanner (issue #241)"
```

### Task 2: A lost mark is contention, not a failure

**Files:**
- Modify: `crates/rakka-agent-workflow/src/timers.rs`, the mark after `deliver` in `scan_due`.
- Test: `crates/rakka-agent-workflow/tests/timers.rs`.

**Interfaces:**
- Consumes: Task 1's `deliver` and `AgentTimerFailure`.
- Produces: a private `async fn mark_after_firing(&mut self, entry: &AgentTimerEntry, now) -> AgentTimerResult<Result<AgentTimerEntry, AgentTimerError>>`. The outer `Err` is a failed reload, which ends the pass. The inner `Err` is a failure of this timer.

- [ ] **Step 1: Write a test store and the failing tests.** In `tests/timers.rs`, add a `FailingCasStore<S>`, a `DurableStateStore<S>` that wraps an `InMemoryDurableStateStore<S>` with shared `Arc` counters:
  - `arm(skip: usize, fail: usize)` lets the next `skip` compare-and-sets through, then fails the next `fail` with `DurableError::store("failing-cas", "injected compare-and-set failure")`, without touching the inner store;
  - `mark_fired_before_next_cas(timer_id)` (timer-store only): on the next compare-and-set, before delegating, a fresh `AgentTimerStore` over the inner store marks `timer_id` fired. The delegated write then loses its compare-and-set for real.

  `load` and `delete` delegate.

```rust
#[tokio::test]
async fn lost_mark_is_retried_on_a_fresh_record() {
    // timer-a (400) and timer-b (500), both runs waiting; store.arm(0, 1).
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.fired.len(), 2);
    assert!(scan.failed.is_empty());
    // both timers Fired in a fresh AgentTimerStore.
}

#[tokio::test]
async fn twice_lost_mark_is_a_failure_and_the_pass_goes_on() {
    // same setup; store.arm(0, 2).
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.failed.len(), 1);
    assert_eq!(scan.failed[0].timer.timer_id, AgentTimerId::new("timer-a"));
    assert_eq!(scan.fired.len(), 1);
    assert_eq!(scan.fired[0].timer.timer_id, AgentTimerId::new("timer-b"));
    // run-a is Running (it resumed before the mark was lost); timer-a stays Pending.
    let next = scanner.scan_due().await.expect("next pass should complete");
    assert_eq!(next.fired.len(), 1);              // timer-a only gets marked now
    assert!(next.fired[0].transition.is_none());  // the run is no longer waiting
    assert!(next.fired[0].inbox_acceptance.is_duplicate());
}

#[tokio::test]
async fn timer_marked_by_another_writer_is_not_a_failure() {
    // timer-a (400), run waiting; store.mark_fired_before_next_cas("timer-a").
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert!(scan.failed.is_empty());
    assert_eq!(scan.fired.len(), 1);
    assert_eq!(scan.fired[0].timer.status, AgentTimerStatus::Fired);
    // the backend's revision moved exactly once after the other writer's write:
    // the scanner wrote nothing more.
}
```

- [ ] **Step 2: Run them and see them fail.** Run `cargo test -p rakka-agent-workflow --test timers`. Expected: Task 1's `?` on the mark ends the pass with `Err`.

- [ ] **Step 3: Implement `mark_after_firing`.**
  - It calls `mark_fired`. On any error it reloads (`self.timers.recover(now).await?`), then reads the timer on the fresh record:
    - **missing:** `Err(TimerNotFound)`;
    - **`Fired` or `Cancelled`:** `Ok(stored entry)`, with no write;
    - **`Pending`:** `mark_fired` once more.
  - If that second mark fails, it reloads once more (`?`) so later pending checks read a fresh record, then returns the inner `Err(error)`.
  - `scan_due` pushes an `Ok` into `fired` and an inner `Err` into `failed` (with the metric).
  - Document the §4 contention rule and "several scanners are tolerated" on `scan_due`.

- [ ] **Step 4: Run the tests and see them pass.** Run `cargo test -p rakka-agent-workflow --test timers`.

- [ ] **Step 5: Falsify each test**, one at a time, and revert each:
  - drop the reload (the retry loses again, and the first test fails);
  - drop the retry (the first test fails);
  - mark unconditionally after the reload (the other-writer test sees an extra revision).

- [ ] **Step 6: Commit.**

```bash
git add crates/rakka-agent-workflow/src/timers.rs crates/rakka-agent-workflow/tests/timers.rs
git commit -m "Treat a lost timer mark as contention (issue #241)"
```

### Task 3: A new decision is checked before the inbox write

**Files:**
- Modify: `crates/rakka-agent-workflow/src/runner.rs`. This covers `resolve_human_checkpoint` (`:595-662`) and `persist_transition` (`:1163-1188`).
- Modify: `crates/rakka-agent-workflow/src/checkpoints.rs`, `submit_decision` (`:528-591`).
- Test: `crates/rakka-agent-workflow/tests/human_checkpoints.rs`.

**Interfaces:**
- Produces, in `runner.rs`:
  - `fn human_decision_next_state(&self, checkpoint_id: &HumanCheckpointId, resolved_status: HumanCheckpointStatus, resolved_by: Option<PrincipalRef>, now: AgentTimestampMillis) -> AgentRunEngineResult<(AgentRunStatus, Revision, AgentRunState)>`. Every check `resolve_human_checkpoint` makes today, in today's order and with today's errors. It returns the previous status, the expected revision and the next state.
  - `fn check_transition_write(&self, next_state: &AgentRunState) -> AgentRunEngineResult<()>`. These are `persist_transition`'s checks moved out: `validate_workflow_fields` plus the stored and next graph-schema checks. `persist_transition` calls it.
  - `pub(crate) fn check_human_checkpoint_resolution(&self, checkpoint_id, resolved_status, resolved_by, now) -> AgentRunEngineResult<()>`, which is both of the above with no write.
  - `resolve_human_checkpoint` becomes `human_decision_next_state` followed by `persist_transition`.
- Produces, in `checkpoints.rs`: a private `fn existing_decision_entry(inbox: &AgentRunInbox<..>, command: &AgentCommand) -> AgentHumanCheckpointResult<Option<InboxEntry>>`. It looks up by `WorkflowMessageId::new(command id)`, then by `DeduplicationKey`, through `inbox.inner().state()?`. Task 5 builds on it.

- [ ] **Step 1: Write the failing tests.** Add a helper `inbox_entry(workflow_store, clock, run_id, command_id) -> Option<InboxEntry>` that recovers an `AgentRunInbox` and reads `inner().state()?.inbox_entry(&WorkflowMessageId::new(command_id))`.

```rust
#[tokio::test]
async fn decision_not_offered_records_nothing_and_corrected_resend_applies() {
    // open checkpoint (approve/reject); submit "maybe" (Approved) under "decision-1".
    let error = runtime.submit_decision(maybe).await.expect_err("maybe is not offered");
    assert_eq!(error.code(), "invalid-human-decision");
    assert!(inbox_entry(.., "decision-1").await.is_none());
    let applied = runtime.submit_decision(approve_under_decision_1).await.expect("corrected resend applies");
    assert!(applied.inbox_acceptance.is_accepted());
    assert!(applied.transition.is_some());
}

#[tokio::test]
async fn missing_required_comment_records_nothing_and_resend_with_comment_applies() {
    // a checkpoint whose "reject" option has requires_comment: true;
    // "reject" without payload_ref is refused invalid-human-decision with no entry;
    // the same command id with .payload_ref(..) applies.
}

#[tokio::test]
async fn decision_for_resolved_checkpoint_records_nothing() {
    // "decision-1" approves; then "decision-2" (different id) rejects the same checkpoint:
    // refused invalid-human-decision (checkpoint is not open) and no entry for "decision-2".
}

#[tokio::test]
async fn decision_for_run_not_waiting_records_nothing() {
    // open the checkpoint, then AgentStepRunner::request_cancellation moves the run to Cancelling
    // with the checkpoint still Open; "decision-1" is refused as AgentHumanCheckpointError::RunEngine { .. }
    // and leaves no entry.
}

#[tokio::test]
async fn decision_for_run_without_state_records_nothing() {
    // no run started; "decision-1" is refused "missing-run-state" and leaves no entry.
}
```

- [ ] **Step 2: Run them and see them fail.** Run `cargo test -p rakka-agent-workflow --test human_checkpoints`. Expected: each refused submission leaves an entry, and each corrected resend is a duplicate.

- [ ] **Step 3: Implement the runner split.** Make `human_decision_next_state`, `check_transition_write` and `check_human_checkpoint_resolution` as in Interfaces. No guard is copied: `resolve_human_checkpoint` and the pre-check share the same two functions.

- [ ] **Step 4: Implement the new `submit_decision` order** (§5 steps 1-3):
  1. Shape: `human_decision_command`.
  2. Read: recover the runner and the inbox.
  3. If `existing_decision_entry` finds an entry, answer as today: a duplicate with no transition, `checkpoint: None`, and the `"duplicate"` metric. Task 4 and Task 5 change this branch.
  4. Otherwise check, in this order: the run exists (`MissingRunState`); the checkpoint is found (`CheckpointNotFound`); `validate_decision_for_checkpoint`; `runner.check_human_checkpoint_resolution(..)`.
  5. Accept. If the accept answers duplicate, take the step 3 branch.
  6. Resolve as today.

  Update `submit_decision`'s doc comment.

- [ ] **Step 5: Run the tests and see them pass.** Run `cargo test -p rakka-agent-workflow --test human_checkpoints --test step_runner --test graph_schema_gate`. Expected: pass. `graph_schema_gate` covers the moved `persist_transition` checks.

- [ ] **Step 6: Falsify each refusal test** by moving that check after the accept. The test fails, then revert.

- [ ] **Step 7: Commit.**

```bash
git add crates/rakka-agent-workflow/src/runner.rs crates/rakka-agent-workflow/src/checkpoints.rs crates/rakka-agent-workflow/tests/human_checkpoints.rs
git commit -m "Check a human decision before the inbox accepts it (issue #241)"
```

### Task 4: An applied decision is marked done, and a duplicate shows the checkpoint

**Files:**
- Modify: `crates/rakka-agent-workflow/src/checkpoints.rs`. This covers `submit_decision`, `AgentHumanDecisionResult` docs (`:386-395`) and `AgentHumanDecisionHttpResponse` docs (`:671-697`).
- Test: `crates/rakka-agent-workflow/tests/human_checkpoints.rs`.

**Interfaces:**
- Consumes: Task 3's `submit_decision` order.
- Produces: a private `async fn mark_decision_applied(&self, message_id: &WorkflowMessageId) -> bool`. It moves the entry to `InboxStatus::Completed` through `inbox.inner_mut().transition_inbox`. After a failure it re-recovers a fresh inbox and tries once more. It returns whether the entry was marked and never returns an error. Task 5 calls it after a re-drive.

- [ ] **Step 1: Write the failing tests.** Add `FailingCasStore<S>` to this file with `arm(skip, fail)` as in Task 2, plus a generic `runtime` builder over any run and workflow store.

```rust
#[tokio::test]
async fn applied_decision_entry_is_marked_completed() {
    // approve under "decision-1": the entry's status() is InboxStatus::Completed.
}

#[tokio::test]
async fn failed_completion_mark_still_reports_applied_decision() {
    // workflow store wrapped; after opening, workflow_store.arm(1, 2):
    // the accept passes, the mark and its retry fail.
    let applied = runtime.submit_decision(approve).await.expect("decision applies");
    assert!(applied.transition.is_some());
    // the entry's status() is InboxStatus::Pending; the run is Running.
    // A second run with arm(1, 1): the retry marks it Completed.
}
```

  Extend `checkpoint_opens_schedules_approval_and_decision_resumes_run`: the duplicate's `checkpoint` is `Some` with status `Approved`.

- [ ] **Step 2: Run them and see them fail.** Run `cargo test -p rakka-agent-workflow --test human_checkpoints`.

- [ ] **Step 3: Implement.**
  - After a successful resolve, call `mark_decision_applied` with the entry's message id.
  - In the duplicate branch, set `checkpoint` to the run's checkpoint with the submission's checkpoint id, as the run now holds it, or `None` if the run or the checkpoint is gone.
  - Update the docs: `transition` and `checkpoint` on `AgentHumanDecisionResult`, and `duplicate`/`resumed`/`checkpoint_status` on the HTTP response, which can now be both duplicate and resumed.

- [ ] **Step 4: Run the tests and see them pass.** Same command. Also run `cargo test -p rakka-agent-workflow --test runtime_snapshots --test failure_injection`, since the snapshot's `recoverable_command_count` may move. If an assertion counts an applied decision as recoverable, update it and note it for the compatibility entry.

- [ ] **Step 5: Falsify:**
  - drop the mark (the Completed test fails);
  - return an error when the mark fails (the failed-mark test fails);
  - drop the retry (the `arm(1, 1)` half fails).

- [ ] **Step 6: Commit.**

```bash
git add crates/rakka-agent-workflow/src/checkpoints.rs crates/rakka-agent-workflow/tests/human_checkpoints.rs
git commit -m "Mark an applied human decision completed (issue #241)"
```

### Task 5: A duplicate re-drives the stored decision

**Files:**
- Modify: `crates/rakka-agent-workflow/src/checkpoints.rs`, the duplicate branch of `submit_decision`.
- Test: `crates/rakka-agent-workflow/tests/human_checkpoints.rs`.

**Interfaces:**
- Consumes:
  - `existing_decision_entry` (Task 3);
  - `mark_decision_applied` (Task 4);
  - `check_human_checkpoint_resolution` and `resolve_human_checkpoint` (Task 3).
- Produces:
  - a private `fn stored_decision(entry: &InboxEntry) -> Option<(AgentCommand, HumanCheckpointId, String, Option<HumanCheckpointStatus>)>`. It decodes the payload with `serde_json::from_slice::<AgentCommand>` and returns `None` unless the command is `HumanDecisionSubmitted`. The status comes from the `"decision_status"` attribute through a private `fn resolvable_status_from_label(&str) -> Option<HumanCheckpointStatus>` (`approved`, `rejected`, `edited`, `cancelled`).
  - a private `fn submission_from_stored(command: &AgentCommand, ...) -> AgentHumanDecisionSubmission`, so `validate_decision_for_checkpoint` runs on the stored decision and payload ref.

- [ ] **Step 1: Write the failing tests.** Use the Task 4 `FailingCasStore` on the run store, armed after the checkpoint opens, so the resolve's compare-and-set fails once.

```rust
#[tokio::test]
async fn resend_after_revision_conflict_applies_the_stranded_decision() {
    // run_store.arm(0, 1); approve under "decision-1" errs (RunEngine/persistence) with the entry Pending.
    let resent = runtime.submit_decision(approve_decision_1).await.expect("resend re-drives");
    assert!(resent.inbox_acceptance.is_duplicate());
    assert!(resent.transition.is_some());
    assert_eq!(resent.checkpoint.unwrap().status, HumanCheckpointStatus::Approved);
    // entry now Completed; metrics hold ("detail","redriven").
}

#[tokio::test]
async fn redrive_applies_the_stored_decision_not_the_resent_one() {
    // stranded "approve"/Approved under "decision-1"; resend "reject"/Rejected under "decision-1".
    // checkpoint ends Approved.
}

#[tokio::test]
async fn resend_under_same_deduplication_key_redrives() {
    // stranded under command "decision-1" with key "dedupe-decision-1";
    // resend under command "decision-2" whose durability carries key "dedupe-decision-1"
    // -> duplicate_reason() == Some(DeduplicationKey), transition Some.
}

#[tokio::test]
async fn key_reused_for_another_checkpoint_is_refused() {
    // "decision-1" applied to checkpoint-a; run back to Running; checkpoint-b opened;
    // a decision for checkpoint-b under "decision-1" is refused invalid-human-decision,
    // checkpoint-b stays Open, and no entry other than decision-1's exists.
}

#[tokio::test]
async fn reused_checkpoint_id_after_compaction_does_not_redrive_old_decision() {
    // approve checkpoint c under "decision-1" (entry Completed); compact the stored run with
    // AgentRetentionPolicy::new().max_terminal_checkpoints(0) via compact_agent_run_state and
    // run_store.compare_and_set(&agent_run_persistence_id(&run_id), revision, compacted.run_state);
    // open c again, with an approval request whose effect id and outbox deduplication key
    // differ from the first opening's (approval_request derives both from the checkpoint id);
    // resend "decision-1" with "reject".
    let resent = runtime.submit_decision(reject_decision_1).await.expect("plain duplicate");
    assert!(resent.inbox_acceptance.is_duplicate());
    assert!(resent.transition.is_none());
    assert_eq!(resent.checkpoint.unwrap().status, HumanCheckpointStatus::Open);
}

#[tokio::test]
async fn older_build_entry_with_disallowed_decision_is_refused_on_resend() {
    // accept human_decision_command("maybe" under "decision-1") straight into AgentRunInbox,
    // as an older build would have. Submitting "decision-1" is refused invalid-human-decision;
    // "approve" under "decision-2" resolves.
}

#[tokio::test]
async fn stranded_decision_on_escalated_checkpoint_is_redriven() {
    // escalate_checkpoint, then strand approve via run_store.arm(0, 1); the resend resolves it.
}

#[tokio::test]
async fn resend_after_another_decision_won_is_a_plain_duplicate() {
    // strand approve under "decision-1"; "decision-2" rejects and applies;
    // resend "decision-1": duplicate, transition None, checkpoint Rejected, no error.
}
```

- [ ] **Step 2: Run them and see them fail.** Run `cargo test -p rakka-agent-workflow --test human_checkpoints`. Expected: each re-drive answers a plain duplicate, and key reuse answers `Ok`.

- [ ] **Step 3: Implement §5 step 4 in the duplicate branch:**
  - **Key reuse.** If `stored_decision` is `None`, or the stored checkpoint id is not the submission's, refuse with the Global Constraints `InvalidDecision` and write nothing.
  - **Re-drive.** Re-drive when all of these hold: the entry's `status()` is `InboxStatus::Pending`; the stored status resolves; the run is `WaitingForHuman` with `pending_human_checkpoint` equal to that id; and the checkpoint is `Open` or `Escalated`. The re-drive builds the stored submission, runs `validate_decision_for_checkpoint` and `check_human_checkpoint_resolution`, and resolves with the stored status and the stored `metadata.principal`. It then calls `mark_decision_applied`, records wait latency and the `"redriven"` metric, and returns the duplicate acceptance with `Some(transition)` and the resolved checkpoint.
  - **Otherwise** answer the Task 4 duplicate.
  - Document the re-drive and the key-reuse refusal on `submit_decision`.

- [ ] **Step 4: Run the tests and see them pass.** Run `cargo test -p rakka-agent-workflow --test human_checkpoints`.

- [ ] **Step 5: Falsify**, one at a time, and revert each:
  - answer every duplicate as today (the conflict, dedup-key and escalated tests fail);
  - resolve with the resent submission (the stored-wins test fails);
  - drop the `Pending` condition (the compaction test fails);
  - drop the key-reuse refusal (its test fails);
  - skip `validate_decision_for_checkpoint` on the re-drive (the older-build test fails).

- [ ] **Step 6: Commit.**

```bash
git add crates/rakka-agent-workflow/src/checkpoints.rs crates/rakka-agent-workflow/tests/human_checkpoints.rs
git commit -m "Re-drive a stranded human decision on resend (issue #241)"
```

### Task 6: Compatibility notes, changelog, validation

**Files:**
- Modify: `docs/rakka-compatibility.md`. Add a new entry after the issue #71 item 5 entry (`:1518`).
- Modify: `CHANGELOG.md`, under `## Unreleased` → `### Fixed` (`:76`).
- Modify: the design doc. Add a §10 "As built" recording any departure from §4-§5, and the falsification results.

- [ ] **Step 1: Write the compatibility entry** in the house form, as in the #233 and #228 entries. Its opening line:

  > This is behaviour-breaking for `AgentTimerScanner` and `AgentHumanCheckpointRuntime::submit_decision`, and source-breaking for `AgentTimerScan`. **No durable field, status, schema version, error code or error variant is added, and no record changes shape.**

  Then cover §7's points:
  - **What was wrong:** both hazards, plus the stale read.
  - **What changes:** the scanner pass rules, and the decision order, re-drive, key-reuse refusal and `Completed` mark.
  - **What a host meets:** nothing, since rakka.host uses neither type.
  - **Mixed builds and rollback:**
    - older builds keep both hazards;
    - an older build reads `Completed` and ignores it;
    - the §9 residual applies to entries an older build applied;
    - `recoverable_command_count` stops counting applied decisions;
    - this build lifts #233's "no newer-stamped run in a run-level timer wait or awaiting a decision" caveat for builds from here on.
  - **Not covered:** the cancel/fire race, a late re-fire resuming a newer timer wait, and the graph bridge's decision path.

  Leave #233's entry as written.

- [ ] **Step 2: Write the changelog bullet.** Add one bullet under `### Fixed` naming issue #241, pointing to the design doc and the compatibility notes.

- [ ] **Step 3: Check the docs build.** Run `cargo doc -p rakka-agent-workflow --no-deps 2>&1 | grep -i warn`. Expected: no new warnings from this branch's doc comments. Do not add `-D warnings` to the doc build.

- [ ] **Step 4: Validate.** Run `scripts/validate.sh > "$SCRATCH/validate.log" 2>&1; echo "VALIDATE_EXIT=$?" >> "$SCRATCH/validate.log"` in the background and wait for the notification. Expected: `VALIDATE_EXIT=0`. If the workspace test step is killed under load, run per crate and report which steps ran.

- [ ] **Step 5: Commit.**

```bash
git add docs/rakka-compatibility.md CHANGELOG.md docs/superpowers/specs/2026-12-01-timer-scanner-and-decision-refusals-design.md
git commit -m "Document the timer scanner and decision refusal fixes (issue #241)"
```
