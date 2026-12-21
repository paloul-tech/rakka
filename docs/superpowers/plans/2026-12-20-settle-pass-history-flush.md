# A settle pass publishes everything it records: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A task's settle pass that succeeds returns with no history left to publish, whichever of its steps recorded the rows, and counts every row it published (issue #272).

**Architecture:** `AgentTaskEntityStore::settle_side_effects` (`crates/rakka-agent/src/task.rs`) publishes history before its reply drive, and again after its ended-run step only when that step committed. The second publish becomes unconditional and moves after the pass's last committing step. `flush_history` already writes nothing when nothing is pending, so a quiet pass costs nothing more. The headroom fence (`require_history_headroom`) also publishes, at the top of the pass and inside the ended-run step. It now returns how many rows it published, and the pass counts them.

**Tech Stack:** Rust 1.88 (MSRV), tokio tests, the crate's in-process test kit (`CrashingStateStore`, `InProcessExchangeTransport`, `ExchangeFault`).

**Spec:** `docs/superpowers/specs/2026-12-20-settle-pass-history-flush-design.md` (approved 2026-12-20).

## Global Constraints

- No durable change: no new field, enum variant, schema version or error code.
- No write on a pass with nothing to publish.
- Keep the publish before the drive. It frees room in the pending history for the drive's settlements.
- A pass that fails part-way keeps today's behaviour: it fails with what it committed on record, and the owed rows wait for a pass that someone runs.
- Every public item keeps a doc comment. `cargo clippy --workspace --all-targets --all-features -- -D warnings` must pass.
- The repository is public: no host, customer or person named in code, tests or docs.
- `scripts/validate.sh` passes before the branch is called done.

## Review Focus

1. **The owner is lost around the publish after the drive.** Expected: the end stays on record, and the next pass publishes the owed rows once, with no duplicate in the history. Pinned by `an_end_its_lost_owner_did_not_publish_is_published_by_the_next_pass` (Task 1).
2. **A quiet pass.** Expected: no store write. Already pinned by `a_healthy_root_writes_nothing_on_its_settle_pass` (`refused_epoch_creation.rs`), which must stay green unchanged.
3. **`history_flushed` on a pass that ends a task.** Expected: it equals the rows the history gained. Pinned by `the_pass_that_ends_a_task_on_a_refusal_publishes_its_end` (Task 1).
4. **A pass that starts with 30 or more rows owed,** so its headroom fence publishes them. Expected: `history_flushed` counts them too. Pinned by `a_pass_counts_the_rows_its_headroom_fence_published` (Task 1).
5. **Rows recorded after the drive by a step other than the drive** (`settle_owed_epoch_ends`). Expected: published by the same pass. Pinned by the reworked `more_refusals_than_one_write_may_record_settle_across_passes` (Task 1).

**Left out on purpose:**
- **The reason for keeping the publish before the drive.** This issue doesn't change that publish, and its reason (room for the drive's settlements) is older than the issue. A test for it belongs to the change that would remove it.
- **The fence inside `act_on_ended_run`.** Its count is not tested on its own. Reaching it needs the drive and the epoch ends to record 30 or more rows in one pass on a task that owes a run end. It shares the return path the top-of-pass fence's test exercises.

---

### Task 1: Publish at the end of the settle pass, and count every publish

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - `require_history_headroom` (about line 15175);
  - the doc comment of `settle_side_effects` (about line 15193), its fence call (about 15222), its first publish (about 15242), and the comment and conditional publish after `act_on_ended_run` (about 15258-15263);
  - `act_on_ended_run` and its doc (about 15363-15398).
- Test: `crates/rakka-agent/tests/dependency_registry.rs`: three helpers and three new tests, appended at the end.
- Test: `crates/rakka-agent/tests/task_entity.rs`: one new test appended, and one comment plus its extra settle removed.
- Test: `crates/rakka-agent/tests/failed_run_ends_task.rs`: `a_pass_with_no_ended_run_publishes_once` flips.
- Test: `crates/rakka-agent/tests/refused_epoch_creation.rs`: `more_refusals_than_one_write_may_record_settle_across_passes` counts published rows.
- Test: `crates/rakka-agent/tests/agent_terminate.rs`: `a_failed_agent_read_skips_the_step_and_the_pass_completes` gets a new proof.

**Interfaces:**
- Consumes: nothing new. `AgentTaskProgress { history_flushed, settled, .. }` and `AgentTaskStatus` as they are.
- Produces (private to `task.rs`):
  - `async fn require_history_headroom(&mut self, now) -> AgentTaskResult<usize>`, the rows it published (0 when it had room). Its other callers (the command path, the exchange path and `make_local_progress`, about lines 13516, 14291, 14347) ignore the number.
  - `async fn act_on_ended_run(&mut self, now) -> AgentTaskResult<usize>`: the rows its own headroom fence published (0 when it does not act), replacing the `bool` nothing reads after this task.
- For Task 2: a settle pass that succeeds publishes every row it recorded, and `history_flushed` counts every row it published.

- [ ] **Step 1: Add the dependency-path tests** to the end of `crates/rakka-agent/tests/dependency_registry.rs`. The fixture's helpers (`fixture`, `creation`, `upstream_scope`, `task_scope`, `UPSTREAM`, `TASK`, `TENANT`, `AGENT_TASK_MAX_DEPENDENCIES`) are already in the file.

```rust
/// Creates the upstream and cancels it, as a person would.
async fn cancelled_upstream(fx: &Fixture) {
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(
        &upstream_scope(),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Cancellation,
                [TENANT, UPSTREAM, "operator"],
            )
            .expect("the operation id derives"),
            reason: "no longer needed".to_string(),
        },
    )
    .await
    .expect("the cancellation applies");
}

/// Creates the dependent with a default-policy edge to the upstream. Over a
/// cancelled upstream, the creation's settle pass ends the dependent in its
/// drive. Its last two writes are the settlement that ends the dependent and
/// the publish after the drive.
async fn create_the_dependent(fx: &Fixture) -> Result<(), String> {
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("{error:?}"))
}
```

A third helper, `async fn writes_of_the_creation() -> usize`: on a fresh `fixture()`, call `cancelled_upstream`, then `fx.tasks.reset_writes()`, then `create_the_dependent(..).expect(..)`, and return `fx.tasks.writes()`. The test store counts every task's writes, the upstream's included, so the lost-owner test takes its ordinals from this run, not from literals.

`a_dependent_its_receipt_ends_publishes_its_end_before_the_create_returns`, doc: "A dependent its registration's receipt cancels ends inside its creation's settle pass, and that pass publishes the end before the create returns: nobody owes an ended task another pass (issue #272)." Call `cancelled_upstream`, then `create_the_dependent(..).expect(..)`. Using `common::ended_run::{stored_state, task_history, unpublished}`, assert:

```rust
assert_eq!(state.task().expect("the dependent exists").status, AgentTaskStatus::Cancelled);
assert_eq!(unpublished(&state), [], "the pass that ended the task publishes its rows; published so far: {published:?}");
// and `published` (the kinds of `task_history`) contains
// AgentTaskHistoryKind::CancellationRequested and AgentTaskHistoryKind::Terminated
```

`an_end_its_lost_owner_did_not_publish_is_published_by_the_next_pass`. Doc: the owner is lost around the publish after the drive. That can happen after the settlement that ended the dependent (what an earlier build left on record), after the rows reached the history but before they were marked so, or after both. The next pass publishes what is owed, once (issue #272). The test runs a table:

```rust
let last = writes_of_the_creation().await;
for (nth, point, published, owed) in [
    (last - 1, CrashPoint::AfterWrite, 0, 2), // the end on record, nothing published
    (last, CrashPoint::BeforeWrite, 1, 2),    // the rows reached the history, not marked so
    (last, CrashPoint::AfterWrite, 1, 0),     // both
] {
    // fresh fixture(); cancelled_upstream; fx.tasks.crash_at(nth, point);
    // create_the_dependent(&fx).await.expect_err("the owner is lost");
    // fx.tasks.assert_crash_fired(nth, point); fx.tasks.survive();
}
```

For each row, assert:
- the dependent is `Cancelled`;
- `published` is the count of each of `CancellationRequested` and `Terminated` in the history;
- `unpublished(&state)` is `[CancellationRequested, Terminated]` when `owed == 2`, and `[]` when it is 0.

Then `fx.settle_task_at(&task_scope())` returns `history_flushed == owed`, nothing is pending afterwards, and the history holds each of the two kinds exactly once. Each message names `{point:?} at write {nth}`.

`a_pass_counts_the_rows_its_headroom_fence_published`, doc: "A pass that starts with more rows owed than leave room for one transition publishes them at its headroom fence, and counts them (issue #272)." The setup:
- create the task with `AGENT_TASK_MAX_DEPENDENCIES` dependencies on `upstream-{index}` tasks that do not exist;
- arm `fx.tasks.crash_at(1, CrashPoint::AfterWrite)` first, so the owner is lost right after the creation commits and its rows stay owed;
- `expect_err("the owner is lost")`, `assert_crash_fired`, `survive`.

Assert that more than `rakka_agent::AGENT_TASK_PENDING_HISTORY_CAPACITY - rakka_agent::AGENT_TASK_MAX_HISTORY_PER_TRANSITION` rows are owed, so the fence must publish. Then run one `fx.settle_task_at(&task_scope())`, and assert `progress.history_flushed` equals the rows the history gained, and nothing is pending afterwards.

- [ ] **Step 2: Add the assignment-path test** to the end of `crates/rakka-agent/tests/task_entity.rs`:

```rust
/// A cancel requested while the assignment is offered waits for the run's
/// answer. The settle pass whose drive gets the refusal ends the task, and
/// publishes that end before it returns, counting every row it published
/// (issue #272).
#[tokio::test]
async fn the_pass_that_ends_a_task_on_a_refusal_publishes_its_end() {
    let fx = Fixture::new(RunAcceptanceProbe::refusing());
    fx.instantiate_agent().await;

    // The assignment never reaches the run, on the creation's pass and on the
    // cancel's.
    fx.run_transport.inject(ExchangeFault::LoseEnvelope);
    applied(fx.apply(create_command(Vec::new())).await);
    fx.run_transport.inject(ExchangeFault::LoseEnvelope);
    applied(
        fx.apply(AgentTaskEntityCommand::Cancel {
            operation_id: operation(AgentOperationKind::Cancellation, "1"),
            reason: "the customer withdrew the ticket".to_string(),
        })
        .await,
    );
    assert!(
        !fx.snapshot().await.status.is_terminal(),
        "the cancel waits for the run's answer"
    );

    let published = fx.history_entries().await.len();
    let progress = fx.try_settle().await.expect("the task settles");
    // then: status Cancelled; load_agent_task_state(..).pending_history() is empty;
    // progress.history_flushed == fx.history_kinds().await.len() - published;
    // the kinds contain AssignmentReleased and Terminated.
}
```

- [ ] **Step 3: Rework the three tests that relied on rows waiting a pass, and the stale comment.**
  - **`failed_run_ends_task.rs`:**
    - rename `a_pass_with_no_ended_run_publishes_once` to `the_pass_that_delivers_an_assignment_publishes_its_acceptance`;
    - doc: "The pass that delivered this assignment publishes the row of its acceptance itself, though it acted on no ended run: a pass leaves nothing for a later one to publish (issue #272)";
    - after `start`, assert the status is `InProgress`, `unpublished(&stored_state(&fx).await) == []`, and `history_count(&fx, AgentTaskHistoryKind::AssignmentAccepted).await == 1`.
  - **`refused_epoch_creation.rs`, `more_refusals_than_one_write_may_record_settle_across_passes`:**
    - after the first pass, assert `state.pending_history().is_empty()`, with the message "the pass publishes the settlements it recorded (issue #272)";
    - compute `recorded` as `refusal_entries(&fx).await.len()`, not from the pending rows;
    - replace the `for _ in 0..2` loop of later passes with a single pass, so the test also proves that pass publishes its own settlements;
    - the other assertions stay.
  - **`agent_terminate.rs`, `a_failed_agent_read_skips_the_step_and_the_pass_completes`:**
    - replace `in_progress_world(&fx)` and the pending-rows proof with: `fx.instantiate_agent()`; `fx.run_transport.inject(rakka_agent::testkit::ExchangeFault::LoseReply)`; `fx.create_task()`; assert the status is `Assigned`; `fx.terminate_agent()`;
    - comment: the run accepts its assignment and the reply is lost, so the task still owes the exchange. Settling its reply is a step after the skipped read, and that settlement and the row it publishes are the proof the pass ran on past the skip;
    - replace the `history_flushed == pending` assertion with `progress.settled == 1`, `progress.history_flushed == 1`, and `history_count(&fx, AgentTaskHistoryKind::AssignmentAccepted).await == 1`;
    - the rest stays: no cancellation, status `InProgress`, then the next pass reads the terminated agent.
  - **`task_entity.rs`, `a_settlement_is_stamped_when_it_commits_not_when_its_envelope_was_created`:** replace the comment "The settlement's history row is recorded by the drive, after the pass's flush; one more pass carries it to the sink." and the `fx.settle().await` after it with the single comment "The pass that settled the acceptance published its row too."

- [ ] **Step 4: Run the tests and see them fail**

Run: `cargo test --no-fail-fast -p rakka-agent --test agent_terminate --test dependency_registry --test task_entity --test failed_run_ends_task --test refused_epoch_creation -- a_failed_agent_read_skips the_pass_that_ends_a_task_on_a_refusal a_dependent_its_receipt_ends an_end_its_lost_owner_did_not_publish_is_published_by a_pass_counts_the_rows_its_headroom_fence the_pass_that_delivers_an_assignment more_refusals_than_one_write a_settlement_is_stamped`

Expected: eight tests run, and all eight FAIL:
- the pending-row assertions find `[CancellationRequested, Terminated]`, `[AssignmentAccepted]`, or the epoch refusals still owed;
- the lost-owner test finds the rows still owed after the crash at `last`, because without the fix the last write is the settlement, not a publish;
- the stamped test finds no acceptance row;
- the skipped-read test finds `history_flushed` 0;
- the headroom test finds `history_flushed` 0 for the rows its fence published.

- [ ] **Step 5: Change the settle pass** in `crates/rakka-agent/src/task.rs`:
  - **The fence.** `require_history_headroom` returns `AgentTaskResult<usize>`: the rows its `flush_history` call published, and 0 on the early return. Its doc says so.
  - **The pass's start.** `settle_side_effects` keeps the fence's count, `let fenced = self.require_history_headroom(now).await?;`. Its first publish becomes `let mut flushed = fenced + self.flush_history(now).await?;`.
  - **The ended-run step.** `act_on_ended_run` returns `AgentTaskResult<usize>`: the rows its headroom fence published, 0 when it has nothing to act on. Rewrite the last paragraph of its doc. Drop "Returns whether it committed... so the caller flushes what the act recorded", and say instead that it returns the rows its fence published for the pass to count, and that the pass's last publish carries what the act recorded.
  - **The end of the pass.** Replace `if self.act_on_ended_run(now).await? { flushed += self.flush_history(now).await?; }` with `flushed += self.act_on_ended_run(now).await?;` followed by `flushed += self.flush_history(now).await?;`.
  - **The comments there.** Keep the line "After the drive too, so an answer it fetched is acted on at once." above the act. Above the last publish, the comment says: the drive's settlements, the epoch ends and the act all commit after the publish above, and any of them may end the task. Nobody has to settle an ended task again, so the pass publishes once more and returns with nothing left to publish (issues #254, #272).
  - **The method's doc.** It decides the assignment when the task awaits one, drives the exchanges the task owes, and publishes the task's history before the drive and again at its end. A pass that succeeds returns with nothing left to publish, and `history_flushed` counts every row it published. Keep its second paragraph.
  - **The other callers** of `require_history_headroom` keep calling it as a statement and ignore the number.

- [ ] **Step 6: Run the tests and see them pass**

Run: the command in Step 4.
Expected: eight tests run, and all eight PASS.

- [ ] **Step 7: Run the crate's suite and clippy**

Run: `cargo test -p rakka-agent --all-features --no-fail-fast`, redirected to a file whose result you read, because the run takes minutes. Then `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings` and `cargo fmt --all -- --check`.

Expected: no failing test. `a_healthy_root_writes_nothing_on_its_settle_pass` and `an_end_its_lost_owner_did_not_publish_is_published_later` are among the passes. Clippy and fmt are clean.

- [ ] **Step 8: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/tests/dependency_registry.rs crates/rakka-agent/tests/task_entity.rs crates/rakka-agent/tests/failed_run_ends_task.rs crates/rakka-agent/tests/refused_epoch_creation.rs crates/rakka-agent/tests/agent_terminate.rs
git commit -m "Publish everything a settle pass records before it returns (issue #272)"
```

The body says:
- what was wrong;
- what changed, the counted fence included;
- that #254's publish-once rule is withdrawn.

It ends with the session's `Co-Authored-By` trailer.

### Task 2: Document the change

**Files:**
- Modify: `CHANGELOG.md`: one line first under `## Unreleased` → `### Fixed`, above the #269 line.
- Modify: `docs/rakka-compatibility.md`: one entry after the issue #269 entry, before "Run the default compatibility matrix".

**Interfaces:**
- Consumes: Task 1's behaviour, as its Interfaces block states it.

- [ ] **Step 1: Add the CHANGELOG line**, in the house form:

`- **Behaviour change, `rakka-agent`** (issue #272): **a settle pass publishes every history row it records before it returns.** …`

It says, in this order:
- **What was wrong.** Rows recorded after the pass's first publish (a reply the drive settled, an epoch end, a task's end) waited for a later pass. A task that ended there owed nobody another pass, so unless something settled it again, its history never said it ended.
- **What changed.** The pass publishes again at its end. `history_flushed` counts those rows, and the rows its headroom fence published, which it used to leave out.
- **The cost.** An open task's rows now come a pass sooner, at the cost of one more store write in a pass whose later steps recorded rows.
- **Nothing stored changes.**
- "Compatibility in `docs/rakka-compatibility.md`."

- [ ] **Step 2: Add the compatibility entry**, in the shape of the #269 entry:

`- Issue #272 ("a task ended during the settle pass's reply drive keeps its last history rows unpublished"): **a settle pass publishes everything it records before it returns.** It adds no durable field, enum variant, schema version or error code.` Then sub-bullets:
- **Before.** The pass published once, before its reply drive. #254 published again after its ended-run step, only when that step committed. Rows the drive or `settle_owed_epoch_ends` recorded waited for a later pass. A task that ended there owed nobody another pass: Rakka sweeps no tasks, and a host that settles open tasks only never reaches it. Two measured ways to get there: a task created with a default-policy dependency on an upstream that has already failed or been cancelled, and a cancel requested while an assignment is offered that the run then refuses. Any reply whose settlement ends the task gets there the same way.
- **Now.** The pass publishes again after its last step, whatever recorded the rows. A pass with nothing to publish writes nothing.
- **`history_flushed`.** `AgentTaskProgress::history_flushed` counts every row the pass published. That includes the rows its headroom fence publishes when 30 or more are owed, which it used to leave out.
- **What gets busier.** An open task's reply rows (an acceptance, say) reach the history in the pass that settled them, not the next. An ordinary create whose run accepts at once makes 4 task-store writes where it made 3, and the idle pass after it makes 0 where it made 1. The per-turn write budget is unchanged. A pass whose drive recorded rows now also meets a history-sink fault, or a lost last write, before it returns. It fails with its steps on record, where it used to return `Ok` and leave the fault to the next pass. For a command, that is an error after the command applied.
- **A lost owner.** If the owner is lost before the last publish commits, the rows stay owed. Nothing publishes them on its own: the command's retry answers `Duplicate` without a settle pass, and an ended task refuses every other command. One settle pass of the task (`AgentTaskEntityMessage::Settle`, or `settle_side_effects`) publishes them, once. The same holds when the history sink or the last write fails.
- **Mixed builds.** A replica of an earlier build still leaves those rows to a later pass.
- **Upgrading.** A task that ended on an earlier build may still owe rows, and the upgrade does not publish them. A host that wants them settles each such task once. `agent_task_operational_snapshot` reports `owed_history` above zero for a task that owes rows.

- [ ] **Step 3: Run the doc checks**

Run: `cargo test -p rakka-agent --features otel --test compatibility_currency`, `cargo test -p rakka-agent --test product_doc_currency`, `cargo test -p rakka-testkit --test repository_hygiene`.
Expected: all PASS.

- [ ] **Step 4: Commit**

```bash
git add CHANGELOG.md docs/rakka-compatibility.md
git commit -m "Document that a settle pass publishes what it records (issue #272)"
```

With the session's `Co-Authored-By` trailer.

## After both tasks

Run `scripts/validate.sh` with the rustup stable toolchain first on `PATH`. Redirect its output to a file and capture its exit code. Expected: exit 0.
