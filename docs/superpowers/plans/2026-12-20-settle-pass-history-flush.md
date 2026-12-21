# A settle pass publishes everything it records: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A task's settle pass that succeeds returns with no history left to publish, whichever of its steps recorded the rows (issue #272).

**Architecture:** `AgentTaskEntityStore::settle_side_effects` (`crates/rakka-agent/src/task.rs`) publishes history before its reply drive, and again after its ended-run step only when that step committed. The second publish becomes unconditional and moves after the pass's last committing step. `flush_history` already writes nothing when nothing is pending, so a quiet pass costs nothing more.

**Tech Stack:** Rust 1.88 (MSRV), tokio tests, the crate's in-process test kit (`CrashingStateStore`, `InProcessExchangeTransport`, `ExchangeFault`).

**Spec:** `docs/superpowers/specs/2026-12-20-settle-pass-history-flush-design.md` (approved 2026-12-20).

## Global Constraints

- No durable change: no new field, enum variant, schema version or error code.
- No write on a pass with nothing to publish.
- Keep the publish before the drive. It frees room in the pending history for the drive's settlements.
- A pass that fails part-way keeps today's behaviour: it fails with what it committed on record, and a later pass publishes the owed rows once.
- Every public item keeps a doc comment. `cargo clippy --workspace --all-targets --all-features -- -D warnings` must pass.
- The repository is public: no host, customer or person named in code, tests or docs.
- `scripts/validate.sh` passes before the branch is called done.

## Review Focus

1. **The owner is lost around the publish after the drive.** Expected: the end stays on record, and the next pass publishes the owed rows once, with no duplicate in the history. Pinned by `an_end_its_lost_owner_did_not_publish_is_published_by_the_next_pass` (Task 1).
2. **A quiet pass.** Expected: no store write. Already pinned by `a_healthy_root_writes_nothing_on_its_settle_pass` (`refused_epoch_creation.rs`), which must stay green unchanged.
3. **`history_flushed` on a pass that ends a task.** Expected: it equals the rows the history gained. Pinned by `the_pass_that_ends_a_task_on_a_refusal_publishes_its_end` (Task 1).
4. **Rows recorded after the drive by a step other than the drive** (`settle_owed_epoch_ends`). Expected: published by the same pass. Pinned by the reworked `more_refusals_than_one_write_may_record_settle_across_passes` (Task 1).
5. **A task that ended on an earlier build with rows still owed.** Expected: one settle pass publishes them. Pinned by the `(4, AfterWrite)` row of the lost-owner test (Task 1), which leaves the record exactly as an earlier build would.

---

### Task 1: Publish at the end of the settle pass

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`: the doc comment of `settle_side_effects` (about line 15193), and the comment and conditional publish after `act_on_ended_run` (about lines 15258-15263).
- Test: `crates/rakka-agent/tests/dependency_registry.rs`: two helpers and two new tests, appended at the end of the file.
- Test: `crates/rakka-agent/tests/task_entity.rs`: one new test appended, and one comment plus its extra settle removed.
- Test: `crates/rakka-agent/tests/failed_run_ends_task.rs`: `a_pass_with_no_ended_run_publishes_once` flips.
- Test: `crates/rakka-agent/tests/refused_epoch_creation.rs`: `more_refusals_than_one_write_may_record_settle_across_passes` counts published rows.
- Test: `crates/rakka-agent/tests/agent_terminate.rs`: `a_failed_agent_read_skips_the_step_and_the_pass_completes` gets a new proof.

**Interfaces:**
- Consumes: nothing new. `AgentTaskProgress { history_flushed, settled, .. }` and `AgentTaskStatus` as they are.
- Produces: nothing new for Task 2. The behaviour Task 2 documents: a settle pass that succeeds publishes every row it recorded, and `history_flushed` counts them.

- [ ] **Step 1: Add the dependency-path tests** to the end of `crates/rakka-agent/tests/dependency_registry.rs`. The fixture's helpers (`fixture`, `creation`, `upstream_scope`, `task_scope`, `UPSTREAM`, `TASK`, `TENANT`) are already in the file.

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
/// drive, in five writes: the creation, the publish before the drive, the
/// upstream's receipt, the settlement that ends the dependent, and the
/// publish after the drive.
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

`a_dependent_its_receipt_ends_publishes_its_end_before_the_create_returns`: call `cancelled_upstream`, then `create_the_dependent(..).expect(..)`. Using `common::ended_run::{stored_state, task_history, unpublished}`, assert:

```rust
assert_eq!(state.task().expect("the dependent exists").status, AgentTaskStatus::Cancelled);
assert_eq!(unpublished(&state), [], "the pass that ended the task publishes its rows; published so far: {published:?}");
// and `published` (the kinds of `task_history`) contains
// AgentTaskHistoryKind::CancellationRequested and AgentTaskHistoryKind::Terminated
```

`an_end_its_lost_owner_did_not_publish_is_published_by_the_next_pass`: a table over `(nth, point, published, owed)`:

```rust
for (nth, point, published, owed) in [
    (4, CrashPoint::AfterWrite, 0, 2),  // the end on record, nothing published: what an earlier build left
    (5, CrashPoint::BeforeWrite, 1, 2), // the rows reached the history, not marked so
    (5, CrashPoint::AfterWrite, 1, 0),  // both
] {
    // fresh fixture(); cancelled_upstream; fx.tasks.crash_at(nth, point);
    // create_the_dependent(&fx).await.expect_err("the owner is lost");
    // fx.tasks.assert_crash_fired(nth, point); fx.tasks.survive();
}
```

For each row, assert: the dependent is `Cancelled`. `published` is the count of each of `CancellationRequested` and `Terminated` in the history. `unpublished(&state)` is `[CancellationRequested, Terminated]` when `owed == 2`, and `[]` when it is 0. Then `fx.settle_task_at(&task_scope())` returns `history_flushed == owed`, nothing is pending afterwards, and the history holds each of the two kinds exactly once. Each message names `{point:?} at write {nth}`.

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
  - `failed_run_ends_task.rs`: rename `a_pass_with_no_ended_run_publishes_once` to `the_pass_that_delivers_an_assignment_publishes_its_acceptance`. Doc: "The pass that delivered this assignment publishes the row of its acceptance itself, though it acted on no ended run: a pass leaves nothing for a later one to publish (issue #272)." After `start`, assert the status is `InProgress`, `unpublished(&stored_state(&fx).await) == []`, and `history_count(&fx, AgentTaskHistoryKind::AssignmentAccepted).await == 1`.
  - `refused_epoch_creation.rs`, `more_refusals_than_one_write_may_record_settle_across_passes`: after the first pass, assert `state.pending_history().is_empty()` ("the pass publishes the settlements it recorded (issue #272)"). Then compute `recorded` as `refusal_entries(&fx).await.len()`, not from the pending rows. The test's other assertions stay.
  - `agent_terminate.rs`, `a_failed_agent_read_skips_the_step_and_the_pass_completes`: replace `in_progress_world(&fx)` and the pending-rows proof with: `fx.instantiate_agent()`, then `fx.run_transport.inject(rakka_agent::testkit::ExchangeFault::LoseReply)`, then `fx.create_task()`, then assert the status is `Assigned`, then `fx.terminate_agent()`. Comment: the run accepts its assignment and the reply is lost, so the task still owes the exchange; settling its reply is a step after the skipped read, and that settlement and the row it publishes are the proof the pass ran on past the skip. Replace the `history_flushed == pending` assertion with `progress.settled == 1`, `progress.history_flushed == 1`, and `history_count(&fx, AgentTaskHistoryKind::AssignmentAccepted).await == 1`. The rest of the test (no cancellation, `InProgress`, then the next pass reads the terminated agent) stays.
  - `task_entity.rs`, `a_settlement_is_stamped_when_it_commits_not_when_its_envelope_was_created`: replace the comment "The settlement's history row is recorded by the drive, after the pass's flush; one more pass carries it to the sink." and the `fx.settle().await` after it with the single comment "The pass that settled the acceptance published its row too."

- [ ] **Step 4: Run the tests and see them fail**

Run: `cargo test --no-fail-fast -p rakka-agent --test agent_terminate --test dependency_registry --test task_entity --test failed_run_ends_task --test refused_epoch_creation -- a_failed_agent_read_skips the_pass_that_ends_a_task_on_a_refusal a_dependent_its_receipt_ends an_end_its_lost_owner the_pass_that_delivers_an_assignment more_refusals_than_one_write a_settlement_is_stamped`

Expected: all seven FAIL. The pending-row assertions find `[CancellationRequested, Terminated]`, `[AssignmentAccepted]`, or the epoch refusals still owed. The lost-owner test panics "the owner is lost" because only four writes happen. The stamped test finds no acceptance row. The skipped-read test finds `history_flushed` 0.

- [ ] **Step 5: Make the publish unconditional** in `settle_side_effects`:
  - Replace `if self.act_on_ended_run(now).await? { flushed += self.flush_history(now).await?; }` with `self.act_on_ended_run(now).await?;` followed by `flushed += self.flush_history(now).await?;`.
  - Keep the comment line "After the drive too, so an answer it fetched is acted on at once." above the act.
  - Above the publish, the comment says: the drive's settlements, the epoch ends and the act all commit after the publish above, and any of them may end the task. Nobody has to settle an ended task again, so the pass publishes once more and returns with nothing owed (issues #254, #272).
  - The method's doc: it decides the assignment when the task awaits one, drives the exchanges the task owes, and publishes the task's history before the drive and again at its end, so a pass that succeeds returns with nothing left to publish. Keep its second paragraph.

- [ ] **Step 6: Run the tests and see them pass**

Run: the command in Step 4.
Expected: all seven PASS.

- [ ] **Step 7: Run the crate's suite and clippy**

Run: `cargo test -p rakka-agent --all-features --no-fail-fast` (redirect to a file and read the result; the run takes minutes), then `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings` and `cargo fmt --all -- --check`.
Expected: no failing test (`a_healthy_root_writes_nothing_on_its_settle_pass` and `an_end_its_lost_owner_did_not_publish_is_published_later` among the passes), and clippy and fmt clean.

- [ ] **Step 8: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/tests/dependency_registry.rs crates/rakka-agent/tests/task_entity.rs crates/rakka-agent/tests/failed_run_ends_task.rs crates/rakka-agent/tests/refused_epoch_creation.rs crates/rakka-agent/tests/agent_terminate.rs
git commit -m "Publish everything a settle pass records before it returns (issue #272)"
```

The body says what was wrong, what changed, and that #254's publish-once rule is withdrawn. It ends with the session's `Co-Authored-By` trailer.

### Task 2: Document the change

**Files:**
- Modify: `CHANGELOG.md`: one line first under `## Unreleased` → `### Fixed`, above the #269 line.
- Modify: `docs/rakka-compatibility.md`: one entry after the issue #269 entry, before "Run the default compatibility matrix".

**Interfaces:**
- Consumes: Task 1's behaviour, as its Interfaces block states it.

- [ ] **Step 1: Add the CHANGELOG line**, in the house form:

`- **Behaviour change, `rakka-agent`** (issue #272): **a settle pass publishes every history row it records before it returns.** …`

It says, in this order:
- what was wrong: rows recorded after the pass's first publish (a reply the drive settled, an epoch end, a task's end) waited for a later pass, and a task that ended there was never settled again, so its history never said it ended;
- what changed: the pass publishes again at its end, and `history_flushed` counts those rows;
- that an open task's rows now come a pass sooner, at the cost of one more store write in a pass whose later steps recorded rows;
- that nothing stored changes;
- "Compatibility in `docs/rakka-compatibility.md`."

- [ ] **Step 2: Add the compatibility entry**, in the shape of the #269 entry:

`- Issue #272 ("a task ended during the settle pass's reply drive keeps its last history rows unpublished"): **a settle pass publishes everything it records before it returns.** It adds no durable field, enum variant, schema version or error code.` Then sub-bullets:
- **Before.** The pass published once, before its reply drive. #254 published again after its ended-run step, only when that step committed. Rows the drive or `settle_owed_epoch_ends` recorded waited for a later pass. A task that ended there was never settled again: Rakka sweeps no tasks, and a host settles open tasks only. Two ways to reach it: a task created with a default-policy dependency on an upstream that has already failed or been cancelled, and a cancel requested while an assignment is offered that the run then refuses.
- **Now.** The pass publishes again after its last step, whatever recorded the rows, and `AgentTaskProgress::history_flushed` counts them. A pass with nothing to publish writes nothing.
- **What gets busier.** An open task's reply rows (an acceptance, say) now reach the history in the pass that settled them, not the next. That costs one more store write in such a pass, when the next pass would have published them with rows of its own.
- **A lost owner.** If the owner is lost before the last publish commits, the pass fails with its steps on record, and the next pass publishes the rows once.
- **Mixed builds.** A replica of an earlier build still leaves those rows to a later pass.
- **Upgrading.** A task that ended on an earlier build may still owe rows. One settle pass of that task publishes them.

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

Run `scripts/validate.sh`, output redirected to a file and its exit code captured, with the rustup stable toolchain first on `PATH`. Expected: exit 0.
