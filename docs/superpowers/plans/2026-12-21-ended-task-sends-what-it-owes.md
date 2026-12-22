# The pass that ends a task sends what the end owes: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A task's settle pass that ends the task sends, before it returns, the exchanges that end owes. The host guidance says what is true for a task that a delivery ended.

**Architecture:** One new block at the end of `AgentTaskEntityStore::settle_side_effects` (`crates/rakka-agent/src/task.rs`), after its last `flush_history`. If the task has ended, the pass runs the four owing steps again, then drives the owed exchanges its first drive was not given. The drive loop in `choreography.rs` moves into a crate-private function that takes the exchanges to send. `drive_pending_exchanges` keeps its signature and behaviour. Nothing stored changes.

**Tech Stack:** Rust 1.88, tokio tests, `rakka-agent` integration tests over the crash-armable in-memory stores.

**Spec:** `docs/superpowers/specs/2026-12-21-ended-task-sends-what-it-owes-design.md`, including its "After the plan review" section.

**Plan review:** Fable 5.2 at Extra High effort, 2026-12-21: 0 Critical, 4 Important, 5 Minor. All are folded in below.

**The host rule**, in the same words wherever this plan says to write it: settle a task until a pass returns with the task ended, `outstanding: 0`, and no budget out on its ledger (`outstanding_escrow` 0 in its snapshot). The pass that ends the task counts.

## Global Constraints

- **No durable change.** No new field, enum variant, reply shape, error code or schema version. `AgentTaskProgress` keeps its fields.
- **Open tasks are unchanged.** What a later step comes to owe while the task stays open goes out on its next pass.
- **Deliveries are unchanged.** `accept` makes local progress only and sends nothing.
- **No exchange is sent twice in one pass.**
- **Publish first, then send.** The existing last `flush_history` stays where it is, before the extra send (issue #272).
- **Strict lints.** `missing_docs`, and `clippy -D warnings` across all targets, tests included.
- **Stack size (issue #162).** The drive's future is boxed in the shared helper. `examples/coordination-capability-acceptance/tests/stack_margin.rs` and `crates/rakka-a2a/tests/service_shape.rs` are the checks.
- **Commits** end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`.
- **`cargo clean` between tasks.** First run `pgrep -fl 'cargo|rustc'` as a separate step and read its output. A `paloul.rakka.host` build has its own target and does not block it.
- **Build size.** Export `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0` for every cargo command.
- **Validation output.** Never pipe `scripts/validate.sh` into `tail`. Redirect it to a file and capture `$?`.

## Review Focus

1. **The transport loses the extra send, or its reply.** The pass succeeds, reports it, and the next pass delivers it. Pinned by Task 1, test 4.
2. **The history sink is down when a pass ends a task.** The pass returns the sink's error and sends nothing after the end. The next pass publishes and sends. Pinned by test 7.
3. **The owner is lost anywhere in the pass.** One later pass leaves the dependent told and the end published once. Pinned by test 8.
4. **A waiter gives an answer no retry can settle.** The pass still succeeds and counts it in `unsettleable`, so a host can tell it from a lost delivery. Pinned by test 6.
5. **An open goal whose later step owes the next epoch.** It behaves as it did before. Pinned by test 11.
6. **A task that ended before its run returned its budget.** An epoch and a delegated task report what they spent, so they owe that report only once the budget is home. The pass reports `outstanding: 0` before then. Pinned by test 12.

---

### Task 1: The pass sends what the end owes

**Files:**
- Modify `crates/rakka-agent/src/choreography.rs`: `drive_pending_exchanges` (~2598).
- Modify `crates/rakka-agent/src/task.rs`:
  - the `use crate::choreography::{..}` list (~115);
  - `settle_side_effects` (~15297-15375) and its doc (~15287);
  - `make_local_progress` (~14430-14455);
  - two new private methods beside `settle_side_effects`;
  - docs: `AgentTaskProgress` (~16028), `AgentTaskEntityMessage::Settle` (~16457), `settle_after_answer` (~13511), `owed_exchange_budget` (~8017), and the comment on the pass's last `flush_history` (~15355).
- Create `crates/rakka-agent/tests/ended_task_sends_what_it_owes.rs`.
- Modify `crates/rakka-agent/tests/stranded_epoch_result.rs`: five new tests.
- Modify `crates/rakka-agent/tests/failed_run_waiters.rs`: the header (lines 11-14), the comment at 221, and the loops after each failure.
- Modify `crates/rakka-agent/tests/failed_run_ends_task.rs` (the comment at 1176-1179) and `crates/rakka-agent/tests/dependency_registry.rs` (the comment at 1320).

**Interfaces:**
- Produces, in `choreography.rs`: `pub(crate) async fn drive_exchanges<P, Store, T>(host: &mut AgentExchangeHost<P, Store>, transport: &T, envelopes: Vec<AgentExchangeEnvelope>, now: AgentTimestampMillis) -> AgentChoreographyResult<AgentExchangeDriveReport>`, with the bounds of `drive_pending_exchanges`. Its report's `outstanding` is `envelopes.len()`.
- Produces, in `task.rs` (both private methods of `AgentTaskEntityStore`):
  - `async fn owe_end_reports(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()>`
  - `async fn drive_owed(&mut self, router: &AgentExchangeRouter, owed: Vec<AgentExchangeEnvelope>, now: AgentTimestampMillis) -> AgentTaskResult<AgentExchangeDriveReport>`

- [ ] **Step 1: Write the tests in `ended_task_sends_what_it_owes.rs`**

Helpers, local to the file:
- `fn scope(id: &str) -> AgentTaskScope`
- `fn human(id: &str, on: &[&AgentTaskScope]) -> AgentTaskEntityCommand`: a human-owned creation under `[TENANT, id, "1"]`, with one default-policy edge per scope in `on`.
- `fn cancel(id: &str) -> AgentTaskEntityCommand`
- `async fn state_at(fx: &Fixture, at: &AgentTaskScope) -> AgentTaskState`
- `async fn status_at(fx: &Fixture, at: &AgentTaskScope) -> AgentTaskStatus`
- `async fn owed_at(fx: &Fixture, at: &AgentTaskScope) -> usize`: the stored journal's `outstanding().len()`.
- `async fn failed_run_world() -> Fixture`: `task_scope()` serves a run whose one tool call fails, with `human("waiting", &[&task_scope()])` registered on it. It is driven as `failed_run_waiters.rs`'s `fail_the_run` does and stops before the pass that lets the task hear. It asserts that the task is `InProgress` and that `waiting` is `Blocked`. The journal already holds the ask to the run, so no assertion says that nothing is owed.
- `fn over(fx: &Fixture, at: &AgentTaskScope, sink: &FailingSink) -> AgentTaskEntityStore<TaskStore, AgentStore, FailingSink>`
- `async fn ends_in_the_history_of(fx: &Fixture, at: &AgentTaskScope) -> usize`: how many `Terminated` rows are published. `common::ended_run`'s readers only know `task_scope()`.

```rust
/// 1. Case A of issue #281.
async fn the_pass_that_ends_a_task_for_its_failed_run_tells_its_dependent() {
    let fx = failed_run_world().await;
    let progress = fx.settle_task_at(&task_scope()).await.expect("settles");
    assert_eq!(status_at(&fx, &task_scope()).await, AgentTaskStatus::Failed);
    assert_eq!((progress.outstanding, progress.failed), (0, 0));
    assert_eq!(status_at(&fx, &scope("waiting")).await, AgentTaskStatus::Cancelled);
    // `waiting`'s terminal reason is DependencyNotSatisfied { dependency:
    // task_scope().task(), outcome: Failed }.
}

/// 2. Case B: a late edge on a cancelled upstream ends `mid` in its own drive.
async fn the_pass_whose_own_drive_ends_a_task_tells_its_dependent() {
    // human up, cancelled; human mid; human down on mid. Then DeclareDependency
    // of `up` on `mid`, under [TENANT, "mid", "late"].
    // After that one command: mid Cancelled, owed_at(mid) == 0, down Cancelled.
}

/// 4. A lost envelope, and a lost reply.
async fn a_lost_extra_send_stays_owed_for_the_next_pass() {
    for fault in [ExchangeFault::LoseEnvelope, ExchangeFault::LoseReply] {
        let fx = failed_run_world().await;
        fx.task_transport.inject(fault);
        // First pass: Ok; (failed, outstanding, unsettleable) == (1, 1, 0); the
        // task is Failed; unpublished(&stored_state(&fx).await) is empty, and
        // the history holds Terminated once.
        // `waiting` is Blocked after LoseEnvelope, Cancelled after LoseReply.
        // Second pass: outstanding == 0, `waiting` is Cancelled.
    }
}

/// 5. What the first drive was given is not sent again in the same pass.
async fn an_exchange_the_pass_already_tried_is_not_sent_again() {
    // human up; human waiting on it. A cancel of `up` through over(.., 1)
    // answers FailingSink::error(): `up` is Cancelled and owes 1.
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    let progress = fx.settle_task_at(&scope("up")).await.expect("settles");
    assert_eq!((progress.failed, progress.settled, progress.outstanding), (1, 0, 1));
    assert_eq!(status_at(&fx, &scope("waiting")).await, AgentTaskStatus::Blocked);
}

/// 6. An answer no retry can settle.
async fn an_unsettleable_answer_to_the_extra_send_is_reported() {
    // failed_run_world(), then the router's Task route replaced by a transport
    // that answers a DependencyOutcome with a rejection,
    // "dependency-outcome-undecodable", and passes everything else on.
    // The pass: Ok; (failed, unsettleable, outstanding) == (1, 1, 1).
}

/// 7. The end's publish fails.
async fn a_pass_that_cannot_publish_the_end_sends_nothing_after_it() {
    let fx = failed_run_world().await;
    let sink = FailingSink::over(&fx, 1);
    // A pass through over(&fx, &task_scope(), &sink) answers
    // Err(FailingSink::error()). The task is Failed on record, so the append
    // that failed is the end's. `waiting` is Blocked, and owed_at == 1.
    // sink.restore(). The next pass: outstanding == 0, `waiting` is Cancelled,
    // the history holds Terminated once.
}

/// 8. A write is lost at every point of the pass. The store is shared, so some
/// of those writes are the dependent's: a crash there is a failed delivery to
/// the pass, which returns Ok with the outcome still owed.
async fn a_write_lost_in_the_pass_leaves_the_rest_to_the_next() {
    let writes = { /* the writes of test 1's pass, counted with reset_writes */ };
    for nth in 1..=writes {
        for point in [CrashPoint::BeforeWrite, CrashPoint::AfterWrite] {
            // failed_run_world(); crash_at(nth, point); one pass, its result
            // ignored; assert_crash_fired; survive().
            // ONE more pass of the task: it is ended, outstanding == 0, and
            // `waiting` is Cancelled.
            // The task's end is published once. After one pass of `waiting`,
            // so is `waiting`'s.
        }
    }
}

/// 9. The documented host loop, on the ordinary success path (case C).
async fn a_task_a_delivery_completed_tells_its_dependent_on_the_next_pass() {
    // A run that proposes a result; `waiting` depends on its task. Settle the
    // run and the task until the run's delivery completes the task, and settle
    // the task no further: it is Completed and owes 1; `waiting` is Blocked.
    // One pass: outstanding == 0, `waiting` is WaitingForInput.
}

/// 10. Nothing newly owed: nothing sent, nothing written.
async fn a_quiet_pass_sends_and_writes_nothing() {
    // For the ended task of test 1 after its pass, and for an open human task
    // that has settled: fx.tasks.reset_writes(); one pass returns
    // AgentTaskProgress::default(), and fx.tasks.writes() == 0.
}
```

- [ ] **Step 2: Write the five tests in `stranded_epoch_result.rs`**

The first two and test E share `async fn dependent_on_the_root(fx: &Fixture) -> AgentTaskScope`, a human-owned finite task with an edge on the root. The two that end the goal use a governed root under `AgentGoalExhaustionAction::Terminate`, with `a` out and `b` parked. Test E also gives the goal `loop_iterations: Some(1)`.

```rust
/// 3. Case D: the end does not record what the dependents are owed.
async fn a_goal_the_pass_ends_over_its_budget_tells_its_dependents() {
    strand_the_result(&fx, &a, refused_for_size()).await;
    // One pass: the root is Failed, outstanding == 0, the dependent Cancelled.
}

/// 3b. Case D on a root that a team's board governs.
async fn a_goal_the_pass_ends_over_its_budget_closes_its_board_entry() {
    // The same root, agent-owned, with no assignee and `team` set, on a team
    // whose board holds its entry (common::team_board).
    // One pass: the root is Failed, outstanding == 0, its
    // team_terminal_notice_settled is true, and the entry is Done.
}

/// Case E: the documented host loop, for an end in an epoch's result.
async fn a_goal_a_delivery_ends_over_its_budget_tells_its_dependents_on_the_next_pass() {
    hand_the_root(&fx, &epoch_result_for(&a), None).await;
    // The root is Failed and owes 1; the dependent is Blocked.
    // One pass: outstanding == 0, the dependent Cancelled.
}

/// 11. An open root's newly owed creation waits for the next pass.
async fn an_epoch_the_pass_promotes_is_created_on_the_next_pass() {
    let (a, b) = live_world_on(&fx, true).await;
    strand_the_result(&fx, &a, refused_for_size()).await;
    // One pass: the root is open, `b` is active, outstanding == 1,
    // owes_a_creation, and b's epoch task does not exist.
    // The next pass: outstanding == 0, and b's epoch task exists.
}

/// 12. Why the host rule asks for a closed ledger.
async fn an_ended_epoch_whose_budget_is_still_out_reports_nothing_owed_yet() {
    // create_root, admit `a`, then twist(&mut fx, Twist::HoldSettlements), and
    // drive the epoch and its run until the epoch is Completed.
    // A pass of the epoch: outstanding == 0. Its snapshot's outstanding_escrow
    // is 1, and the root's slot is still taken.
    // Restore the plain router and settle the run: outstanding_escrow is 0, and
    // the epoch owes 1.
    // One pass of the epoch: outstanding == 0, and the root's slot is free.
}
```

If a team-governed goal root cannot be driven to that end, stop and report it. Do not drop 3b silently.

- [ ] **Step 3: Tighten `failed_run_waiters.rs`**

Each waiter hears in the pass that ends the task. After each failure, replace the settling loop with **one** settle of the failed task, and assert before anything else settles:
- **The delegating run:** its delegation's `result` holds the child's report. Then pump the parent, and keep the existing assertions.
- **The dependent:** `Cancelled`.
- **The board entry:** `Done`, with `team_terminal_notice_settled`.
- **The failed epoch:** the root's slot is free. `fx.pump_epoch` settles the epoch until nothing is owed, so this test cannot use it. Drive the epoch by hand as `fail_the_run` does, stopping before the pass that lets the epoch hear. Keep the root's own settles afterwards, for the backoff re-wake.

`an_epoch_whose_run_is_cancelled_frees_its_slot_only` keeps its loop. Rewrite the header's last sentence and the comment at 221: the pass that ends the task delivers its reports (issue #281).

Two comments say nobody owes an ended task another pass: `failed_run_ends_task.rs` at 1176 and `dependency_registry.rs` at 1320. Each now says that the pass that ends a task publishes the end itself, and nothing about later passes.

- [ ] **Step 4: Run the tests and check that each fails for the stated reason**

Run: `cargo test -p rakka-agent --all-features --test ended_task_sends_what_it_owes --test stranded_epoch_result --test failed_run_waiters --no-fail-fast`
Expected:
- **FAIL:** 1, 2 and 3 (the dependent reads `Blocked`); 3b (the entry is open); 4 and 6 (`failed` is 0, since nothing was sent); 8 (the first writes need two more passes); 10 (its first half finds the outcome still owed); the four tightened waiter tests.
- **PASS:** 5, 7, 9, 11, 12 and E. They pin what must not change.

- [ ] **Step 5: Implement**

**`choreography.rs`.** Move the loop of `drive_pending_exchanges` into `drive_exchanges`. The public function reads `host.outstanding()?` and calls it. The new function's doc says it sends each envelope once, and is for a pass that has already driven and has come to owe more.

**`owe_end_reports`.** Runs `settle_handoff_resolution`, `settle_team_claim_resolution`, `settle_team_terminal_notice` and `settle_dependent_notifications`, in that order. `settle_side_effects`, before its first drive, and `make_local_progress` each call it in place of those four, with `settle_dependency_registrations` now after it. That order is safe: a registration is owed only by an open task, a dependent's outcome only by an ended one. Its doc says why the settle pass runs it twice: a goal's exhaustion or stagnation policy ends a root without recording what its dependents and board are owed.

**`drive_owed`.** The six statements that surround the drive today: the dependency-outcome totals, the wake-wait reading and its close, and the unsettleable metric, around `Box::pin(drive_exchanges(..)).await`. Keep the issue #225 comment.

**`settle_side_effects`.**
- Before the first drive, take `self.host.outstanding()?`, keep its operation ids, and pass it to `drive_owed`.
- After the existing last `flush_history`, if the task's status is terminal:
  1. `owe_end_reports(now)`.
  2. Take `outstanding()` again, less the ids the first drive was given.
  3. If any remain: `drive_owed` them; add `settled`, `failed` and `unsettleable` to the first report; `flush_history` once more.
- The comment on the block says three things: the drive's settlements, the epoch ends and the act can each end the task after the drive; a host that sees the task ended may never settle it again (issue #281); one more round is enough, because an ended task cannot end again.

The comment on the existing last `flush_history` loses its claim that nobody has to settle an ended task again. It keeps its reason: the end's rows are published even if the send after it fails (issue #272).

No settlement of an ended task's exchange records a history row today, so the extra `flush_history` publishes nothing, and no test can show it missing. It stays because the pass's contract is to return with nothing left to publish.

**Docs.**
- **`settle_side_effects`:** a pass that ends the task, or finds it ended, also sends what the end owes, once. What a later step comes to owe on an open task waits for the next pass.
- **`AgentTaskProgress`:** the host rule, and three facts behind it. A task that a delivery ended needs a pass after it. An epoch or a delegated task owes its report only once its run's budget is home, so the ledger must be closed too. An `outstanding` that stays above zero is a delivery that failed, or one of `unsettleable`, so the loop needs a bound. Keep the paragraph on an open task (issue #254).
- **`Settle`:** the entity runs a pass itself after every command, not after a delivery. So a task that a delivery ended needs this message (issue #281).
- **`settle_after_answer`:** "every exchange owed at the drive has been sent once" gains "and so has what the task's end owes".
- **`owed_exchange_budget`:** a notification that did not fit is owed by the same pass's second round, or by the next pass.

- [ ] **Step 6: Run the tests**

Run: the command from Step 4.
Expected: all PASS.

- [ ] **Step 7: Falsify**

Make each edit in turn, run the Step 4 command, record what goes red, and restore the code.

| Edit | Expected red |
|---|---|
| Remove the whole new block | 1, 2, 3, 3b, 4, 6, 8, 10, the four waiter tests |
| Skip `owe_end_reports` in the new block | 3, 3b |
| In the new block, call only `settle_dependent_notifications` | 3b |
| Make `settle_dependent_notifications` return early | 3, E |
| Send everything outstanding, not only what is untried | 5 |
| Run the block for open tasks too | 11 |
| Send before the last `flush_history` | 7 |
| Leave `failed` out of the sum | 4, 6 |
| Leave `unsettleable` out of the sum | 6 |

Three things stay without a red test, and the commit body says so:
- **Tests 9 and 12** pin behaviour this change does not touch. They hold the host rule to the code.
- **The handoff and team-claim steps in the second round.** They matter only when a goal's policy ends a root whose own handoff or claim is still undelivered. Building that world costs more than the arm is worth.
- **`settled` in the sum.** If leaving it out turns nothing red, assert `progress.settled` in test 1 against a count taken from the run.

If any other edit turns nothing red, fix the test, not the expectation.

- [ ] **Step 8: Run the affected suites**

Run the full suites through the parallel runner, six at a time: `$SCRATCH/partest.sh $SCRATCH/issue-281/full 6 rakka-agent rakka-a2a rakka-example-coordination-capability-acceptance rakka-example-multi-agent-goal-acceptance rakka-example-continuous-goal-acceptance rakka-example-durable-agent-acceptance`
Expected: 0 failed, the stack-margin test included. An existing test that fails because it pins the old later pass is updated, and named with the reason in the commit body. Anything else is a defect: stop and diagnose it.

Also run `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`, `cargo fmt --all -- --check`, and `RUSTDOCFLAGS="-D warnings" cargo doc -p rakka-agent --all-features --no-deps` to check the new doc comments locally.

- [ ] **Step 9: Commit**

```bash
git add crates/rakka-agent/src/choreography.rs crates/rakka-agent/src/task.rs crates/rakka-agent/tests
git commit   # subject: "Send what a task's end owes in the pass that ends it (issue #281)"
```

### Task 2: Docs

**Files:**
- Modify `docs/rakka-agents.md`: 639-641, 690-692, and the end of the #273 paragraph (~1119-1123).
- Modify `docs/rakka-compatibility.md`: a new `- Issue #281` entry after the #277 entry, and the lines it makes false at 1733, 1735, 1744, 1751, 1961 and 1982.
- Modify `CHANGELOG.md`: a new first entry under `## Unreleased` → `### Fixed` (~145).

**Interfaces:**
- Consumes: the behaviour pinned by Task 1.

- [ ] **Step 1: The agents guide**

- **639-641:** whatever waits on the task hears in the pass that ends it.
- **690-692:** the paragraph becomes the host rule, with its four reasons:
  - a pass that lets a run go for a retry can report nothing outstanding, and the next one assigns the new run;
  - a task that a delivery ended, such as one its run's result completed, has sent nothing yet and needs one pass;
  - an epoch or a delegated task reports what it spent, so it owes that report only once its run's budget is home;
  - a lost delivery keeps `outstanding` above zero. So does one no retry can settle, which `unsettleable` counts, so bound the loop.
- **#273 paragraph:** keep what it says about an end that lands in a delivery and about a ledger that a later step empties. Both stay true. Add a pointer to the host rule.

- [ ] **Step 2: The compatibility entry**

It opens `- Issue #281 ("a task its own settle pass ends never sends what the end owes"):`, then the bold rule **the pass that ends a task sends what the end owes.** Then `It adds no durable field, enum variant, schema version or error code.` Its sub-bullets:
- **Before.** The pass sent once, before the steps that could still end the task. The exchanges of an end after that point waited for a pass the #254 guidance did not ask for. A goal ended for its budget by a refused epoch's settlement reported `outstanding: 0` while its dependents were owed their outcomes.
- **Now.** The pass sends once more when the task has ended: only what it has not tried yet. `AgentTaskProgress` counts both sends.
- **What a host does.** The host rule, and why it asks for a closed ledger: a run that crashed between its result and its budget return leaves an ended task that owes nothing yet. A task that a delivery ended is the ordinary success: a run's accepted result completes its task, and its dependents wait for the task's next pass. A host that stops at the end must add that pass.
- **What gets busier.** The pass that ends a task takes as long as its extra sends, and a command that ends a task answers after them. Waiters hear one pass sooner.
- **Unchanged.** Open tasks, deliveries, a lost delivery (which waits for the next pass), and `drive_pending_exchanges`.
- **Mixed builds.** A replica of an earlier build still leaves the end's exchanges to another pass, and can report `outstanding: 0` while it does. Until every replica runs this build, settle an ended task once more.
- **Upgrading.** A task that ended on an earlier build and still owes a report sends it on its next pass. A host settles such tasks once. No snapshot shows owed exchanges; the pass's own report does, or the loaded state's `exchange_journal().outstanding()`, which does not list what case D owes.

- [ ] **Step 3: The lines that become false**

- **1733:** "hears on its next pass" → "hears in the same pass (issue #281)".
- **1735:** "Its next pass frees the goal's slot" → "The same pass frees the goal's slot (issue #281)".
- **1744:** the host rule in one line, with a pointer to the #281 entry. Keep the retry reason.
- **1751:** "Its reports wait" → "Any report it still owes waits".
- **1961:** a host that settles by the #281 rule reaches the root and sends what its end owes.
- **1982:** "every exchange the task owed at the drive has been sent once" gains "and, since issue #281, so has what the task's end owes".
- **Sweep:** grep `docs/` and `crates/rakka-agent/src` for "next pass", "next settle pass" and "nobody has to settle". Judge each hit with the diff in hand.

- [ ] **Step 4: The CHANGELOG entry**

It opens `- **Behaviour change, \`rakka-agent\`** (issue #281): **the pass that ends a task sends what the end owes.**` It covers before, now, the host rule and mixed builds in at most six sentences, and ends `Compatibility in \`docs/rakka-compatibility.md\`.`.

- [ ] **Step 5: Run the doc checks, in parallel**

- `cargo test -p rakka-agent --features otel --test compatibility_currency`
- `cargo test -p rakka-agent --test product_doc_currency`
- `cargo test -p rakka-testkit --test repository_hygiene`

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add CHANGELOG.md docs/rakka-agents.md docs/rakka-compatibility.md
git commit   # subject: "Document when a task's end is sent, and the host rule (issue #281)"
```

### After both tasks

- [ ] Run `scripts/validate.sh > "$SCRATCH/issue-281/validate.log" 2>&1; echo "VALIDATE_EXIT=$?"` in the background and wait for its notification. Expected: `VALIDATE_EXIT=0`. If the workspace test step is killed, run the suites per crate and report which steps ran.
- [ ] Run `cargo run -p rakka-example-multi-pod-agent-fault-soak` (about 2 minutes). Validation never runs its flow.
- [ ] Final whole-branch review: Fable 5.2 at Extra High effort.
