# A retry settles what an ended task still owes: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task by task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A task command answered `Duplicate`, and a command refused by an ended task, run the task's settle pass before they return, and a pass that fails returns its error. The in-process delegation send then converges from durable state rather than from what a `Duplicate` does.

**Architecture:**
- **The task entity.** One site in `AgentTaskEntityStore::apply_unboxed` (`crates/rakka-agent/src/task.rs`) runs after the command's final answer, which comes after the existing stale-refusal re-check. It runs `settle_side_effects` for an `Ok(Duplicate)`, and for an `Err` that is a refusal when the cached task has ended. If the pass succeeds, the answer is returned unchanged; if it fails, the pass's error is returned. Both `Duplicate` sources go through this site: the operation-window replay and the past-window human-submission echo.
- **The delegation send.** On an ambiguous task error, `A2AAgentDelegationSendExecutor` reads the child's durable record, as the handoff executor already does. Nothing stored changes.

**Tech Stack:** Rust 1.88, tokio tests, `rakka-agent` and `rakka-a2a` integration tests over the crash-armable in-memory stores.

**Spec:** `docs/superpowers/specs/2026-12-21-retry-settles-what-a-task-owes-design.md`, including its "After the plan review" section.

**Plan review:** Fable 5.2 at Extra High effort, 2026-12-21: 1 Critical, 4 Important, 6 Minor. All are folded in below; the Critical one by the owner's ruling (option 1, Task 2).

## Global Constraints

- **No durable change.** No new field, enum variant, reply shape, error code or schema version. The delegation check adds no failure code: an attempt it cannot settle returns the original error, as today.
- **Reads stay reads.** `Describe` stays a pure read. A refusal by an open task runs no pass.
- **What counts as a refusal.** `task_refusal_settles_an_ended_task(error)` is `task_refusal_may_be_stale(error) && !matches!(error, HistoryBacklog | HistoryConflict | HistoryWindowExpired | Encoding | Decoding | WakeTimer)`. The refusal arm never runs a pass for an error that is not a refusal. (Such an error can still reach the `Duplicate` arm through the stale re-check. Task 1, Step 2, test 6 pins that.)
- **A failed pass wins.** When the pass fails, its error replaces the `Duplicate` or the refusal.
- **Strict lints.** `missing_docs`, and `clippy -D warnings` across all targets, tests included. Every new item gets a doc comment, including the moved `FailingSink`'s now-public items.
- **Stack size (issue #162).** `apply` stays boxed, and the new await goes inside `apply_unboxed`. `examples/coordination-capability-acceptance/tests/stack_margin.rs` and `crates/rakka-a2a/tests/service_shape.rs` are the stack checks, and both run in Steps 8 and 6.
- **Commits.** Commit messages end with the attribution line the session gives. Today that is `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **`cargo clean` between tasks.** Run it at each task boundary. First run `pgrep -fl 'cargo|rustc'` as a separate step and read its output.
- **Validation output.** Never pipe `scripts/validate.sh` into `tail`. Redirect it to a file and capture `$?`.

## Review Focus

1. **A retry that fails and then succeeds** publishes each row once and delivers each exchange once. Pinned by the counts in Task 1's `a_retry_delivers_what_an_ended_task_still_owes`.
2. **A delivery fault does not fail the pass.** A retry whose drive loses the envelope still answers `Duplicate`, and the next retry delivers. Each retry gives an owed exchange one more attempt. Pinned by that test's lost-envelope phase.
3. **The two kinds of task behave differently.** An open task's retry runs the pass, while its refusal (and a `Describe`) does not. Pinned by `an_open_tasks_refusal_leaves_its_owed_work_and_its_retry_settles_it`.
4. **A settled task stays quiet.** A retry, and a refusal by an ended task, write nothing. Pinned by `a_settled_task_writes_nothing_on_a_retry_or_a_refusal`.
5. **A caller with a fixed number of attempts still converges while the sink is down.**
   - A retryable fault keeps its own error and code, so the caller's classification is unchanged. But its outcome changes: retries now fail while the fault lasts.
   - Rakka's own delegation send converges from durable state. Pinned by Task 2's `a_delegation_send_converges_while_the_task_history_sink_is_down`.

---

### Task 1: The pass after a `Duplicate` or a refusal of an ended task

**Files:**
- Modify `crates/rakka-agent/src/task.rs`:
  - `apply` doc (~13424-13433): also correct its claim that "a delivery fault" surfaces here.
  - `apply_unboxed` (~13448-13475).
  - The echo comment (~13506-13520): drop "Same rule, same reason, as the conversation ledger's echo" and say the task's rule now differs.
  - `probe_human_submission_echo`'s doc (~11269-11271).
  - `AgentTaskEntityReply::Duplicate` and `Rejected` docs (~16322-16347).
  - `task_refusal_may_be_stale`'s doc (~16830-16839).
  - A new free fn beside it.
- Modify `crates/rakka-agent/tests/common/mod.rs`: new `pub mod failing_history`.
- Modify `crates/rakka-agent/tests/failed_run_ends_task.rs`: use the moved `FailingSink`, and delete its local copy (~1380-1435).
- Create `crates/rakka-agent/tests/retry_settles_owed_work.rs`. It holds the #277 tests, with their own small helpers copied from `dependency_registry.rs`, one concern per file.
- Modify `crates/rakka-agent/tests/human_owned_tasks.rs`: one new test, two extracted helpers, and a rewritten comment (~716-726).
- Modify `crates/rakka-agent/tests/agent_terminate.rs`: `a_create_replayed_after_the_terminate_answers_duplicate` (~1503) asserts what its replay's pass now does.

**Interfaces:**
- Produces, in `task.rs` (both private):
  - `async fn settle_after_answer(&mut self, answer: AgentTaskResult<AgentTaskEntityReply>, router: &AgentExchangeRouter, now: AgentTimestampMillis) -> AgentTaskResult<AgentTaskEntityReply>`
  - `fn task_refusal_settles_an_ended_task(error: &AgentTaskError) -> bool`
- Produces, in `common::failing_history`:
  - `pub struct FailingSink`, `Clone`, implementing `AgentTaskHistoryStore`.
  - `pub fn over(fx: &Fixture, fail_from: usize) -> Self`, which refuses with `Self::error()`.
  - `pub fn refusing_with(self, error: AgentTaskError) -> Self`
  - `pub fn error() -> AgentTaskError`: the `Persistence` store error it has today.
  - `pub fn restore(&self)`, which sets `fail_from` to zero.

- [ ] **Step 1: Move `FailingSink` into `common`**

Move the struct, its `impl`, and its `AgentTaskHistoryStore` impl into `pub mod failing_history`. Keep their doc comments and give every public item one. Add `refusing_with` and `restore`; a failing append returns the configured error. In `failed_run_ends_task.rs`:
- import it;
- replace `sink.fail_from.store(0, Ordering::SeqCst)` with `sink.restore()`;
- remove the imports clippy then flags.

Run: `cargo test -p rakka-agent --all-features --test failed_run_ends_task`
Expected: PASS, with the same count as before.

- [ ] **Step 2: Write the failing tests in `retry_settles_owed_work.rs`**

**Helpers**, copied from `dependency_registry.rs` and adapted:
- `upstream_scope()`, `fixture()`, `state_at()`.
- `fn creation_under(task: &str, key: &str, human: bool, dependencies: Vec<AgentTaskDependencyDeclaration>) -> AgentTaskEntityCommand`, with `creation(task, human, deps)` as `creation_under(task, "1", ..)`.
- `fn cancel_command(task: &str, key: &str) -> AgentTaskEntityCommand`: a `Cancel` under `AgentOperationKind::Cancellation`, `[TENANT, task, key]`, reason `"no longer needed"`.
- `cancelled_upstream`, `create_the_dependent`, `writes_of_the_creation`.
- `async fn lose_the_dependents_owner(nth: usize, point: CrashPoint) -> Fixture`: the setup of #272's `an_end_its_lost_owner_did_not_publish_is_published_by_the_next_pass`, through `survive()`.
- `fn task_over(fx: &Fixture, scope: &AgentTaskScope, sink: &FailingSink) -> AgentTaskEntityStore<TaskStore, AgentStore, FailingSink>`. Recover it before each `apply`.
- `async fn history_of(fx: &Fixture, scope: &AgentTaskScope) -> Vec<AgentTaskHistoryEntry>`: every page of `fx.history`.

`create_the_dependent` drops its reply, so a phase that must see `Duplicate` calls `fx.apply_task_command_at` directly. Each crash loop runs over the three points of #272's test: `(last - 1, AfterWrite)`, `(last, BeforeWrite)` and `(last, AfterWrite)`, where `last = writes_of_the_creation().await`. Compare errors whole (`AgentTaskError` is `PartialEq`), not by `code()` alone. The `..` placeholders below stand for the obvious arguments. Spell out each assertion a comment describes.

```rust
/// 1. The measured sequence of issue #277.
#[tokio::test]
async fn a_retry_publishes_what_a_lost_owner_left_owed() {
    // for each crash point:
    let fx = lose_the_dependents_owner(nth, point).await;
    let reply = fx.apply_task_command_at(&task_scope(), creation(TASK, true, vec![decl])).await.expect("..");
    assert!(matches!(reply, AgentTaskEntityReply::Duplicate { .. }), "{point:?} at {nth}");
    assert_eq!(unpublished(&stored_state(&fx).await), [], "{point:?} at {nth}");
    // CancellationRequested and Terminated are each published exactly once.
}

/// 2. A command the ended task refuses publishes what it owes, then refuses.
#[tokio::test]
async fn a_refusal_by_an_ended_task_publishes_what_it_owes() {
    // for each crash point:
    let fx = lose_the_dependents_owner(nth, point).await;
    let refused = fx.apply_task_command_at(&task_scope(), cancel_command(TASK, "operator"))
        .await.expect_err("the ended task refuses");
    assert_eq!(refused.code(), "task-terminal");
    assert_eq!(unpublished(&stored_state(&fx).await), []);
    // CancellationRequested and Terminated are each published exactly once.
}

/// 3. An ended task's pass fails before its drive, with the sink down.
#[tokio::test]
async fn a_retry_delivers_what_an_ended_task_still_owes() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new())).await.expect("..");
    create_the_dependent(&fx).await.expect("the dependent creates");
    // The dependent is Blocked.
    let sink = FailingSink::over(&fx, 1);
    let cancel = || cancel_command(UPSTREAM, "operator");
    // a. The cancel's pass fails at its first publish, before its drive. The
    //    error is FailingSink::error(). The upstream is Cancelled, its journal
    //    has exactly 1 outstanding exchange, and its pending history is not
    //    empty. The dependent is still Blocked.
    // b. A retry while the sink is down answers FailingSink::error().
    // c. cancel_command(UPSTREAM, "operator-2") while the sink is down answers
    //    FailingSink::error(), not task-terminal.
    // d. sink.restore(), then fx.task_transport.inject(ExchangeFault::LoseEnvelope).
    //    The retry answers Duplicate. The upstream's pending history is empty,
    //    but its 1 exchange is still outstanding, and the dependent is still
    //    Blocked: a lost delivery does not fail the pass.
    // e. The next retry answers Duplicate. The upstream owes nothing: its
    //    pending history and outstanding exchanges are both empty. The
    //    dependent's edge outcome is Some(Cancelled), and its status is
    //    Cancelled.
    // f. Once each: the upstream's history holds Terminated once, with strictly
    //    increasing sequences. The dependent's history holds DependencyResolved
    //    and Terminated once each.
    // g. cancel_command(UPSTREAM, "operator-2") now answers task-terminal.
}

/// 4. A settled task writes nothing when a command is retried or refused.
#[tokio::test]
async fn a_settled_task_writes_nothing_on_a_retry_or_a_refusal() {
    let fx = fixture();
    cancelled_upstream(&fx).await;
    create_the_dependent(&fx).await.expect("the dependent creates");
    fx.tasks.reset_writes();
    // The create's retry answers Duplicate, and fx.tasks.writes() == 0.
    // cancel_command(TASK, "operator") answers task-terminal, and fx.tasks.writes() == 0.
}

/// 5. An open task's refusal, and a Describe, run no pass. Its own retry does.
#[tokio::test]
async fn an_open_tasks_refusal_leaves_its_owed_work_and_its_retry_settles_it() {
    let fx = fixture();
    fx.tasks.crash_at(1, CrashPoint::AfterWrite);
    fx.apply_task_command_at(&task_scope(), creation(TASK, true, Vec::new())).await.expect_err("lost");
    fx.tasks.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.tasks.survive();
    let owed = unpublished(&stored_state(&fx).await);
    assert!(!owed.is_empty());
    let refused = fx.apply_task_command_at(&task_scope(), creation_under(TASK, "2", true, Vec::new()))
        .await.expect_err("the task exists");
    assert_eq!(refused.code(), "task-already-created");
    assert_eq!(unpublished(&stored_state(&fx).await), owed, "the refusal ran no pass");
    // Describe answers a Snapshot, and unpublished is still `owed`.
    let reply = fx.apply_task_command_at(&task_scope(), creation(TASK, true, Vec::new())).await.expect("..");
    assert!(matches!(reply, AgentTaskEntityReply::Duplicate { .. }));
    assert_eq!(unpublished(&stored_state(&fx).await), [], "the retry ran the pass");
}

/// 6. A committed command whose pass fails with an error outside the
/// infrastructure five is re-applied by the stale re-check. It used to answer
/// Duplicate on the first send. It now runs the pass again and returns that
/// pass's error.
#[tokio::test]
async fn an_applied_command_whose_pass_meets_a_history_conflict_returns_the_error() {
    let fx = fixture();
    let conflict = AgentTaskError::HistoryConflict { sequence: /* any; the sink returns it as given */ };
    let sink = FailingSink::over(&fx, 1).refusing_with(conflict.clone());
    // The create of TASK (human, no dependencies) through task_over(&fx, &task_scope(), &sink)
    // answers Err(conflict). The task exists.
    // sink.restore(). The retry answers Duplicate, and unpublished is empty.
}
```

- [ ] **Step 3: Write the failing echo test in `human_owned_tasks.rs`**

Extract two helpers from `a_replayed_rejection_never_spends_the_budget_twice`. That test then uses them, with no change in what it does.
- `async fn create_with_the_largest_rejection_budget(fx: &Fixture)`
- `fn age_declare(index: usize) -> AgentTaskEntityCommand` and `fn age_resolve(index: usize) -> AgentTaskEntityCommand`

```rust
/// A past-window echo runs the settle pass too. While the sink is down it
/// answers the sink's error (issue #277 reverses slice 5.4's convergence).
/// Once the sink is back it publishes what a lost owner left owed.
#[tokio::test]
async fn a_past_window_echo_publishes_what_the_task_owes() {
    let fx = Fixture::new(ScriptedDispatcher::with_adapter(DeterministicModelAdapter::new()));
    create_with_the_largest_rejection_budget(&fx).await;
    fx.apply_task_command_at(&human_scope(), submit_command("bad-1", json!({ "answer": "" })))
        .await.expect("the rejection commits");
    let last = rakka_agent::AGENT_TASK_MAX_DEPENDENCIES - 1;
    for index in 0..=last {
        fx.apply_task_command_at(&human_scope(), age_declare(index)).await.expect("..");
        if index == last {
            fx.tasks.crash_at(1, CrashPoint::AfterWrite);
            fx.apply_task_command_at(&human_scope(), age_resolve(index)).await.expect_err("lost");
            fx.tasks.assert_crash_fired(1, CrashPoint::AfterWrite);
            fx.tasks.survive();
        } else {
            fx.apply_task_command_at(&human_scope(), age_resolve(index)).await.expect("..");
        }
    }
    assert!(!unpublished(&human_state(&fx).await).is_empty(), "the last ager's rows are owed");
    // While the sink is down: through a facade over FailingSink::over(&fx, 1),
    // the echo of bad-1 answers Err(FailingSink::error()), and the rows are
    // still owed.
    // Once it is back: sink.restore(). The echo answers Duplicate, its
    // decision's disposition is Rejected, and unpublished is empty.
}
```

`bad-1` is past the operation window after 64 commits (`replayed_outcome` is private, so a comment carries that count). If the first write of the last `age_resolve` is not its transition, arm the crash at that transition's ordinal. Take the ordinal from a reference run, never from a literal.

- [ ] **Step 4: Run the new tests and check that each fails for the stated reason**

Run: `cargo test -p rakka-agent --all-features --test retry_settles_owed_work --test human_owned_tasks`
Expected:
- **1 and 2:** FAIL at the first crash point, with rows still owed.
- **3:** FAIL at phase b, `Duplicate` where `FailingSink::error()` is expected.
- **4:** PASS. It guards against a noisy pass.
- **5:** FAIL at the retry phase.
- **6:** FAIL, `Ok(Duplicate)` where `Err(conflict)` is expected.
- **The echo test:** FAIL in its sink-down phase.

Record each failure message for the commit body.

- [ ] **Step 5: Implement in `task.rs`**

**`apply_unboxed`.** Bind the existing `match`'s result to `answer`, and return `self.settle_after_answer(answer, router, now).await`.

**`settle_after_answer`.** It runs `self.settle_side_effects(router, now)` in two cases:
- the answer is `Ok(AgentTaskEntityReply::Duplicate { .. })`;
- the answer is `Err(error)`, `task_refusal_settles_an_ended_task(&error)` holds, and the cached task is terminal. A failed `self.state()` counts as not terminal.

If the pass succeeds, the original answer is returned. If it fails, its error is returned. Its doc says three things:
- The caller's retry loop is the only thing that reaches an ended task (issue #277).
- The stale re-check runs first, so one command runs at most one extra pass.
- After `Ok`, every history row has been published, and every exchange owed at the drive has been sent once. A delivery the transport lost stays owed, and the next pass re-sends it.

**`task_refusal_settles_an_ended_task`.** As in Global Constraints.

**Docs to rewrite**, each to say what is now true:
- **`apply`'s `# Errors`:** a `Duplicate` returns after a settle pass. An error means the pass failed and the same operation id is still safe to retry. A delivery fault does not fail the pass.
- **`Duplicate`:** its outcome is the original one, and a pass ran after it.
- **`Rejected`:** a rejection that carries a fault's code means the task still owes work.
- **The echo comment and `probe_human_submission_echo`'s doc:** the echo is still answered before the command's headroom fence, because it commits nothing. Its settle pass publishes what the task owes, and a backed-up sink fails it (issue #277, reversing slice 5.4). This no longer matches the conversation ledger's echo.
- **`task_refusal_may_be_stale`:** an error that reaches the re-check after a commit now answers through the `Duplicate` arm's pass, not as a swallowed `Duplicate`.
- **The comment in `human_owned_tasks.rs` (~716-726):** to match.

**`agent_terminate.rs`'s replay test.** After `Duplicate`, also assert the cancellation the replay's pass now requests for the terminated agent, with reason `agent-terminated`, read from whichever snapshot field shows it.

- [ ] **Step 6: Run the new tests**

Run: the command from Step 4, plus `cargo test -p rakka-agent --all-features --test agent_terminate`.
Expected: all PASS.

- [ ] **Step 7: Falsify each arm**

Make each temporary edit in turn, run the Step 4 command, record which tests go red, and restore the code.

| Edit | Expected red |
|---|---|
| Skip the `Duplicate` arm | 1, 3, 5, 6, echo |
| Skip the refusal arm | 2, 3 (phase c) |
| Drop the terminal check | 5 (refusal phase) |
| Return the original answer when the pass fails | 3 (phase b), 6, echo (sink-down phase) |
| Run the pass before the stale re-check | 6 |

If an edit turns nothing red, the test it should reach is wrong. Fix the test, not the expectation.

- [ ] **Step 8: Run the affected suites**

Run, one at a time:
- `cargo test -j 4 -p rakka-agent --all-features -- --test-threads=4`
- `cargo test -p rakka-a2a --all-features`
- `cargo test -p rakka-example-continuous-goal-acceptance`
- `cargo test -p rakka-example-coordination-capability-acceptance`, which includes the stack margin.
- `cargo test -p rakka-example-multi-agent-goal-acceptance`

Expected: PASS. Read every existing test that fails. If it pins the old rule (a `Duplicate` or a refusal runs no pass), update it, and name it and the reason in the commit body. Anything else is a defect: stop and diagnose it.

Also run:
- `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`
- `cargo fmt --all -- --check`

- [ ] **Step 9: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/tests/common/mod.rs \
  crates/rakka-agent/tests/failed_run_ends_task.rs crates/rakka-agent/tests/retry_settles_owed_work.rs \
  crates/rakka-agent/tests/human_owned_tasks.rs crates/rakka-agent/tests/agent_terminate.rs
git commit   # subject: "Settle what a task owes before a retry or an ended task's refusal returns (issue #277)"
```

### Task 2: The delegation send converges from durable state

**Files:**
- Modify `crates/rakka-a2a/src/agents/delegation.rs`: `execute`'s `send_message` match (~373-442).
- Modify `crates/rakka-a2a/src/agents/service.rs`: `normalized_send` (~592) becomes `pub(crate)`.
- Test: `crates/rakka-a2a/tests/collaboration_surface.rs`.

**Interfaces:**
- Consumes: Task 1's rule, under which a retry's `Duplicate` fails while the sink is down.
- Produces (private to the executor): `async fn adopt_held_child(&self, tenant: &str, task: &str, delegation: &AgentDelegationRecord, absent: AgentDispatchError) -> Result<AgentA2aSendFinding, AgentDispatchError>`. This is the body of today's `AlreadyCreated` probe:
  - It reads `authoritative_task_view`.
  - A child whose provenance names this delegation answers `Sent`.
  - Any other child answers `Conflict` with `delegation-child-conflict`.
  - No record returns `absent`.
  - A read error returns its own `Invocation`.

- [ ] **Step 1: Make the fixture's history switchable**

In `collaboration_surface.rs`, add `struct SwitchableHistory`. It wraps an `InMemoryAgentTaskHistoryStore` plus an `Arc<AtomicBool>`, and while the flag is set its appends fail with a `Persistence` store error. `read` passes through. The `Service` alias, `Fixture::history`, and the task transport use it. Add `fn history_down(&self, down: bool)` to `Fixture`. Existing tests run with it up.

Extract the `record_for` and `intent_for` closures of `an_aged_out_replay_converges_on_its_own_child_instead_of_conflicting` into `fn delegation_record(parent_run: &AgentRunScope, slot: usize, key: &str) -> AgentDelegationRecord` and `fn send_intent(parent_run: &AgentRunScope, record: &AgentDelegationRecord) -> AgentRunEffect`. That test uses them.

- [ ] **Step 2: Write the failing tests**

```rust
/// The child's create commits and its settle pass fails on the history sink.
/// Within the effect's three attempts, with the sink down throughout, the send
/// answers Sent naming that child.
#[tokio::test]
async fn a_delegation_send_converges_while_the_task_history_sink_is_down() {
    // Instantiate the specialist. Build the record and intent for slot 0.
    // fixture.history_down(true).
    // Call executor.execute up to 3 times, stopping at the first Ok. That Ok is
    // Sent { child_task, .. }. The child's authoritative snapshot exists, and its
    // delegation provenance names record.delegation.
}

/// An ambiguous failure that committed nothing stays a retryable attempt with
/// its original error, and the re-send creates the child.
#[tokio::test]
async fn an_ambiguous_send_that_created_nothing_stays_retryable() {
    // fixture.tasks.crash_at(1, CrashPoint::BeforeWrite), on the child's create
    // transition.
    // execute answers Err(AgentDispatchError::Invocation { code, .. }), where code
    // is the crash's own store-error code.
    // fixture.tasks.survive(). execute answers Sent.
}
```

Run: `cargo test -p rakka-a2a --all-features --test collaboration_surface -- a_delegation_send_converges an_ambiguous_send`
Expected:
- **The first:** FAIL, three `Invocation` errors. This is the plan review's C1, measured on Task 1's code.
- **The second:** PASS. It pins the arm Step 3 adds for an absent child.

- [ ] **Step 3: Implement the check**

In `execute`, add an arm before `Err(error) => return finding_for_error(error)`:
- It matches `Err(RakkaAgentA2AError::Task(error)) if super::handoff::task_error_is_ambiguous(&error)`.
- It calls `self.service.normalized_send(&ServiceParams::new(), &send)` for the tenant and child task the send addressed.
- It returns `self.adopt_held_child(tenant, task, delegation, <today's Invocation from error>)`.
- If normalization fails, it returns today's `Invocation`.

The `AlreadyCreated` arm calls `adopt_held_child` with its `delegation-child-unreadable` error as `absent`. The new arm's comment follows the handoff executor's (`handoff.rs:495-524`): only a recorded child is proof, and an absent one stays retryable.

- [ ] **Step 4: Run the tests**

Run:
- the Step 2 command;
- `cargo test -p rakka-a2a --all-features`;
- `cargo test -p rakka-example-multi-agent-goal-acceptance`;
- `cargo clippy -p rakka-a2a --all-targets --all-features -- -D warnings`.

Expected: PASS, the first test included.

**Falsify:** remove the new arm. Expected: the first test goes red. Then restore it.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-a2a/src/agents/delegation.rs crates/rakka-a2a/src/agents/service.rs \
  crates/rakka-a2a/tests/collaboration_surface.rs
git commit   # subject: "Converge a delegation send on its durable child after an ambiguous failure (issue #277)"
```

### Task 3: Docs

**Files:**
- Modify `CHANGELOG.md`: a new first entry under `## Unreleased` → `### Fixed` (~145).
- Modify `docs/rakka-compatibility.md`:
  - a new `- Issue #277` entry after the #273 entry, before the blank line ahead of "Run the default compatibility matrix";
  - the #272 entry's "A lost owner" bullet (~1950);
  - the #236 entry's cost line (~1430);
  - the #231 entry's replay clause (~1334).

**Interfaces:**
- Consumes: the behaviour pinned by Tasks 1 and 2.

- [ ] **Step 1: Write the CHANGELOG entry**

It opens with `- **Behaviour change, \`rakka-agent\`, \`rakka-a2a\`** (issue #277): **a retry settles what an ended task still owes.**` It covers:
- **Before:** a retry answered `Duplicate`, and a refusal returned, each without a settle pass. An ended task's rows and exchanges stayed owed: the cancel to its run, and its dependents' outcomes.
- **Now:** both run the pass, and a pass that fails returns its error.
- **The slice 5.4 reversal:** a past-window human resubmission now fails while the history sink is backed up.
- **The delegation send:** it now converges by reading the child's record after an ambiguous failure.
- **Cost:** a retry now runs a whole pass.
- **Storage:** nothing stored changes.

It ends `Compatibility in \`docs/rakka-compatibility.md\`.`.

- [ ] **Step 2: Write the compatibility entry**

It opens `- Issue #277 ("a retry answered Duplicate never publishes the history an ended task still owes"):`, then a bold one-line rule, then `It adds no durable field, enum variant, schema version or error code.` Its sub-bullets:
- **Before.** A settle pass that ended a task and then failed left rows and exchanges owed. The retry the `Rejected` doc asks for answered `Duplicate` before any pass, and a refusal returned before one. Nothing else reaches an ended task, so dependents could stay `Blocked`.
- **Now.**
  - Both `Duplicate` sources run the pass, and so does a refusal by an ended task. List which `AgentTaskError` variants are refusals by naming the six infrastructure kinds excluded beyond `task_refusal_may_be_stale`'s five; codes follow from variants.
  - After `Ok`, every row is published and every owed exchange has been sent once. A delivery the transport lost stays owed, and the next pass re-sends it.
- **A first send can change too.** A command whose pass fails with an error outside the infrastructure five used to answer `Duplicate` through the stale re-check. It now returns that error.
- **What a caller sees.**
  - While the fault lasts, the fault's own error comes back in place of `Duplicate` or the refusal. Through the actor it is `Rejected` with the fault's code; through A2A it is an error, not a snapshot.
  - A caller with a fixed number of attempts must outlast the fault. Rakka's delegation send does: it reads the child's record.
  - The wake scanner gets `Rejected`. The entry stays pending, the task's later entries are held back, and the scanner redelivers each scan. A fault that never clears never converges.
- **The reversed rule.** The slice 5.4 echo, what changed, and why.
- **Cost.** A retry runs the same pass a committed command runs. It reads the task, may read the agent and the epoch agent, and re-sends outstanding exchanges. On an open task it can expire a deadline, cancel for a terminated agent, end an idle continuous root, or decide an assignment. Under two writers it can lose a compare-and-set, and it is safe to send again. A stale wake entry of an ended root runs a quiet pass each scan. A quiet pass writes nothing.
- **Unchanged.** `Describe`, refusals by an open task, infrastructure errors, and the original outcome a `Duplicate` carries.
- **Mixed builds.** A replica of an earlier build answers without the pass.
- **Upgrading.** A task that ended on an earlier build and still owes work is settled by the next retry or refused command sent to it. Otherwise a host settles it once. `agent_task_operational_snapshot`'s `owed_history` shows the rows owed.

- [ ] **Step 3: Rewrite the statements that become false**

- **The #272 entry, "A lost owner":** keep its first sentence. Then:
  - the command's retry, and a command the ended task refuses, each run a settle pass and publish the rows (issue #277); `Describe` does not;
  - an exchange delivered to the task publishes them too, and so does a command's headroom fence once 30 or more are owed;
  - otherwise one settle pass publishes them, once;
  - the same holds when the history sink or the last write fails.
- **The #236 cost line (~1430):** a wake refused outright by an open root ends with no settle pass. A wake answered as a duplicate, or one an ended root refuses, runs one (issue #277).
- **The #231 replay clause (~1334):** one clause saying that replay's pass now reads the terminated agent and requests the task's cancellation in the same call.
- **A sweep for anything else:** grep `docs/` and `crates/rakka-agent/src/task.rs` for "no settle pass", "writes nothing", "answered as a duplicate" and "from the dedup record". Judge each hit with the diff in hand.

- [ ] **Step 4: Run the doc checks**

Run:
- `cargo test -p rakka-agent --features otel --test compatibility_currency`
- `cargo test -p rakka-agent --test product_doc_currency`
- `cargo test -p rakka-testkit --test repository_hygiene`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add CHANGELOG.md docs/rakka-compatibility.md
git commit   # subject: "Document that a retry settles what an ended task owes (issue #277)"
```

### After all three tasks

- [ ] Run `scripts/validate.sh > "$SCRATCH/validate.log" 2>&1; echo "VALIDATE_EXIT=$?"` in the background, and wait for its notification.
  - Expected: `VALIDATE_EXIT=0`. Read the tail of the log for warnings.
  - If the workspace test step is killed, run the suites per crate instead, and report which steps ran.
- [ ] Run `cargo run -p rakka-example-multi-pod-agent-fault-soak` (about 2 minutes). It retries commands under injected faults, end to end, and has no `tests/` directory, so validation never runs its flow.
- [ ] Final whole-branch review: Fable 5.2 at Extra High effort.
