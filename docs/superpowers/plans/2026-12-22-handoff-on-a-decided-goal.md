# Handoff on a decided goal: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. The owner chose to build it in the session, with one review of the finished branch. Revised after its own review (Fable, 0 Critical, 4 Important, 9 Minor), which built it as first written and measured each story. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A task whose goal is decided refuses a handoff, and a handoff that a later decision strands goes back to the agent that made it.

**Architecture:** `record_handoff` gains one refusal. `settle_requested_cancellation`, the settle step that already acts on a decided goal, gains a release that runs before its ending rule and resolves the handoff through the existing `resolve_handoff_refusal`. Both live in `crates/rakka-agent/src/task.rs`.

**Tech Stack:** Rust, crate `rakka-agent`.

**Spec:** `docs/superpowers/specs/2026-12-22-handoff-on-a-decided-goal-design.md`

## Global Constraints

- The code is `handoff-goal-decided`, for the refusal and for the release.
- No stored field, enum variant, schema version or public type changes.
- A decision that ends the task itself (`requests_root_cancellation()`) keeps today's path: the task is cancelled, and the handoff resolves `task-cancel-requested`.
- `clippy -D warnings` across all targets. Every public item has a doc comment.
- Commits end with `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`.

## Review Focus

1. **A decision that races an offer in flight.** The target was already offered the task: it is left alone, accepts, and the source ends `HandedOff`. Taken back, the task would leak its budget and leave a live run nobody owns. (Task 2, test 9)
2. **The source's agent was terminated while the handoff waited.** The released task is cancelled `agent-terminated`, not left with a run that cannot work. (Task 2, test 6)
3. **The source run was cancelled while the handoff waited.** After the release it finishes winding down, and the task ends. (Task 2, test 7)
4. **An owner lost between the release and the source's answer.** The answer still arrives. (Task 2, test 8)
5. **A model that hands off again after the refusal.** Each try is refused, and the run can still finish. (Task 1, test 3)

---

### Task 1: Refuse a handoff on a decided goal

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`, `record_handoff` (6397)
- Create: `crates/rakka-agent/tests/handoff_on_a_decided_goal.rs`
- Modify: `crates/rakka-agent/tests/handoff_cancellation.rs`: delete `a_task_handed_off_after_its_goal_was_decided_ends_with_the_goal` (440) and `a_continuous_root_handed_off_after_its_goal_was_decided_stays_open` (507), and the imports only they use

**Interfaces:**
- Produces: `const HANDOFF_GOAL_DECIDED_CODE: &str = "handoff-goal-decided"`, private to `task.rs`.
- Produces, in the new test file: `world(kind: Kind, turns: Vec<AgentModelTurn>) -> (Fixture, Arc<common::ApplyingHandoffExecutor>)` with `enum Kind { OneOff, Continuous }`; `decide(fixture, reason)`, which reads the goal's current `status_revision` from the snapshot; `drive(fixture)`, which pumps and settles the task and both runs until nothing moves, tolerating errors.

The world is the one the deleted tests build. Copy their file-local `handoff_task_definition()` (3 loop iterations a run, of 12). Instantiate both agents, and wire `common::ApplyingHandoffExecutor`, not the deleted tests' file-local one. The continuous kind sets `goal_mode` to `common::continuous_goal_mode(common::wake_policy())`.

- [ ] **Step 1: Write the tests.**
  1. `a_handoff_on_a_decided_goal_is_refused_and_the_run_finishes`: for each kind and each of `CriteriaSatisfied` and `CriteriaNotMet`, with turns `[handoff, propose]`. Decide the goal, then drive.

     ```rust
     assert_eq!(task.status, AgentTaskStatus::Completed);
     assert!(task.handoff.is_none(), "nothing was recorded");
     assert_eq!(task.handoffs, 0, "the refusal uses up no handoff");
     assert_eq!(task.outstanding_escrow, 0);
     assert_eq!(source.status, AgentRunStatus::Completed);
     assert!(matches!(&cell.status, AgentHandoffStatus::Failed { code, .. } if code == "handoff-goal-decided"));
     ```

     The goal keeps its decision, and the task's history holds no `HandoffInitiated` row.
  2. `a_run_that_cannot_finish_without_the_handoff_ends_by_its_own_rule`: turns `[handoff]` only, so the run then spends its budget. One-off: `Failed` with `AgentTaskTerminalReason::RunFailed`. Continuous: `Cancelled`, reason `goal-criteria-not-met`. Both: `outstanding_escrow` 0.
  3. `a_run_that_hands_off_again_is_refused_again`: one-off, turns `[handoff, handoff, propose]`. The task ends `Completed` with `handoffs` 0.
- [ ] **Step 2: Run them.** `cargo test -p rakka-agent --all-features --test handoff_on_a_decided_goal`. Expected: all three FAIL. One-off tasks end `Cancelled`, and continuous ones stay `Created`.
- [ ] **Step 3: Implement.** In `record_handoff`, after the two `handoff-source-not-current` refusals and before `handoff-limit-exceeded`: when `task.goal_state` is present and its `status().is_terminal()`, return `AgentTaskError::HandoffRefused` with the code and the message `the task's goal is already decided, so no target can be assigned; the source keeps the task`.
- [ ] **Step 4: Run them.** Expected: PASS. Then `--test handoff_cancellation --test handoff_record --test handoff_recovery --test handoff_send_park --test goal_contract`. Expected: PASS.
- [ ] **Step 5: Commit.**

### Task 2: Release a stranded handoff

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`: `request_task_cancellation` (its `unminted_handoff`, ~6110), `goal_decision_ending_root` (6834, comment), `settle_requested_cancellation` (15199), `task_lifecycle_agent` (6846, comment)
- Test: `crates/rakka-agent/tests/handoff_on_a_decided_goal.rs`, and a unit test in `task.rs`, `mod lifecycle_agent_tests`

**Interfaces:**
- Consumes: `HANDOFF_GOAL_DECIDED_CODE`, `world`, `decide`, `drive` from Task 1; `resolve_handoff_refusal(state, code, now) -> AgentTaskResult<Vec<AgentExchangeEnvelope>>`.
- Produces: `fn handoff_never_offered(task: &AgentTask) -> bool`: the handoff is unresolved and its `target_generation` is `None`. `request_task_cancellation` uses it in place of its inline check.
- Produces: `fn handoff_stranded_by_goal(task: &AgentTask) -> bool`: `handoff_never_offered(task)`, and the goal's terminal decision does not `requests_root_cancellation()`.

- [ ] **Step 1: Write the tests.** Two setups make a handoff wait. `suspended_world(turns)`: continuous, `SuspendContinuousGoal`, then a drive; the task is `Created`. `blocked_world(turns)`: one-off, `DeclareDependency` on a task that does not exist, then a drive; the task is `Blocked`. Both assert that the handoff is `Initiated` with no `target_generation`. Tests use `suspended_world` unless they say otherwise.
  1. `a_handoff_stranded_by_a_later_decision_goes_back_to_its_source`: turns `[handoff, propose]`. Decide `CriteriaNotMet`. Right after the command: the handoff is `Refused { code: "handoff-goal-decided" }`, and the assignment is the source's, generation 1. After a drive: task and source `Completed`, `outstanding_escrow` 0, `handoffs` 1, the source's cell `AgentHandoffStatus::Refused` with the code, and one `HandoffRefused` history row whose detail is the code.
  2. `a_one_off_task_with_a_stranded_handoff_goes_back_to_its_source`: `blocked_world`. Decide and drive. The task ends `Completed`, not `Cancelled`, and the handoff is `Refused { code: "handoff-goal-decided" }`.
  3. `a_suspended_goals_handoff_goes_ahead_when_the_goal_resumes`: `ResumeContinuousGoal` instead of a decision. `target_generation` is 2, the handoff `Accepted`, the source `HandedOff`.
  4. `a_decision_that_ends_the_task_still_cancels_it_while_a_handoff_waits`: once with the goal decision `CancellationRequested`, once with `RetireContinuousGoal`. The task ends `Cancelled`, the handoff `Refused { code: "task-cancel-requested" }`, the source `Cancelled`. The handoff's code is the assertion that tells the cancel from the release.
  5. `a_repeat_of_a_recorded_handoff_is_answered_after_the_decision`: after test 1's story, apply `RecordHandoff` for the same record under a fresh operation id. `Applied`, and `handoffs` stays 1.
  6. `a_released_task_whose_source_agent_was_terminated_is_cancelled`: `blocked_world`. Terminate the source's agent, settle and drive, then decide and drive. The handoff is `Refused { code: "handoff-goal-decided" }`, the task `Cancelled`, reason `agent-terminated`, and the source run terminal. On a suspended continuous root an existing step cancels the root for its agent first, so the test would pass with no release.
  7. `a_released_task_whose_run_was_winding_down_ends`: cancel the source run itself while the handoff waits. It stays `Cancelling`. Decide and drive. The run ends `Cancelled`, the task `Cancelled` with reason `goal-criteria-not-met`, and `outstanding_escrow` is 0.
  8. `a_release_converges_across_every_crash_point`: count the writes from the decision on, for the task store and the run store, as `reference_writes` in `handoff_recovery.rs` does. Crash at each, before and after the write, then send the decision again under its own operation id and drive. Every window ends as test 1 does. Assert that the task store's reference count is at least 2. The window after the decision's own write holds what an earlier build leaves at rest, so assert it there: the goal decided, the handoff `Initiated`, the task `Created`. Then one settle pass must release it. From the same record, `AgentTaskEntityCommand::Cancel` instead of the pass ends the task `Cancelled` with the handoff `Refused { code: "task-cancel-requested" }`: the way out that Task 3 documents.
  9. `a_target_already_offered_the_task_is_left_alone`: `ResumeContinuousGoal`, then decide `CriteriaNotMet`, both through a task store with an empty `AgentExchangeRouter`, so the offer stays in the journal. Right after: the handoff `Initiated` with generation 2, the assignment the target's and `Offered`. After a drive with the fixture's router: the handoff `Accepted`, the source `HandedOff`.
  10. Unit, `only_a_handoff_a_criteria_decision_strands_is_released`: a table over `handoff_stranded_by_goal`. True for a never-offered handoff under `CriteriaSatisfied`, `CriteriaNotMet`, `ExecutionFailed`, `BudgetExhausted` and `Stagnant`. False for the five reasons that end the root, for an active, proposed or waiting goal, for no goal, for a settled handoff, and for one whose target was offered. The goal records come from `goal_state()` in `agent_run_cap_tests` (18974), made `pub(super)`.
- [ ] **Step 2: Run them.** Expected: 1, 2, 6, 7 and 8 FAIL. 5 fails at its setup. 3, 4 and 9 PASS already, as guards. 10 does not compile until the function exists.
- [ ] **Step 3: Implement.** Add the two functions beside `goal_decision_ending_root`. In `settle_requested_cancellation`, for a task with no cancellation marker: `would_advance` is also true when `handoff_stranded_by_goal(task)`, and the write checks that first and returns `resolve_handoff_refusal(state, HANDOFF_GOAL_DECIDED_CODE, now)`. Both conditions are read again inside the write, as the ending rule is.
- [ ] **Step 4: Correct the comments.** `goal_decision_ending_root`: its second case no longer describes a run handing the task off. `settle_requested_cancellation`: say what it releases and why that comes first. `task_lifecycle_agent`: the assignment decision no longer settles every handoff; a decided goal's is released.
- [ ] **Step 5: Run them.** Expected: PASS, with the files of Task 1, step 4.
- [ ] **Step 6: Falsify, one change at a time.** Each must fail the named test at its own assertion, not in its setup.

  | Change | Test that fails |
  |---|---|
  | no refusal in `record_handoff` | Task 1, test 1 |
  | no release | 1, 2, 6, 7, 8 |
  | the release after the ending rule | 2 |
  | the release ignores `requests_root_cancellation()` | 4 |
  | the release ignores `target_generation` | 9 and 10 |
  | the refusal before the repeat's echo | 5 |

- [ ] **Step 7: Commit.**

### Task 3: Docs

**Files:** `docs/rakka-agents.md`, `docs/rakka-compatibility.md`, `CHANGELOG.md`

- [ ] **Step 1: `docs/rakka-agents.md`.** Replace the sentences on a task handed off after its goal was decided (~1128 and ~1146) with the new rule: the handoff is refused, a waiting one goes back to its source, and the task then ends with its run. In the time-limit bullet (~536-539), "or the target refuses the handoff" also covers the task taking the handoff back.
- [ ] **Step 2: `docs/rakka-compatibility.md`.** Add a #274 entry after #278's, with Before, Now, What a deployment sees, Unchanged, Mixed builds and Upgrading. Name the two ways a handoff can wait: a parked goal, as a suspended continuous goal is, and a dependency declared after the run began. Upgrading covers four things: how to find a task this changes (open, its goal decided, its `handoff` unresolved with no target generation); that nothing prompts its first pass, and `AgentTaskEntityMessage::Settle` is what runs one; that the agent then goes back to work and spends, or ends at once if its run is past a time limit, with dependents under the default policy cancelled; and to cancel the task first if that is not wanted. Add `handoff-goal-decided` to the list of `handoff-*` codes (112). Point the #254 row (~1738) and the #273 bullet (~1970) at the new entry, and drop the name of the deleted test.
- [ ] **Step 3: `CHANGELOG.md`.** A behaviour-change line, first under Unreleased, Fixed. In the #273 line, change the sentence that says such a root still stays open.
- [ ] **Step 4: Check.** `cargo test -p rakka-agent --features otel --test compatibility_currency --test product_doc_currency`, `cargo test -p rakka-testkit --test repository_hygiene`, and `grep -rni "issue #274 asks\|still stays open (issue #274)" docs/*.md CHANGELOG.md crates` finds nothing.
- [ ] **Step 5: Commit.**

### After the tasks

- [ ] Every step of `scripts/validate.sh`, then `cargo run -p rakka-example-coordination-capability-acceptance`, which hands a task off.
- [ ] A review of the whole branch with Fable 5.2 at Extra High effort.
