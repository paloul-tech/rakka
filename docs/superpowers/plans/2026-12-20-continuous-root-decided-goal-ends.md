# A Decided Continuous Goal Ends a Root That Has No Run: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An agent-owned continuous root whose goal is decided ends `Cancelled`, `goal-<code>`, once nothing is out on its budget ledger (issue #273).

**Architecture:** One added case in `goal_decision_ending_root` (`crates/rakka-agent/src/task.rs`): an agent-owned continuous root whose escrow ledger has no outstanding child. Everything after it is the existing cancellation path in `settle_requested_cancellation`, which every settle pass and every exchange's local progress already runs. Docs say what changed.

**Tech Stack:** Rust (MSRV 1.88), tokio tests, the `rakka-agent` test kit (`Fixture`, `ScriptedDispatcher`, `CrashingStateStore`).

**Spec:** `docs/superpowers/specs/2026-12-20-continuous-root-decided-goal-ends-design.md` (approved 2026-12-20).

## Global Constraints

- No durable change: no new field, enum variant, schema version, error code or reason code.
- The end is `AgentTaskTerminalReason::CancellationRequested { reason: "goal-<code>" }`: `goal-criteria-satisfied`, `goal-criteria-not-met`. The goal keeps its own decision (`Satisfied`, `Unsatisfied`).
- Unchanged: a human-owned continuous root; a continuous root whose goal is not decided; a decided root whose own run is live; an epoch already running when the gate closes (it runs to its end, and the root ends after).
- Workspace lints: every public item documented, `clippy -D warnings`, `cargo fmt`. `scripts/validate.sh` exits 0 before the branch is done (redirect its output to a file and capture `$?`).
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. The repository is public: no host, customer or personal details.

## Review Focus

1. **A root already stuck when the new build arrives** (goal decided, ledger empty, no marker): its first settle pass ends it, once. Pinned by Task 1's `a_decided_root_its_lost_owner_did_not_end_is_ended_by_the_next_pass`, which builds that state by losing the owner after the decision commits.
2. **A wake parked behind the running epoch before the decision**, and one delivered after it: neither starts an epoch, and neither holds the root open once the running epoch's result is accepted. Pinned by `a_running_epoch_holds_the_decided_root_open_until_its_result`.
3. **A decided root whose own run is live:** not ended and not sent a run-cancel until that run ends. Pinned by `a_decided_root_is_left_to_its_live_run_and_ends_when_it_fails`.
4. **Settle passes after the end:** they write nothing and record no second `Terminated` row. Pinned in `a_decided_goal_ends_a_root_whose_own_run_failed`.
5. **Dependents**, the issue's headline symptom: a default-policy dependent hears the end and is cancelled. Pinned by `a_dependent_of_the_decided_root_hears_its_end`.

Not pinned, for the reviewer: a decision reached through the goal-evaluation exchange from the root's own run, rather than the operator's `RecordGoalDecision`. The rule reads only the goal's recorded decision, whatever door recorded it.

---

### Task 1: The decided-goal rule covers a continuous root with nothing out

**Files:**
- Create: `crates/rakka-agent/tests/decided_continuous_root.rs`
- Modify: `crates/rakka-agent/tests/goal_contract.rs` (`a_decided_goal_leaves_a_continuous_root_open`, about line 913)
- Modify: `crates/rakka-agent/src/task.rs`: `goal_decision_ending_root` and its doc (about 6809-6830); the doc of `settle_requested_cancellation` (about 15086-15090); the doc and inline comment of `continuous_epoch_agent` (about 6862-6866, 6874-6876)
- Modify: `crates/rakka-agent/src/task/ended_run.rs`: the doc of `ended_run`, its fourth condition (about 66-67)

**Interfaces:**
- Consumes: the test kit as it is: `Fixture::{apply_task_command, apply_task_command_at, settle_task_at, task_snapshot, pump, pump_epoch, run_at, instantiate_agent}`, `fx.tasks.{reset_writes, crash_at, assert_crash_fired}`, `common::ended_run::{generation, stored_state, task_history, task_revision, run_status}`, and the common builders `unbounded_task_definition`, `continuous_goal_mode`, `wake_policy`, `goal_spec`, `goal_spec_draft`, `goal_evaluation`, `provenance`, `scheduled_wake_binding`, `epoch_scopes_for`, `calling`. Public API: `run_cancel_operation_id`, `wake_admission_command`, `load_agent_task_state`.
- Produces: nothing later tasks call. The rule's signature is unchanged: `fn goal_decision_ending_root(task: &AgentTask) -> Option<&'static str>`.

- [ ] **Step 1: Write the failing tests**

`decided_continuous_root.rs`, its module doc stating the rule. Fixture: `ScriptedDispatcher::new().with_turn(calling("lookup", {"n":1})).with_turn(proposing()).with_turn(proposing()).with_tool_failure("lookup", "tool-unavailable", "the tool is down")`, so the root's own run fails and each epoch proposes. Helpers:
- `create_root`: an agent-owned continuous root. `unbounded_task_definition()`, assignee `agent_id()`, goal `goal_id()`, `continuous_goal_mode(wake_policy())`, `goal_spec: Some(goal_spec_draft(goal_spec(), true))` (activated, no evaluator). Its own run is accepted at once.
- `decision_command(revision, reason)` and `decide(fx, reason)`: `RecordGoalDecision` with `goal_evaluation()`, `provenance(30)`, and the snapshot's goal `status_revision`.
- `fail_own_run`: `pump`, then settle the run until `outstanding_escrow == 0`, with no settle pass of the root. Asserts the run is `Failed`.
- `assert_ended_for(snapshot, reason, goal)`: status `Cancelled`, `terminal_reason == CancellationRequested { reason: format!("goal-{}", reason.code()) }`, goal view status `goal`.
- `assert_still_open`: status `InProgress`, no cancellation marker.
- `run_cancels(fx) -> (pending, settled)`: the journal entries holding `run_cancel_operation_id(task, generation 1)`.
- `status_at(fx, scope) -> Option<AgentTaskStatus>` through `load_agent_task_state`.

Tests:
1. `a_decided_goal_ends_a_root_whose_own_run_failed`, over `(CriteriaSatisfied, Satisfied)` and `(CriteriaNotMet, Unsatisfied)`, a fresh fixture each:
   - Fail the own run and settle the root 3 times: still open, `outstanding_escrow == 0`.
   - `decide`. Straight after the command, with no further pass: `assert_ended_for`, and exactly 1 `Terminated` row in the history.
   - `run_cancels == (0, 1)`, and the run is still `Failed`.
   - 2 more settle passes leave the record's revision unchanged, with still 1 `Terminated`.
2. `a_decided_root_is_left_to_its_live_run_and_ends_when_it_fails`:
   - `decide` while the run is live, then settle 3 times: still open, `outstanding_escrow == 1`, goal `Satisfied`, `run_cancels == (0, 0)`.
   - `fail_own_run` (no root pass): `assert_ended_for(.., CriteriaSatisfied, Satisfied)`.
3. `a_running_epoch_holds_the_decided_root_open_until_its_result`:
   - Fail the own run, then deliver wakes due at 5 and 65,000: `outstanding_escrow == 1`.
   - `decide`, then deliver a wake due at 125,000 (reply ignored), then settle twice: still open, `outstanding_escrow == 1`.
   - `pump_epoch` the first wake's epoch: it is `Completed`, then `assert_ended_for`.
   - The two later wakes' epoch tasks do not exist (`status_at == None`), and `outstanding_escrow == 0`.
4. `a_decided_root_its_lost_owner_did_not_end_is_ended_by_the_next_pass`:
   - Fail the own run and settle twice, then `reset_writes`, `crash_at(1, AfterWrite)`. The decision command returns `Err`, and `assert_crash_fired(1, AfterWrite)`.
   - The root is still open, its goal `Satisfied`.
   - One settle pass: `assert_ended_for`. Two more: still 1 `Terminated`.
5. `a_dependent_of_the_decided_root_hears_its_end`:
   - A human-owned task `follow-up` (`task_definition().with_ownership(Human)`) declares a `CancelDependents` dependency on the root's task id. It is `Blocked`.
   - Fail the own run and `decide`, then 4 rounds of one root pass plus one dependent pass: the dependent is `Cancelled`.

In `goal_contract.rs`, `a_decided_goal_leaves_a_continuous_root_open` becomes `a_decided_goal_ends_a_continuous_root_that_never_had_a_run`, with the same setup (an agent-owned continuous root whose agent does not exist, never assigned). After the `CriteriaSatisfied` decision command:
- status `Cancelled`, reason `goal-criteria-satisfied`;
- the goal view `Satisfied`, its terminal `CriteriaSatisfied`.

Its doc says why: a decided goal retires the gate, so no epoch can come, and nothing else would end the root (issues #254, #273).

- [ ] **Step 2: Run them to verify they fail**

Run: `cargo test -p rakka-agent --test decided_continuous_root --test goal_contract --no-fail-fast`
Expected: 6 FAILED, each at its end assertion: the root's status `InProgress` (`Created` for the goal-contract test), the dependent `Some(Blocked)`. Every earlier assertion holds, including the running epoch's result recorded and the lost owner's decision committed. goal_contract's other 15 tests pass.

- [ ] **Step 3: Extend `goal_decision_ending_root` in `crates/rakka-agent/src/task.rs`**

"Nothing else ends it" becomes: agent-owned, and either finite with no assignment (as today) or continuous with no outstanding child in `task.escrow` (`task.escrow.outstanding().next().is_none()`). The doc's last paragraph ("A continuous one works through its epochs...") is replaced by the second case and why: the decision retired the gate, so no epoch can come, and an empty ledger proves that its own run, if any, has ended and that no epoch runs. That is the proof `ended_run` uses. An offered assignment holds a child too, so it waits.

Doc updates:
- `settle_requested_cancellation`: "Any other decision ends an agent-owned finite root that holds no assignment" now names both cases.
- `continuous_epoch_agent`: the doc and inline comment saying a criteria-decided goal "is left to its coordinator's completion" now say: to its own run while that run is live, or to the person who submits a human-owned root's result, and that once nothing is out the decided goal ends an agent-owned root (issue #273).
- `ended_run`'s fourth condition adds that a decided continuous root ends through its goal instead (issue #273).

- [ ] **Step 4: Run them to verify they pass, with the guards**

Run: `cargo test -p rakka-agent --test decided_continuous_root --test goal_contract --test failed_run_ends_task --test agent_terminate`
Expected: all pass, including `a_continuous_root_whose_own_run_failed_keeps_admitting_epochs` (gate open) and `a_decided_goal_is_left_to_its_coordinator` (human-owned).

Then: `cargo test -p rakka-agent --all-features --no-fail-fast > <log> 2>&1; echo $?`
Expected: exit 0. The prototype run with the fix had 174 ok result lines, and only the goal-contract test above failed before it was flipped.

Then: `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings` and `cargo fmt --all -- --check`.
Expected: clean.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/src/task/ended_run.rs crates/rakka-agent/tests/decided_continuous_root.rs crates/rakka-agent/tests/goal_contract.rs
git commit -m "A decided goal ends a continuous root with nothing out (issue #273)"
```

### Task 2: Say what happens to such a root

**Files:**
- Modify: `docs/rakka-agents.md`: the paragraph "A decided goal ends a root that has no run" (about 1102-1111); the epoch paragraph's "The goal's root is the exception..." (about 1133-1135); "A goal its criteria decided retires the gate and is left to its coordinator's completion" (about 1183-1185)
- Modify: `docs/rakka-compatibility.md`: the #254 table row "A continuous goal's root whose own run failed | Unchanged..." (about 1739), and a new #273 entry after the #269 entry, before "Run the default compatibility matrix:" (about 1946)
- Modify: `CHANGELOG.md`: a line first under `## Unreleased` → `### Fixed` (about 143)

**Interfaces:**
- Consumes: Task 1's behaviour and its measured facts. The end lands in the decision command's own pass when the ledger is already empty, and otherwise in the pass or exchange that takes the last budget home. A run-cancel goes to an ended accepted run, and is answered, and the run stays as it ended.
- Produces: nothing.

- [ ] **Step 1: Edit `docs/rakka-agents.md`**

- The decided-goal paragraph gains the continuous case: an agent-owned continuous root ends the same way once nothing is out on its ledger, so after its own run (if any) has ended and any running epoch's result is in.
- The epoch paragraph's exception says it holds while the goal is undecided.
- The closed-gate sentence names who a decided goal is left to (its live run, or a person for a human-owned root), and that otherwise the decision ends the root.

- [ ] **Step 2: Edit `docs/rakka-compatibility.md`**

- The #254 row says: unchanged while the goal is undecided; see #273 once it is decided.
- The #273 entry, in the #269 entry's form:
  - The lead names the issue and the behaviour change, and says no durable field, enum variant, schema version, error code or reason code is added.
  - Sub-bullets **Before.**, **Now.** (the reason, the goal keeps its decision), **When.** (the three ways it lands), **The run-cancel.**, **Dependents and parents.** (`CancelDependents` dependents are cancelled; a delegating parent hears a cancelled child; before, both waited), **Unchanged.**, **Mixed builds.** and **Upgrading.** (a stuck root ends on its first settle pass after the upgrade).
  - The entry also names the flipped #254 test's case: an agent-owned continuous root never assigned a run.

- [ ] **Step 3: Add the CHANGELOG line**

`**Behaviour change, `rakka-agent`** (issue #273): **a decided continuous goal ends a root that has no run.**` followed by two or three sentences: what was stuck, the end and its reason, when it waits (live run, running epoch), dependents, and the pointer "Compatibility in `docs/rakka-compatibility.md`."

- [ ] **Step 4: Run the doc checks**

Run: `cargo test -p rakka-agent --features otel --test compatibility_currency --test product_doc_currency; cargo test -p rakka-testkit --test repository_hygiene`
Expected: all pass.

- [ ] **Step 5: Commit, then validate the branch**

```bash
git add docs/rakka-agents.md docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Document that a decided goal ends a continuous root with no run (issue #273)"
```

Then: `scripts/validate.sh > <log> 2>&1; echo $?`
Expected: exit 0.

Then: `cargo run -p rakka-example-continuous-goal-acceptance` and `cargo run -p rakka-example-multi-agent-goal-acceptance`.
Expected: each exits 0 and prints the output its README documents.
