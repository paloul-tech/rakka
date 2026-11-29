# An Idle Continuous Root of a Terminated Agent Ends: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A continuous goal of a terminated agent ends on its root's next settle pass while no epoch is running. That covers a paused goal, a `Proposed` goal, and an idle `Active` goal (issue #236, option B).

**Architecture:** One pure naming function and one settle step in `crates/rakka-agent/src/task.rs`. They reuse PR #235's agent read and its cancellation commit. The step runs after #235's `observe_agent_termination`. It names an agent only while the root's wake controller lists no active occurrence. So a wake that admits, coalesces or pends an epoch reads nothing, because its command's settle sees the running epoch. Then the product docs.

**Tech Stack:** Rust workspace with MSRV 1.88, crate `rakka-agent`, tokio tests.

**Spec:** `docs/superpowers/specs/2026-11-29-idle-continuous-root-ends-design.md`. Background: `docs/superpowers/specs/2026-11-29-terminate-ends-agent-work-design.md` (#231, PR #235). The branch is `idle-continuous-root-ends`, stacked on `terminate-ends-agent-work`.

## Global Constraints

- The reason is `"agent-terminated"`. The operation id comes from #235's `agent_terminated_operation_id(&self.scope)`: `[tenant, task, "agent-terminated"]` under `AgentOperationKind::Command`.
- **Read** with #235's `AgentTaskEntityStore::agent_terminated(&self, agent: &AgentId, skipped: &str) -> AgentTaskResult<Option<bool>>`. `None` means the read failed and the step skips.
- **Commit** with #235's `request_agent_terminated_cancellation(&mut self, agent: &AgentId, names: fn(&AgentTask) -> Option<AgentId>, now: AgentTimestampMillis)`. Pass `idle_continuous_epoch_agent` as `names`, so the commit re-checks it.
- **The step's warning message, verbatim:** `"the settle pass could not read the idle continuous root's epoch agent; it skips the terminated-agent check until the next pass"`. The helper logs it with `code` only.
- **The step runs on the settle pass only,** in `settle_side_effects` directly after `self.observe_agent_termination(now).await?;`. Never in `make_local_progress`, never in a command's transition.
- **A wake that admits, coalesces or pends an epoch reads no agent.** A root whose controller lists an active occurrence reads nothing on its settle.
- **The gate retirement this step makes is not counted on `rakka.agent.goal.lifecycle`.** It is a settle-pass request (the #198 rule in `docs/rakka-compatibility.md`).
- **#235's accept-path step, `observe_cancelled_epoch`, stays unchanged in behaviour.**
- **No durable shape changes:** no field, status, code, decision kind or record shape.
- **Build rules:**
  - Every public item has a doc comment, and clippy runs with `-D warnings`.
  - Use `--all-features` on every cargo command.
  - If a test overflows the stack, box the large future. Never raise stack sizes. The crate boxes futures per issue #162.
  - Never add `-D warnings` to the doc build.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Implementers run neither `cargo clean` nor `scripts/validate.sh`; the controller runs both.

## Review Focus

1. **A goal deadline that passed in the same pass as the terminate.** The root ends with the deadline's reason, `goal-deadline-expired`, not `agent-terminated`. Test: `an_idle_root_whose_deadline_passed_keeps_its_reason` (Task 1).
2. **A paused gate holding a parked occurrence.** The root ends, and the parked occurrence admits nothing afterwards. Test: the paused test delivers one wake while paused (Task 1).
3. **An agent-owned root whose epochs go to a different agent.** The root reads that agent when idle, and reads the same agent only once. Test: `an_agent_owned_root_reads_a_distinct_epoch_agent_when_idle` (Task 1).
4. **An epoch admitted between the read and the commit.** It commits nothing, because the naming function names no agent while an occurrence is active. Test: the inline posture test `an_active_occurrence_names_no_agent` (Task 1). The commit re-asks the same function.
5. **A debug build's stack, with one more awaited read in the settle pass.** The stack-margin guard passes. Check: `cargo test -p rakka-example-coordination-capability-acceptance --test stack_margin` (Task 1, Step 6).

---

### Task 1: The idle root's settle step

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`
  - add `idle_continuous_epoch_agent` beside `continuous_epoch_agent` (about :6589-6605);
  - add the store method `observe_idle_continuous_root` beside `observe_agent_termination` (about :13521);
  - make one call in `settle_side_effects` (about :13874);
  - add inline tests in `mod lifecycle_agent_tests` (about :16615);
  - update the doc comments this makes false.
- Test: `crates/rakka-agent/tests/agent_terminate.rs`.

**Interfaces:**
- Consumes (from #235):
  - `agent_terminated`;
  - `request_agent_terminated_cancellation`;
  - `task_lifecycle_agent(task: &AgentTask) -> Option<AgentId>`;
  - `AgentTask::wake_controller: Option<AgentWakeControllerState>` and `AgentWakeControllerState::active(&self) -> &[AgentActiveWake]`;
  - `task.goal_mode.continuous()` with `.epoch: Option<Box<AgentEpochSpec>>` and `.assignee`.
- Test helpers already in `agent_terminate.rs` and `tests/common/mod.rs`:
  - `proposing_fixture`, `terminated()`, `wake`, `admission`, `admitted`, `task_at`, `root_controller`, `task_entity_over`, `router_over`, `epoch_result`, `assert_skip_warnings_carry_no_ids`;
  - `FailingLoadStore` and `fx.agents.loads()`/`reset_loads()`;
  - `fx.tasks.writes()`/`reset_writes()`;
  - `create_continuous_control_task`, `create_continuous_task_with_mode`, `continuous_goal_mode_with_epoch`, `continuous_goal_control_creation_command`, `goal_spec_draft`, `goal_spec`;
  - `instantiate_agent_at`, `terminate_agent_at`.
- Produces: `fn idle_continuous_epoch_agent(task: &AgentTask) -> Option<AgentId>` (private) and `async fn observe_idle_continuous_root(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()>` (private).

- [ ] **Step 1: Write the inline posture tests** in `mod lifecycle_agent_tests`. Each test constructs the task the way the module's existing fixtures do, and asserts `idle_continuous_epoch_agent(&task)`:
  - `an_idle_control_root_names_its_epoch_agent`: a human-owned continuous root, an epoch spec naming `epoch-agent`, no active occurrence. Returns `Some(epoch-agent)`. A root with no controller also returns it.
  - `an_active_occurrence_names_no_agent`: the same root after its controller admits one occurrence. Returns `None`.
  - `an_ended_or_marked_root_names_no_agent`: a terminal root, and a root carrying a cancellation marker. Both return `None`.
  - `a_root_without_an_epoch_spec_names_no_agent`: a non-continuous task, and a continuous root whose `epoch` is `None`. Both return `None`.
  - `an_agent_owned_root_names_only_a_distinct_epoch_agent`: an agent-owned root assigned to `support`. With epoch assignee `support` it returns `None`; with `specialist` it returns `Some(specialist)`. The same holds for an unassigned root whose assignee is `support`.

- [ ] **Step 2: Write the integration tests** in `agent_terminate.rs`, in a new `// --- an idle continuous root (issue #236) ---` section after the continuous-goal tests:
  - `a_paused_goal_of_a_terminated_agent_ends_on_its_next_settle`:
    1. Instantiate the agent, create a control root, `SuspendContinuousGoal` it (shape as in `goal_lifecycle.rs:113`), and apply one `admission(&wake(5))`. Assert it is not admitted.
    2. `terminate_agent()`, then `settle_task_at(&task_scope())` up to 3 rounds.
    3. Assert: the root is `(Cancelled, Some(terminated()))`; `root_controller` is `(Retired, 0, 0)`; no epoch task exists for that wake.
  - `a_proposed_goal_of_a_terminated_agent_ends_on_its_next_settle`:
    1. Create with `continuous_goal_control_creation_command(continuous_goal_mode(wake_policy()), goal_spec_draft(goal_spec(), false))`.
    2. Terminate, then settle.
    3. Assert: the root is `(Cancelled, Some(terminated()))`, and its goal record is `Cancelled`, decided `root-task-cancelled`.
  - `an_idle_goal_of_a_terminated_agent_ends_without_a_wake`:
    1. Create an `Active` control root, terminate, and settle.
    2. Assert: the root is `(Cancelled, Some(terminated()))`; `root_controller` is `(Retired, 0, 0)`.
    3. Apply a later `admission(&wake(5))`. Assert it is not admitted, and no epoch task exists.
  - `an_idle_goal_of_an_active_agent_reads_once_and_writes_nothing`:
    1. Create an `Active` control root with the agent active, then `reset_loads()` and `reset_writes()`.
    2. Run one `settle_task_at`.
    3. Assert: `fx.agents.loads() == 1`, `fx.tasks.writes() == 0`, and the root is not marked.
  - `an_agent_owned_root_reads_a_distinct_epoch_agent_when_idle`. Set up `AGENT` and `SPECIALIST`, both instantiated and active, and an agent-owned root made with `create_continuous_task_with_mode(continuous_goal_mode_with_epoch(wake_policy(), Some(AgentEpochSpec { definition: task_definition(), assignee: <SPECIALIST>, observation_scope: None })))`.
    1. After `reset_loads()`, one settle gives `loads() == 2`.
    2. `terminate_agent_at(<SPECIALIST scope>)` only, then settle. The root is marked `CancellationRequested { reason: "agent-terminated" }` while `AGENT` stays active.
    3. A second fixture whose epoch assignee is `AGENT` gives `loads() == 1` for one idle settle.
  - `a_failed_epoch_agent_read_then_an_idle_settle_ends_the_goal`:
    1. Follow `a_failed_epoch_agent_read_costs_one_more_epoch` up to its failed accept-path read.
    2. Run `fx.settle_task_at(&task_scope())` with no wake, through the working store.
    3. Assert: the root is `(Cancelled, Some(terminated()))`; `root_controller` is `(Retired, 1, 1)`, so no second epoch.
  - `a_failed_idle_root_read_skips_the_step_with_a_warning`:
    1. Create an idle control root, terminate, and `CapturingSubscriber::install_global()`.
    2. Settle through `task_entity_over(&fx, &task_scope(), failing)` with loads failing. The pass returns `Ok` and the root is unmarked; then call `assert_skip_warnings_carry_no_ids(&logs, "the settle pass could not read the idle continuous root's epoch agent")`.
    3. A settle through the working store marks the root with `agent-terminated`.
  - `an_idle_roots_retirement_is_not_counted`:
    1. Follow `the_cancelled_epoch_steps_retirement_is_counted`'s metrics pattern (`.with_metrics`), with an idle control root of a terminated agent.
    2. Settle once.
    3. Assert: the `rakka.agent.goal.lifecycle` transitions recorded by that settle are `[]`, and the root is marked `agent-terminated`.
  - `an_idle_root_whose_deadline_passed_keeps_its_reason` (Review Focus 1):
    1. Build a control root with a goal contract, `goal_spec()` with `deadline = Some(5_000)`, activated. Pattern: `a_goal_decision_recorded_first_keeps_its_reason`.
    2. Set the clock to 6,000, terminate, and settle once.
    3. Assert: the marker reason is `"goal-deadline-expired"`.

- [ ] **Step 3: Run the new tests and see them fail**
  - Run: `cargo test -p rakka-agent --all-features --lib lifecycle_agent_tests` and `cargo test -p rakka-agent --all-features --test agent_terminate`.
  - Expected:
    - The inline tests fail to compile, because `idle_continuous_epoch_agent` is not defined.
    - These fail:
      - the paused, proposed, idle-terminated, failed-then-settle, failed-read and not-counted tests, because the root stays unmarked;
      - the distinct-agent test, on `loads()` 1 instead of 2;
      - the read-once test, on `loads()` 0 instead of 1.
    - These pass already and are guards: `an_idle_root_whose_deadline_passed_keeps_its_reason`, and #235's `an_ordinary_wake_reads_no_agent`. Record the outcome of each test.

- [ ] **Step 4: Implement**
  - **`idle_continuous_epoch_agent`** returns `None` for any of these:
    1. a terminal task, or one carrying a cancellation marker;
    2. no `goal_mode.continuous()`, or no epoch spec;
    3. `wake_controller` listing an active occurrence;
    4. the epoch assignee equal to `task.assignment.agent`, or else to `task.assignee`.

    Otherwise it returns the epoch assignee. Its doc says why each case is excluded, and that the commit re-asks it.
  - **`observe_idle_continuous_root`** follows `observe_agent_termination`'s shape: name, read with the verbatim message, return unless `Some(true)`, then commit.
  - **The call** goes after `observe_agent_termination` in `settle_side_effects`, with a one-line comment saying why it comes after the requested-cancellation step.
  - **Doc comments made false.** Update them to say what holds now:
    - the wake comment at about :12898-12906;
    - `observe_cancelled_epoch`'s "Wakes stay read-free…" paragraph and its "A root whose gate admits nothing…" paragraph (about :13552-13570);
    - `continuous_epoch_agent`'s doc;
    - the `AgentTaskEntityStore` struct doc on the agents a task reads (about :12172);
    - in `agent_terminate.rs`: the module doc (:37-43), and the docs of `a_failed_epoch_agent_read_costs_one_more_epoch` and the tests at about :3431 and :3663.

    Grep `crates/rakka-agent/src` and `agent_terminate.rs` for `read-free`, `admits nothing`, `admits no epoch` and `reads no agent`, and correct every hit this change makes false.

- [ ] **Step 5: Run the tests and see them pass**
  - Run:
    - `cargo test -p rakka-agent --all-features --lib`
    - `cargo test -p rakka-agent --all-features --test agent_terminate --test epoch_lifecycle --test epoch_admission_ledger --test wake_scanner --test cancel_closes_the_wake_gate --test goal_lifecycle --test goal_contract --test agent_metrics --test team_claim_assignment`
  - Expected: all pass.
  - A pre-existing test whose agent-read count changes because an idle root now reads once is updated to the count the code gives. For example, `a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on` if its pump settles the idle root. The assertion message must say why, and the test is never deleted or weakened. Report each change.

- [ ] **Step 6: Run the whole crate, the stack guard, clippy and fmt**
  - Run:
    - `cargo test -p rakka-agent --all-features > <scratch>/t1-crate.txt 2>&1; echo "exit=$?"`
    - `cargo test -p rakka-example-coordination-capability-acceptance --all-features --test stack_margin`
    - `cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`
    - `cargo fmt --all -- --check`
  - Expected: exit 0 and every `test result: ok`.

- [ ] **Step 7: Falsify.** Make each break, run the named tests, record the failure, restore, and `touch` the file:
  - **F1, drop the call** in `settle_side_effects`. Fails: paused, proposed, idle-terminated, distinct-agent, failed-then-settle.
  - **F2, ignore the active-occurrence check.** Fails: `an_ordinary_wake_reads_no_agent` and `an_active_occurrence_names_no_agent`.
  - **F3, drop the same-agent check.** Fails: the distinct-agent test's same-agent count, 2 instead of 1, and `an_agent_owned_root_names_only_a_distinct_epoch_agent`.
  - **F4, move the call before `settle_requested_cancellation`.** Fails: `an_idle_root_whose_deadline_passed_keeps_its_reason`.
  - **F5, propagate the read error** instead of skipping. Fails: `a_failed_idle_root_read_skips_the_step_with_a_warning`.
  - **F6, count the retirement** with `record_lifecycle_transition`. Fails: `an_idle_roots_retirement_is_not_counted`.

- [ ] **Step 8: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/tests/agent_terminate.rs
git commit -m "End an idle continuous root of a terminated agent on its settle pass (issue #236)" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

### Task 2: Docs

**Files:**
- Modify:
  - `docs/rakka-compatibility.md`: a new #236 entry directly after the #231 entry, and amendments to the #231 entry.
  - `docs/rakka-agents.md`: the continuous-goal paragraphs (about :706-750) and "Stopping an agent" (about :880-890).
  - `CHANGELOG.md`, under `## Unreleased`: the `Not covered` line (about :39), the continuous-goal line (about :67), and new #236 bullets.
  - `docs/plans/rakka-agent/spec.md`: the §6.2 sentence at about :231-234.
  - `docs/superpowers/specs/2026-11-29-terminate-ends-agent-work-design.md`: one line in §9.7 pointing at #236.
  - `docs/superpowers/specs/2026-11-29-idle-continuous-root-ends-design.md`: a new §7 "As built".

**Interfaces:**
- Consumes: Task 1's behaviour, its test names, and its report (`task-1-report.md` in the plan workspace), including its falsification results and any changed counts.

- [ ] **Step 1: Write the #236 compatibility entry.** Copy the shape of the #231 entry: an opening line, What changes, What a deployment sees, What a host meets, Mixed builds, and Not covered. It states:
  - every claim in design §4.3;
  - the uncounted metric;
  - that a host's cancel before a terminate is no longer needed for any continuous goal;
  - a mixed build: an older replica's settle reads nothing for an idle root, and a newer replica's next settle ends it;
  - that no durable shape changes.
- [ ] **Step 2: Amend the #231 text this makes false.** Remove or redirect each sentence with a pointer to the #236 entry:
  - compat :1332, :1346, :1370, :1382, :1394;
  - rakka-agents.md :739-750 and :885;
  - CHANGELOG :39 and :67;
  - the spec §6.2 sentence.

  Released history is not rewritten. Both entries are still unreleased, so correct them in place.
- [ ] **Step 3: Write design §7 "As built".** It records:
  - every ruling in the ledger;
  - the proof rows, each with its test;
  - Task 1's falsification results;
  - any pre-existing test whose count changed, and why.
- [ ] **Step 4: Run the doc-parsing checks**
  - Run:
    - `cargo test -p rakka-agent --all-features --test compatibility_currency --test product_doc_currency --test recovery_scenario_roster`
    - `cargo test -p rakka-agent-knowledge-graph --all-features --test compatibility_currency`
    - `cargo test -p rakka-testkit --all-features --test repository_hygiene`
    - `cargo doc -p rakka-agent --no-deps --all-features`
    - `cargo fmt --all -- --check`
  - Expected: every result ok, and no doc warnings.
- [ ] **Step 5: Commit**

```bash
git add CHANGELOG.md docs/
git commit -m "Document that an idle continuous root of a terminated agent ends (issue #236)" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```
