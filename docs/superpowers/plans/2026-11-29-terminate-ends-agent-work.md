# Issue #231: Terminating an Agent Ends Its Work — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every open task of a terminated agent ends `Cancelled` with reason `agent-terminated`. Its run winds down as a cancel. The wind-down still sends its workflow cancels and, for a terminated agent, its compensations. `Create` refuses a terminated agent.

**Architecture:**
- **The task notices.** A task's settle pass reads its agent's lifecycle and cancels itself, as `observe_unclaimed_expiry` does. The existing `RunCancel` winds the run down.
- **The run's own dispatch refusal winds the run down as well.** The refusal carries a marker that only the run's own lifecycle refusal sets.
- **One exemption** in the authority's lifecycle preamble lets the wind-down's two sends through.
- No durable shape changes.

**Tech Stack:** Rust 1.88 workspace; crate `rakka-agent`, with no changes to `rakka-a2a`.

**Spec:** `docs/superpowers/specs/2026-11-29-terminate-ends-agent-work-design.md`

## Global Constraints

- **Reason:** `"agent-terminated"`. A task ends `AgentTaskTerminalReason::CancellationRequested { reason: "agent-terminated" }`, and a run ends `AgentRunTerminalReason::CancellationRequested { reason: "agent-terminated" }`.
- **Settle-step operation id:** derived from `[tenant, task, "agent-terminated"]` with `AgentOperationKind::Command`, as `observe_unclaimed_expiry` derives its own (`src/task.rs:13278`).
- **Public constants and constructor:**
  - `pub const AGENT_TERMINATED_CODE: &str = "agent-terminated";`
  - `pub const AGENT_LIFECYCLE_REFUSAL_REASON: &str = "agent-lifecycle";`
  - `AgentAuthorityRefusal::agent_terminated(message: impl Into<String>) -> Self`, which is definitive, has code `AGENT_TERMINATED_CODE`, and has reason `Some(AgentFailureReason::definitive(AGENT_LIFECYCLE_REFUSAL_REASON))`.

  All of these are exported from `rakka_agent`.
- **The predicate is `AgentLifecycleStatus::Terminated` only.** A suspended agent's tasks and runs behave exactly as today, except that its workflow cancel now passes.
- **No durable shape change:** no new field, schema version, or variant of a durable enum. A new `AgentTaskError` variant is allowed, because it is a reply, not a record.
- **Wakes read no agent** (the owner's option B). `AdmitWake`'s readiness exemption stays (`src/task.rs:12768-12785`), and a control root's settle reads no agent. A root reads its epoch agent only on accepting a cancelled epoch's result (Task 5).
- **Lints:** `missing_docs` is warned, and validation runs clippy with `-D warnings`. Never add `-D warnings` to the doc build.
- **Validation:** run `scripts/validate.sh > <file> 2>&1; echo "exit=$?"`, and never pipe it. Run `cargo clean` between tasks.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Nothing is pushed without the owner's word.

## Review Focus

1. **An agent read that fails** (the agents store errors) on an in-progress task's settle must not fail the settle pass that today never read the agent. The step skips for that pass, and every later step still runs. Owned by Task 1, Step 1.
2. **A task already cancelled for another reason** (a user's `Cancel`, then the agent terminated) keeps its first reason. Owned by Task 1, Step 1.
3. **A second settle after the cancellation** (another sweep, another writer) adds nothing: no second history entry and no second `RunCancel`. Owned by Task 1, Step 1.
4. **A task whose run already failed** before the terminate (`effect-failed`) still ends `Cancelled` once its escrow closes. Owned by Task 1, Step 1.
5. **An agent that was never instantiated** is not terminated, so nothing ends. Owned by Task 2, Step 1.

---

### Task 1: A task of a terminated agent cancels itself on its settle pass

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (a settle step beside `observe_unclaimed_expiry`, `:13267`; its call in `settle_side_effects`, `:13479`; a pure predicate for which agent to read)
- Modify: `crates/rakka-agent/tests/common/mod.rs` (a terminate helper on `Fixture`, modelled on `AuthorityFixture::set_suspended`, `:3504`)
- Create: `crates/rakka-agent/tests/agent_terminate.rs`

**Interfaces:**
- Produces:
  - `fn task_lifecycle_agent(task: &AgentTask) -> Option<AgentId>`, a private pure function. It returns:
    - `None` for a terminal task, one with `task.cancellation` set, one that is not agent-owned, or one with `task_handoff_pending` or `task_team_claim_pending`;
    - `assignment.agent` when there is an assignment;
    - otherwise `assignee`.
  - `async fn observe_agent_termination(&mut self, now) -> AgentTaskResult<()>` on `AgentTaskEntityStore`. It runs after `observe_unclaimed_expiry` and before `settle_requested_cancellation`.
  - `Fixture::terminate_agent_at(&self, scope: AgentScope)` and `Fixture::terminate_agent(&self)`.

- [ ] **Step 1: Write the failing tests** in `agent_terminate.rs` (`mod common;`). Each terminates the agent, then settles the task (`settle_task_at` or the task facade's `settle_side_effects`).
  - `an_in_progress_tasks_run_winds_down_and_the_task_ends_cancelled`. The run is left waiting on an effect that has not dispatched.
    - The task ends `Cancelled` / `CancellationRequested { reason == "agent-terminated" }`.
    - The run ends `Cancelled` / `CancellationRequested { reason == "agent-terminated" }`.
  - `a_run_parked_on_an_approval_is_closed_and_the_task_ends`: the approval checkpoint is `Cancelled`, and the run and the task end `Cancelled`.
  - `a_run_parked_on_a_reconciliation_keeps_it_for_a_person`: the reconciliation checkpoint stays open and the task stays non-terminal. After the person's decision, the task ends `Cancelled`.
  - `a_delegated_child_of_a_terminated_agents_run_is_cancelled_and_reports_upward`: the child task ends `Cancelled`, and the parent's delegation cell records `Cancelled`.
  - `a_handoff_from_a_terminated_source_to_a_live_target_goes_on`: the task stays open, and its assignment becomes the target's.
  - `a_suspended_agents_in_progress_task_stays_open`.
  - `a_failed_agent_read_skips_the_step_and_the_pass_completes` (Review Focus 1). It uses an agents store that errors on read after setup; the test kit's failing-store wrapper is used if one exists, otherwise a small wrapper is added in `tests/common`. The settle returns `Ok`, the task is not cancelled, and the pass's later steps still ran (for example a history flush).
  - `a_task_cancelled_first_keeps_its_reason` (Review Focus 2): a user `Cancel { reason: "user" }`, then terminate. The reason stays `"user"`.
  - `a_second_settle_adds_nothing` (Review Focus 3): one `CancellationRequested` history entry and one `RunCancel` exchange.
  - `a_task_whose_run_already_failed_ends_cancelled` (Review Focus 4).

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate`
  Expected: FAIL. The task stays `InProgress`. `a_suspended_…`, `a_task_cancelled_first_…` and `a_handoff_…` may already pass; note which ones.

- [ ] **Step 3: Implement.**
  - The agent read happens outside the commit. It goes through `load_agent_entity_state` with a scope of `(tenant, agent)`. A read error is logged with `tracing::warn!` and the step returns `Ok(())`.
  - The commit runs `initiate` with the pure re-check `task_lifecycle_agent(task) == Some(agent)`, then `request_task_cancellation(.., CancellationRequested { reason: AGENT_TERMINATED_CODE.to_string() }, now)`.
  - An agent that is not instantiated counts as not terminated.

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate --test task_unclaimed_expiry --test task_entity --test agent_entity`
  Expected: PASS.

- [ ] **Step 5: Falsify.** Break each guard in turn, run Step 4's command, and restore it:
  - drop the step's call;
  - read `assignee` instead of `assignment.agent`;
  - read an agent while a handoff is unsettled;
  - propagate the read error.

- [ ] **Step 6: Lint and commit.** Run `cargo fmt --all && cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`, then commit `Let a task of a terminated agent cancel itself on its settle pass (issue #231)`. Then `cargo clean`.

### Task 2: An unassigned task cancels, and `Create` refuses

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - pure `decide_assignment` (`:9544`);
  - `pending_assignment_refusal` (`:9463`);
  - the `Create` arm of the transition, with `resolve_readiness` (`:12743`);
  - `AgentTaskError` (`:14850`, with its `code()` and `Display`).
- Test: `crates/rakka-agent/tests/agent_terminate.rs`

**Interfaces:**
- Consumes: Task 1's `Fixture::terminate_agent`.
- Produces: `AgentTaskError::AgentTerminated { agent: AgentId }`, with code `"agent-terminated"`.

- [ ] **Step 1: Write the failing tests.**
  - `an_unassigned_task_of_a_terminated_agent_ends_cancelled`: a task is created while the agent is suspended, so it is refused and stays `Created`. After a terminate and a settle, it ends `Cancelled` / `agent-terminated`.
  - `a_task_refused_before_the_terminate_is_not_skipped`: the refusal `agent-not-active … is terminated` is on record from before. It ends `Cancelled` on the next settle, so the async skip does not hold it.
  - `a_blocked_task_of_a_terminated_agent_ends_cancelled`.
  - `a_handoff_to_a_terminated_target_is_refused_and_the_task_goes_on_with_its_source`.
  - `a_team_claim_by_a_terminated_claimant_is_refused_and_the_entry_reopens`, using the team fixtures in `tests/team_claim_assignment.rs`.
  - `create_refuses_a_terminated_assignee`: `AgentTaskError::AgentTerminated`, code `agent-terminated`, and nothing committed.
  - `a_create_replayed_after_the_terminate_answers_duplicate`.
  - `an_agent_never_instantiated_ends_nothing` (Review Focus 5): the task stays assignable, refused `agent-not-active`.
  - `a_suspended_agents_unassigned_task_stays_assignable`.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate`
  Expected: the new tests FAIL. The task stays `Created`, and `Create` commits.

- [ ] **Step 3: Implement.**
  - **`decide_assignment`:** when `readiness.status == Some(Terminated)` and neither a handoff nor a claim is pending, call `request_task_cancellation` (reason `agent-terminated`) instead of `refuse_assignment`.
  - **`pending_assignment_refusal`:** return `None` for a terminated agent, beside the `AssignmentsExhausted` precedent.
  - **`Create`:** refuse a terminated assignee after the replay probe and after `create_task`'s `AlreadyCreated` check.

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate --test task_entity --test team_claim_assignment --test handoff_transfer`
  Expected: PASS. Find the handoff suite's real name with `ls crates/rakka-agent/tests | grep handoff`.

- [ ] **Step 5: Falsify.** Break each guard in turn, run Step 4's command, and restore it:
  - refuse instead of cancel in `decide_assignment`;
  - keep the async skip;
  - drop `Create`'s refusal.

- [ ] **Step 6: Lint and commit** `End an unassigned task of a terminated agent, and refuse its creation (issue #231)`. Then `cargo clean`.

### Task 3: The run's own lifecycle refusal winds it down

**Files:**
- Modify: `crates/rakka-agent/src/tools.rs` (the constants, `AgentAuthorityRefusal::agent_terminated`, and the preamble's use of it, `:1881-1887`)
- Modify: `crates/rakka-agent/src/run.rs` (`apply_effect_outcome`'s `Failed | Exhausted` arm, `:5537`)
- Modify: `crates/rakka-agent/src/lib.rs` (exports)
- Test: `crates/rakka-agent/tests/agent_terminate.rs`, plus `tools.rs`'s unit test at `:4765-4781`

**Interfaces:**
- Produces: the constants and constructor in Global Constraints.
- `fn is_own_lifecycle_refusal(outcome: &AgentRunEffectOutcome) -> bool`, private in `run.rs`: the code is `AGENT_TERMINATED_CODE` **and** the reason's code is `AGENT_LIFECYCLE_REFUSAL_REASON`.

- [ ] **Step 1: Write the failing tests.**
  - `a_run_whose_dispatch_is_refused_first_winds_down_as_a_cancel`. Terminate, then pump the dispatcher before the task settles.
    - The run ends `Cancelled` / `agent-terminated`, not `effect-failed`.
    - An open approval is `Cancelled`.
    - The effect's record says `failed` / `agent-terminated`.
    - A later task settle leaves the run's reason as it is, and the task ends `Cancelled`.
  - `a_possibly_started_generation_still_parks_for_reconciliation`.
  - `a_delegation_to_a_terminated_agent_stays_a_failed_delegation`. The delegating agent is active, and the child's `Create` is refused `agent-terminated`.
    - A single send fails the run `effect-failed`.
    - A fan-in member's send becomes a failed tool result, and the run goes on.
  - In tools.rs, `the_lifecycle_refusal_carries_its_marker`.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate`
  Expected: the first test FAILS, because the run reads `effect-failed`. The delegation test passes; it is the guard.

- [ ] **Step 3: Implement.**
  - The preamble refuses through `AgentAuthorityRefusal::agent_terminated`.
  - In the arm, when `is_own_lifecycle_refusal(outcome)`, record the effect's status as today. Skip the per-kind failure handling and `fence_unsent`. Then, after the effect borrow ends, call `cancel(state, AGENT_TERMINATED_CODE.to_string(), now)`.

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate --test agent_dispatch --test fan_in --test a2a_delegation`
  Expected: PASS. Find the real suite names with `ls crates/rakka-agent/tests`, and include every suite that asserts `agent-terminated` (`grep -rln agent-terminated crates/rakka-agent/tests crates/rakka-a2a/tests`).

- [ ] **Step 5: Falsify.** Break each guard in turn, run Step 4's command, and restore it:
  - fail instead of wind down;
  - key on the code alone, which must fail the delegation test.

- [ ] **Step 6: Lint and commit** `Wind a run down as a cancel when its own agent is terminated (issue #231)`. Then `cargo clean`.

### Task 4: The wind-down's workflow cancels and compensations pass the lifecycle check

**Files:**
- Modify: `crates/rakka-agent/src/tools.rs` (the lifecycle preamble, `:1878-1893`, and `authorize_workflow_cancel`'s doc at `:2867-2877`)
- Test: `crates/rakka-agent/tests/agent_terminate.rs`, using `AuthorityFixture` and `RecordingCompensations` in `tests/common/mod.rs`

**Interfaces:**
- Consumes: Task 3's constructor.

- [ ] **Step 1: Write the failing tests.**
  - `a_terminated_agents_workflow_cancel_dispatches`.
  - `a_suspended_agents_workflow_cancel_dispatches`.
  - `a_terminated_agents_compensation_dispatches`.
  - `a_suspended_agents_compensation_waits_and_a_terminate_releases_it`:
    - deferred while suspended, so no executor call is recorded;
    - after `terminate`, the next pass calls the executor.
  - `a_failed_compensation_still_ends_the_task_cancelled`.
  - `a_terminated_agents_model_and_tool_calls_are_still_refused`.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate`
  Expected: FAIL. Each send is refused `agent-terminated` or deferred `agent-dispatch-suspended`.

- [ ] **Step 3: Implement.** In the preamble, keyed on `intent.request`:
  - a `WorkflowCancel` skips both lifecycle refusals;
  - a `Compensation` skips the terminated refusal only;
  - the guardrail, credential and execution-policy checks after the preamble are unchanged.

  Update `authorize_workflow_cancel`'s and `authorize_compensation`'s docs to say so.

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate --test workflow_tool --test compensation`
  Expected: PASS. Find the real suite names with `ls crates/rakka-agent/tests`.

- [ ] **Step 5: Falsify.** Break each guard in turn, run Step 4's command, and restore it:
  - drop each exemption;
  - let a compensation pass while the agent is suspended.

- [ ] **Step 6: Lint and commit** `Let a stopped agent's wind-down send its workflow cancels, and a terminated one its compensations (issue #231)`. Then `cargo clean`.

### Task 5: A continuous goal of a terminated agent ends through its cancelled epoch

The owner chose option B: wakes stay truly read-free. A control root never reads its epoch agent on a wake or on its settle. It reads that agent only when it accepts an epoch's result reporting `Cancelled`. See design 5.1 and 5.2.

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`. After the accepted exchange commits on `AgentTaskEntityStore`'s accept path, a step that runs only when the exchange was an epoch result with status `Cancelled`. It reads `goal_mode.continuous().epoch.assignee` and, when that agent is terminated, requests the root's cancellation. It uses the settle step's operation id, `[tenant, task, "agent-terminated"]`.
- Modify: the wake-transition exemption comment (`task.rs:12798-12801`), so it says what holds now. A control root's wake reads no agent. An agent-owned root's settle reads its own agent, as any agent-owned task's does.
- Test: `crates/rakka-agent/tests/agent_terminate.rs`, using `create_continuous_task` / `create_continuous_control_task`, `continuous_goal_mode_with_epoch` and `pump_epoch` from `tests/common/mod.rs`, plus a counting agents store. Reuse Task 1's `FailingLoadStore` pattern if one does not already exist.

**Interfaces:**
- Consumes:
  - Task 1's step and `task_lifecycle_agent`, unchanged. An agent-owned root's own agent is already covered.
  - Task 2's `decide_assignment` cancellation, through which the epoch cancels itself.
- Produces:
  - `async fn observe_cancelled_epoch(&mut self, accepted: &AgentExchangeEnvelope, now) -> AgentTaskResult<()>`, private on `AgentTaskEntityStore`.
  - A read error is logged and skipped, as in Task 1.

- [ ] **Step 1: Write the failing tests.**
  - `the_first_wake_after_a_terminate_admits_one_epoch_and_both_end`:
    - a control root, epoch assignee terminated, then `AdmitWake`;
    - one epoch is created and ends `Cancelled`;
    - its result reaches the root, which ends `Cancelled` / `agent-terminated`, with its wake gate retired;
    - nothing dispatched;
    - the next `AdmitWake` admits no epoch.
  - `an_ordinary_wake_reads_no_agent`: a control root with an active epoch agent, then `AdmitWake` and its settle. The counting agents store records no load for the root. The epoch's own assignment read does not count.
  - `a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on`.
  - `an_agent_owned_root_ends_when_its_own_agent_is_terminated`: a different epoch assignee stays active, and the settle step ends the root.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate`
  Expected: the first test FAILS, because the root stays open. The read-count test and the agent-owned test may pass already; they are guards.

- [ ] **Step 3: Implement.**

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent --all-features --test agent_terminate --test epoch_lifecycle --test epoch_admission --test wake_scanner --test cancel_closes_the_wake_gate`
  Expected: PASS.

- [ ] **Step 5: Falsify.** Break each guard in turn, run Step 4's command, and restore it:
  - drop the step, which must fail the first test;
  - read the epoch agent on every settle, which must fail the read-count test.

- [ ] **Step 6: Lint and commit** `End a terminated agent's continuous goals through their cancelled epochs (issue #231)`. Then `cargo clean`.

### Task 6: Docs and validation

**Files:**
- Modify: `CHANGELOG.md` (`## Unreleased`: `### Changed`, `### Added` for the constants and constructor, `### Validation`)
- Modify: `docs/rakka-compatibility.md` (a new entry after the issue #71 item 2 entry)
- Modify: `docs/rakka-agents.md` (the lifecycle section `:66-67`; the assignment-refusal paragraph `:122-125`; the wind-down paragraph `:803-814`)
- Modify: `docs/plans/rakka-agent/spec.md` (one statement under §6.2 of what terminate does)
- Modify: `docs/superpowers/specs/2026-11-29-terminate-ends-agent-work-design.md` (section 9, "As built")

- [ ] **Step 1: CHANGELOG.** List what terminate now does to tasks, runs, wind-down sends, `Create` and continuous goals, as a behaviour change. Add the public names. Add `agent_terminate.rs` under Validation.

- [ ] **Step 2: Compatibility entry.**
  - What changes, with the codes.
  - The reason travels on the task only. History and delegation reports say `cancellation-requested`.
  - Delegated children inherit the reason.
  - The first wake after a terminate may admit one epoch.
  - What a host meets: Studio's cancel-then-terminate workaround can go once the host pins this build. A custom `AgentDispatchAuthority` uses `AgentAuthorityRefusal::agent_terminated` to opt into the wind-down.
  - Mixed builds, and no durable shape change.

- [ ] **Step 3: The agent doc, the spec sentence, and "As built"** (rulings, proof rows with their tests, falsification results).

- [ ] **Step 4: Validate.**
  Run: `scripts/validate.sh > <scratchpad>/validate.txt 2>&1; echo "exit=$?"`
  Expected: `exit=0`, with no warnings beyond the existing cargo manifest notes.

- [ ] **Step 5: Commit** `Document what terminating an agent does (issue #231)`. Then `cargo clean`.
