# Terminating an agent ends its work (issue #231)

## 1. Why

Studio's **Remove** (S2.3) sends `terminate` to a stopped agent. Its confirmation promises the person that the agent's unfinished work is cleared. Today terminate moves the agent's status and lifecycle revision, and nothing else (`crates/rakka-agent/src/agent.rs:854-866`). Nothing afterwards reads the new status, except a dispatch's authority (`tools.rs:1881-1893`), a task's assignment readiness (`task.rs:4008-4062`), and two read checks (`conversation.rs:2258`, `communal.rs:612`). So:

- **A run that dispatches fails, and its task stays open.**
  - The next dispatch is refused `agent-terminated`, and for most kinds the run ends `Failed` with `effect-failed` (`run.rs:5537-5830`).
  - A run owes its task only the ledger pair (`owed_ledger_exchange`, `run.rs:2994`).
  - A task ends only when its escrow closes *and* it carries a cancellation marker (`finalize_task_cancellation`, `task.rs:5986`). So the task stays `InProgress` for good.
- **A run that dispatches nothing waits forever.** That covers a run on an approval, an authorization, a reconciliation, a top-up, a child or a timer.
- **An unassigned task stays assignable.** Its assignment is refused `agent-not-active` again on every settle (`refuse_assignment`, `task.rs:9497-9534`). That refusal assumes the condition can clear, and for a terminated agent it never does.
- **The wind-down can't send what it owes.**
  - A workflow cancel or a compensation is refused by the same lifecycle check, which sits before every per-kind arm.
  - A refused compensation leaves the run reading `effect-compensated`, though nothing was compensated.
- **Studio's workaround leaves gaps.** It cancels each open task, then terminates. That misses tasks delegated to the agent from another agent's run, which no index names. It also stalls on a suspended agent, whose workflow cancel is refused as transient and holds the run `Cancelling` (#231's addendum).

Nothing in the specification says what terminate does to runs, tasks, goals or wakes. §6.2 only gives the agent entity "administrative commands over its runs (suspend, resume, terminate)". The agent entity holds no list of its runs or tasks. So every rule here is **pulled**, by a task or a run that reads its agent's record.

## 2. Decisions

**From the owner (2026-11-29):**
- **Wakes stay truly read-free** (option B, asked twice). The first question misstated the cost. Every task command ends with the task's settle pass, wakes included (`apply_once`, `task.rs:12658`). So a root's settle step that read its epoch agent would have cost one read per wake anyway, just after admission rather than before.
  - **Chosen:** a control root reads its epoch agent only when it accepts an epoch's result reporting `Cancelled` (5.2). That is one read per cancelled epoch and none on ordinary wakes. The first wake after a terminate still admits one epoch, which cancels itself before it dispatches anything.
  - **Rejected:** a read at admission, which would admit nothing after a terminate but cost one read per wake.
  - **Accepted cost:** a root that is agent-owned, which is rare, still reads its own agent on every settle, as any agent-owned task does (5.1).
- **Approach A: the task notices.** A task reads its agent's status on its settle pass and cancels itself, as an unclaimed task already does on expiry. The run is wound down by the existing `RunCancel`. Approach B, where each run reads its agent, was rejected: it needs an agents store wired through the run entity, the actor, the sharding setup and the host's run facades, and it still leaves the task open.

**From Studio and the host, on #231 (comments of 2026-11-28 and 2026-11-29):**
- **A terminated agent's compensations run,** and terminating a suspended agent releases the compensations its suspend was holding. Studio sends terminate only to a suspended agent, so this release is the path Remove depends on.
- **A suspended agent's compensations keep waiting** for a resume. That is the host's lean, and Studio accepts it.
- **A stopped agent's workflow cancel is let through** (the host's addendum). That covers suspended and terminated alike: a cancel asks work the agent was earlier authorized to start to stop, and exercises no new capability.
- **Every task ends,** `Cancelled` with reason `agent-terminated`, whatever its compensation does. A compensation that needs a person (an approval, an authorization, an unknown outcome) may still wait for one. The task then ends when the person acts.
- **A terminated agent's continuous goals end,** and no new wake is admitted for it.
- **Ask 4, `Create` refusing a terminated agent,** is a nicety the host already applies on its side.

## 3. Goals, non-goals, anti-goals

- **Goals:**
  - every open task of a terminated agent ends `Cancelled` with reason `agent-terminated`, whether it is assigned, in progress, unassigned, blocked, or a continuous goal's root;
  - its run winds down as a cancel does. Approvals and authorizations close, a reconciliation stays for a person, and the run ends `Cancelled` with reason `agent-terminated`, whichever reaches it first, the task's cancel or a refused dispatch;
  - the wind-down still sends its workflow cancels and, for a terminated agent, its compensations;
  - `Create` refuses a task for a terminated agent;
  - a terminated agent's continuous goals end, and a wake after the one that ends them admits nothing.
- **Non-goals:**
  - any change for a suspended agent beyond its workflow cancel. A suspended agent's tasks stay assignable, and its runs and compensations wait, as today;
  - an index of an agent's tasks or runs;
  - releasing a terminated agent's memory or resources (specification open decision 20 keeps terminate a lifecycle control);
  - the terminate command itself, which stays a status change on the agent entity;
  - a new run status `Terminated`.
- **Anti-goals:**
  - a terminated agent starting any new work, including a model call, a tool call, a delegation or a workflow start. Only the workflow cancel and the compensation pass;
  - a task of a terminated agent left open with nothing that will end it;
  - a suspended agent's work ended, because only terminate is final;
  - a durable-shape change (no new field, schema version or terminal-reason variant), so mixed builds read and write the same records.

## 4. Approaches considered

| Approach | Trade-off | |
| --- | --- | --- |
| **A. The task notices.** Its settle pass reads its agent; a terminated agent cancels the task, and `RunCancel` winds the run down | one place reaches every task and its run, including runs that dispatch nothing; no new wiring. Costs one agent read per settle pass of each open agent-owned task | **chosen** |
| B. The run notices. Its settle pass reads its agent and cancels itself | needs an agents store on the run entity, actor, sharding setup and host facades; a run that cancels itself still leaves its task open, so A is needed anyway | rejected |
| C. Terminate reaches out | nothing indexes an agent's tasks or runs, so nothing can be reached | not workable |

## 5. The design

### 5.1 One predicate: the task's agent is terminated

- **Which agent.** A task's agent is its current assignment's agent when it has an assignment (`assignment.agent`). Otherwise it is its assignee. A human-owned task, or a board task with no assignment, has none.
- **Not while a handoff or a team claim is unsettled** (my call, from the builder check). `record_handoff` clears the assignment and makes the target the assignee (`task.rs:6287-6288`), and `record_team_claim` makes the claimant the assignee (`task.rs:6746`). While either is unsettled, the step reads no agent and leaves the assignment decision to settle it, as today:
  - a terminated target or claimant is refused, so the handoff goes back to its source and the claim's board entry reopens;
  - an accepted one makes the target the task's agent.

  The next settle then reads whichever agent resulted. So a task handed off from a terminated source to a live target goes on with the target, and one handed to a terminated target goes on with its source. It ends only if that source is terminated too.
- **A continuous goal's root task has two agents** (my call, from the builder check):
  - its own, when it is agent-owned (a continuous root can have its own assignee and coordinator run, `task.rs:5308-5326`), which the settle step reads as for any task;
  - its epoch spec's assignee (`AgentEpochSpec::assignee`, `goal.rs:183`), which the settle step never reads. It is read only when the root accepts a cancelled epoch's result (5.2, the owner's option B).

  Either being terminated ends the goal. If the root's own agent is terminated, the root would otherwise stay open after its run ends. If the epoch assignee is terminated, every epoch would be cancelled at once, and the goal could make no progress.
- **How it is read.** `load_agent_entity_state`, as `read_readiness` reads it (`task.rs:12814`), before the transition. The result is passed to a pure step, as the assignment readiness is. An agent that is not instantiated is not terminated.
- **When.** On the task's settle pass (`AgentTaskEntityStore::settle_side_effects`, `task.rs:13456`), for a non-terminal task with no cancellation marker and an agent. The host's sweep settles every active task, a run's task included (rakka.host `sweeps/mod.rs:995-1031`), so every open task is reached without a new host loop.

### 5.2 A task of a terminated agent cancels itself

- **A new settle step,** beside `observe_unclaimed_expiry` (`task.rs:13267`) and in its shape. It uses an operation id derived from `[tenant, task, "agent-terminated"]`, and a pure predicate re-checked inside the commit. It calls `request_task_cancellation(.., AgentTaskTerminalReason::CancellationRequested { reason: "agent-terminated" }, now)`.
- **That request rides the cancellation machinery whole.** It sets the marker, retires the wake gate (`close_admission_on_cancellation`, #198) and owes `RunCancel` to an accepted run. It resolves an unminted handoff or claim as refused, and finalizes `Cancelled` once the escrow closes. A delegated child then reports upward as any cancelled child does.
- **An unassigned task.** The pure `decide_assignment` (`task.rs:9544`) requests the same cancellation instead of `refuse_assignment`, when the readiness says the agent is terminated and no handoff or claim is pending. A pending handoff or claim to a terminated target is still refused as today. The task's own agent is not that target.
- **The async skip.** `pending_assignment_refusal` (`task.rs:9463`) reports nothing for a terminated agent, as it already does for a decision that would end the task (`AssignmentsExhausted`). So a task refused `agent-not-active … is terminated` before this change reaches the cancellation.
- **A continuous goal ends through its cancelled epoch** (the owner's option B). Wakes stay truly read-free: `AdmitWake` reads no agent (`task.rs:12768-12771`), and a control root's settle step reads none either, because a control root is not agent-owned. So the first wake after a terminate admits one epoch:
  - the epoch task is created for the terminated assignee and holds escrow;
  - the epoch's assignment decision reads its agent, as every assignment decision does, and cancels the epoch (5.2, the unassigned case);
  - the epoch's `Cancelled` result reaches the root;
  - on accepting a result that reports `Cancelled`, the root reads its epoch spec's assignee once. If that agent is terminated, the root requests its own cancellation, with reason `agent-terminated`, under the settle step's derived operation id;
  - the root's cancellation retires its wake gate, so no later wake admits an epoch.

  Nothing dispatches.
  - **Studio's rule.** "No new wake is admitted" holds from the next wake on, not at the first. The compatibility doc states this.
  - **No new field.** The read is triggered by the accepted exchange itself.
  - **A crash between the result's commit and the read** costs one more epoch at the next wake, which ends the same way.
  - **An agent-owned root** whose own agent is terminated is cancelled by the settle step, as any task is.
- **A suspended agent changes nothing.** The predicate is `Terminated`, not `!permits_dispatch()`.

### 5.3 The run winds down as a cancel, whichever path reaches it first

- **Through the task.** `RunCancel` with reason `agent-terminated` reaches the run through `accept_run_cancel` → `cancel` (`run.rs:2318`, `:6511`). That fences unsent effects, closes approvals and authorizations (`cancel_open_checkpoints`), keeps a reconciliation checkpoint, chases children and workflow children, and ends `Cancelled` / `CancellationRequested { reason: "agent-terminated" }` once settled. Nothing new is needed here.
- **Through a refused dispatch.** In the `Failed | Exhausted` arm of `apply_effect_outcome` (`run.rs:5537`), a refusal by the run's **own** dispatch authority because its **own** agent is terminated, of any kind, takes `cancel`'s path with reason `agent-terminated` instead of the per-kind failure handling. The effect's own record still says `failed` / `agent-terminated`. So a run that dispatches before its task's settle ends the same way as one the task reaches first. The later `RunCancel` answers idempotently and keeps that reason (`run.rs:2383-2393`).
  - **One exception: possibly executed.** A refusal of a generation that may already have started (`possibly_executed`) still parks `Indeterminate` behind a reconciliation checkpoint, which a cancel keeps for a person.
  - **The code alone does not say whose agent** (my call, from the builder check). The same code `agent-terminated` reaches a run in two other ways:
    - a delegation whose child `Create` is refused, which the A2A send executor passes through as a definitive refusal (`rakka-a2a/src/agents/delegation.rs:268-280`, then `dispatch.rs:6223-6227`), including 5.5's new refusal;
    - a remote host that rejects a submit under that code.

    Those must stay what they are today: a failed delegation. That fails a single send's run with `effect-failed`, and becomes a fan-in member's failed tool result that the coordinator survives (`run.rs:5686-5750`).

    So the lifecycle refusal is marked as the dispatch authority's own decision, and the run keys on the marker, not the code. The obvious carrier is the refusal's `reason` (`AgentFailureReason`, `tools.rs:1136-1140`, carried to the outcome by `refuse_dispatch`, `dispatch.rs:6490-6518`). The marker is set by a public constructor that a custom `AgentDispatchAuthority` can use too. The carrier is left to the builder, provided an older build decodes it (no new enum variant in a durable record).
- **Delegated children** are chased with the parent's reason, as any cancel chases them (`chase_reason`, `run.rs:2744`). So a child task ends `CancellationRequested { reason: "agent-terminated" }` even when its own agent is active. The reason says why the work was given up (my call). This matches a user's cancel, whose reason children inherit today.

### 5.4 The wind-down's sends pass the lifecycle check

- **Where.** The lifecycle preamble of `AgentToolAuthority::authorize` (`tools.rs:1881-1893`), keyed on the intent's request. It is the one place, because it runs before every per-kind arm.
- **A workflow cancel** (`AgentRunEffectRequest::WorkflowCancel`) passes for a terminated or a suspended agent.
- **A compensation** (`AgentRunEffectRequest::Compensation`) passes for a terminated agent. For a suspended agent it is still refused as transient (`agent-dispatch-suspended`), and the dispatcher defers it (`defer_dispatch`). Its next attempt after a terminate passes, which is how terminating a suspended agent releases it.
- **Everything else is unchanged.** Every other kind is refused as today. The guardrail policy, credential class and execution policy checks after the preamble still apply to the two that pass, so a compensation that needs a person still waits for one.
- **The #195 pre-reconciler path** (`defer_before_reconciling`, `dispatch.rs:4334`) asks the same authority, so it gets the same answer.

### 5.5 `Create` refuses a terminated agent

- **Where.** In the `Create` arm, when the readiness read before the transition (`resolve_readiness`, `task.rs:12743`) says the assignee is terminated. It comes after the replay probe, so a replayed `Create` committed before the terminate still answers `Duplicate`. It comes after `create_task`'s already-created check, so an existing task still answers `task-already-created`.
- **The code** is `agent-terminated`, the code the host already rejects under. The rejection is never committed.
- **Not covered.** A board `Create` with no assignee reads no agent. An epoch's `Creation` exchange reads none either, which is why the root task's cancellation (5.2) is what stops a continuous goal.

### 5.6 What a task's ending reads like

- **Status and reason.** The task ends `Cancelled`. Its `terminal_reason` and its snapshot say `CancellationRequested { reason: "agent-terminated" }`. That matches `unclaimed-expired`, and adds no durable shape (my call; the host said the codes are ours).
- **What carries only the code.** The history entries and a parent's delegation report carry the reason's code, `cancellation-requested`, as for every cancel. Studio decides a removal has finished by reading each task as ended, so it needs the status, not the code. The compatibility doc states this.

## 6. Proof

| Case | Asserted |
| --- | --- |
| **An in-progress task, its run waiting on an effect.** The agent is terminated, then the task settles | the task ends `Cancelled` / `agent-terminated`; the run ends `Cancelled` / `agent-terminated` |
| **A run parked on an approval** (dispatches nothing) | after the task's settle, the approval is closed, the run ends `Cancelled`, and the task ends |
| **A run parked on a reconciliation** | the checkpoint stays open; the task stays open until a person decides, then ends `Cancelled` |
| **A run whose next dispatch is refused `agent-terminated`** before its task settles | the run winds down as a cancel (`Cancelled` / `agent-terminated`), not `effect-failed`; approvals close; the task's later `RunCancel` keeps that reason; the task ends `Cancelled` |
| **A refusal of a possibly started generation** | still parks `Indeterminate` |
| **An active agent's run delegates to a terminated agent** (its child's `Create` refused `agent-terminated`) | the delegating run is not wound down: a single send fails it `effect-failed` as today, and a fan-in member's send becomes a failed tool result the coordinator survives |
| **A handoff to a terminated target** | refused as today; the task goes on with its source |
| **A handoff from a terminated source to a live target** | the task goes on with the target and stays open |
| **A team claim by a terminated claimant** | refused as today; the board entry reopens |
| **An agent-owned continuous root** whose own agent is terminated, its epoch assignee active | the root ends `Cancelled` |
| **An unassigned task** | ends `Cancelled` / `agent-terminated`, including one already refused before this change (the async skip) |
| **A blocked task** whose assignee is terminated | ends `Cancelled` |
| **A task handed off** from agent A to agent B; A is terminated | stays open |
| **A suspended agent** | nothing ends; an unassigned task stays assignable, as today |
| **A workflow cancel** on a terminated agent, and on a suspended agent | dispatches |
| **A compensation** on a terminated agent | dispatches |
| **A compensation** on a suspended agent | is deferred; after a terminate, it dispatches. That is Studio's Remove path |
| **A compensation that fails** after a terminate | the task still ends `Cancelled` / `agent-terminated` |
| **Any other kind** on a terminated agent, after the wind-down | refused as today |
| **A delegated child** of a terminated agent's run | is cancelled and reports upward `Cancelled` |
| **A continuous goal's root task** | ends `Cancelled`; its wake gate is retired; a later `AdmitWake` admits no epoch |
| **The first `AdmitWake` after a terminate**, on a parked control root | admits one epoch; the epoch ends `Cancelled`; its result reaches the root, which reads its epoch agent once and ends `Cancelled`; nothing dispatches; the next `AdmitWake` admits none |
| **Ordinary wakes of a control root with an active epoch agent** | read no agent (the agents store records no read across `AdmitWake` and its settle) |
| **A user-cancelled epoch** while the epoch agent is active | the root reads its agent once and goes on |
| **`Create`** for a terminated assignee | refused `agent-terminated`, nothing committed; a replay of a `Create` committed before the terminate answers `Duplicate` |

**Falsification.** Each guard is broken in turn, and its own test must fail:
- drop the settle step;
- refuse instead of cancel in `decide_assignment`;
- keep the async skip;
- read `assignee` instead of `assignment.agent`;
- read an agent while a handoff is unsettled;
- fail instead of wind down on the run's own lifecycle refusal;
- wind down on the code alone (the delegation case);
- drop each of the two exemptions;
- let a compensation pass on a suspended agent;
- drop `Create`'s refusal.

## 7. Docs

- **`CHANGELOG.md`:** under Unreleased, what terminate now does, as a behaviour change.
- **`docs/rakka-compatibility.md`:** an entry with the following points.
  - **What changes:**
    - a task of a terminated agent cancels itself;
    - a run winds down instead of failing;
    - the two exemptions;
    - `Create`'s refusal.
  - **What a host meets:**
    - Studio's workaround can be dropped once the host pins this build;
    - the reason travels on the task only;
    - delegated children inherit it.
  - **Mixed builds:**
    - an older replica settling a task does not cancel it, but a newer one does on its next pass;
    - an older replica's dispatch refusal still fails the run, and the task still ends;
    - no durable shape changes.
- **`docs/rakka-agents.md`:** the lifecycle section (`:66-67`) and the assignment-refusal paragraph (`:122-125`) say what terminate does. The paragraph's "stays assignable" becomes true of a suspended agent only.
- **The specification:** a short statement under §6.2 or §7.2 of what terminate does to runs, tasks and wakes, so the next reader finds it in the spec.

## 8. Left to the builder

- The names of the settle step, the predicate and the public constant.
- Whether the settle step also runs in `make_local_progress`, or only on the settle pass.
- The task error variant for `Create`'s refusal. It answers code `agent-terminated`.
- How the agent read is shared with `read_readiness`, so a task that awaits assignment reads its agent once per pass.
- Where the tests live: a new `tests/agent_terminate.rs`, plus additions to the authority and dispatch suites.

## 9. As built

Built on branch `terminate-ends-agent-work`, off main `804b824e`, in commits `d394871d..305f1279`, with this documentation after them. The final review's fix wave then added two tests (9.4) and corrected docs, and recorded one gap the final review found (9.7). This section records where the build departs from the sections above, and why. Where the two disagree, this section is right.

### 9.1 The owner's decisions

1. **Approach A, the task notices** (§2, §4). Built as designed. The task's settle pass reads its agent, and the existing run-cancel winds the run down. No agents store was wired into the run entity.
2. **Option B: wakes truly read-free** (§2). The owner was asked twice.
   - **Why twice.** The first question's premise was wrong, and the review of Task 1 found it. Every task command that applies ends with its settle pass, `AdmitWake` included, so a root settle step that read the epoch agent would have read on every wake. The owner chose option B again on the corrected question.
   - **Built.** A control root reads its epoch agent only on accepting a `Cancelled` epoch result (`observe_cancelled_epoch`). `AdmitWake` and a control root's settle read none (`an_ordinary_wake_reads_no_agent`).

### 9.2 Corrections to the design

- **§5.3 and §6: "a single send fails the run `effect-failed`" is false.**
  - **Why.** Every committed delegation send joins the run's fan-in group: `join_fan_in` runs in the commit of every `A2aSend`, in `run.rs`. The `Failed` arm then treats a live run's send that belongs to a group as a member (`group_member_send`).
  - **So.** On a live run, a single send refused because its child's agent is terminated becomes the call's failed tool result, and the run goes on to its result. A send fails the run only outside any group. In practice that is a run already winding down, which already holds its reason.
  - **The test asserts what holds** (`a_delegation_to_a_terminated_agent_stays_a_failed_delegation`): the single send's run ends `Completed` / `ResultAccepted`, and the fan-out coordinator is `Running` at `AwaitingChildren`.
  - **§6's row should read:** a single send, and a fan-in member's send, each become a failed tool result the run survives.
- **§5.1 "When": the settle step does not read every task with an agent.**
  - **The partition.** It skips a task that awaits assignment (`!task.awaits_assignment()`). That task's assignment decision, later in the same pass, reads the same agent, its assignee, and requests the same cancellation under the same operation id. So a pass reads each agent once (`a_settle_pass_reads_an_unassigned_tasks_agent_once`). This is §8's read sharing, built as a partition rather than as one read passed between the steps.
  - **A failed read** for an awaiting task fails the pass, as the decision's read always has. The skip rule below covers every task that read no agent before #231.
- **§5.1: the step runs after `settle_requested_cancellation`, not before it.** A goal decision that is recorded but not yet marked gets its own marker first and keeps its reason: a passed deadline, a recorded evaluation, or a crash between the two (`a_goal_decision_recorded_first_keeps_its_reason`).
- **§5.1 and §5.2: one read and one commit serve both steps.** The read is the store's private method `AgentTaskEntityStore::agent_terminated` (not `AgentAssignmentReadiness::agent_terminated` or the constructor `AgentAuthorityRefusal::agent_terminated`), which answers `None` on a failed read. The commit is `request_agent_terminated_cancellation`, which asks again, inside the compare-and-set, the pure step that named the agent, so a task that no longer names it commits nothing.
- **§5.2: the option-B mechanism, as built.**
  - **Where it runs.** `observe_cancelled_epoch` runs in the delivery's local progress (`make_local_progress`), right after `settle_requested_cancellation`. It runs only for an exchange the delivery accepted (`reply.result().is_accepted()`).
    - So a goal that the cancelled result's own transition decided, such as a retirement after its last occurrence, is marked first and keeps its reason. The root then reads nothing (`a_goal_decided_by_the_cancelled_result_keeps_its_reason`).
    - A refused result, such as a forged one, reads nothing (`a_refused_cancelled_result_reads_no_agent`).
  - **What triggers it.** An `EpochResult` whose decoded `AgentEpochResult.status` is `Cancelled`. A completed or a failed result reads nothing. The epoch result carries a status only, not the epoch's reason, which is why the root reads the agent rather than the result.
  - **Replays read.** A replayed delivery reads too, unless the root is already marked. So the result's re-delivery covers a crash between its commit and the read. Until a delivery's read succeeds, wakes are admitted as the bound below describes; a failed read waits for the next cancelled result (`a_failed_epoch_agent_read_costs_one_more_epoch`).
  - **Counted.** The gate retirement this step makes counts one `retired` on `rakka.agent.goal.lifecycle`, as the compatibility doc promises for a request that arrives by an exchange (`the_cancelled_epoch_steps_retirement_is_counted`). §5.2 said nothing about metrics.
- **§2 and §5.2: "no new wake is admitted" holds from the root's cancellation on, not from the next wake.** §5.2 said the first wake after a terminate admits one epoch and the next admits none. That is false, and this correction was found by the review of this documentation.
  - **Why.** The cancelled epoch's result reaches the root later, through the epoch's courier. Any wake before the root accepts it is handled as usual.
  - **Under the default `ForbidAndCoalesce`** (`AgentWakeOverlapPolicy`, `wake.rs`), a wake that comes while the epoch is active coalesces into one pending occurrence. The cancelled result's own accept transition (`apply_epoch_result`) then releases the wake and promotes that occurrence, owing its creation, before `observe_cancelled_epoch` runs in the local progress after it. So that occurrence's epoch is created even though the root then cancels itself.
  - **Under `Parallel`,** wakes admit directly within the concurrency bound.
  - **Each such epoch** is created for the terminated agent and cancels itself, by its assignment decision, before it dispatches anything.
  - **The true bound.** Every wake before the root accepts the first cancelled result admits an epoch, including an occurrence coalesced behind it, which that result's release promotes. From the root's cancellation on, no wake admits. A crash before the read, or a failed read, moves the root's cancellation to a later delivery, and the bound moves with it.
  - **What the tests show.** `the_first_wake_after_a_terminate_admits_one_epoch_and_both_end` sends no wake inside that window, so its "the next `AdmitWake` admits none" is the case with nothing in between. `a_wake_before_the_cancelled_result_reaches_the_root_admits_one_more_epoch`, added by the final review's fix wave, drives a wake inside it under `ForbidAndCoalesce`. The second wake coalesces behind the first epoch, the first epoch's cancelled result promotes it, and the root ends with two epochs admitted and released, both `Cancelled` / `agent-terminated`, and nothing dispatched.
- **Review Focus 1: a failed agent read skips the step** (ruling R2). The design did not say what a failed read does.
  - **On the settle pass,** a failed read logs a warning and skips the step for that pass, and every later step runs (`a_failed_agent_read_skips_the_step_and_the_pass_completes`).
  - **The warning carries the error's code and no tenant, task or agent id.** The host's review of PR #235 asked for this: a host exports these logs and keeps application ids out of its observability, and the warning fires on every pass of every open task while the agents store fails. Both failed-read tests assert it (`assert_skip_warnings_carry_no_ids`).
  - **On the root's read of a cancelled epoch result,** the same holds, and the delivery is still answered.
- **§5.3: the run keys on the code and the marker together, on `Failed` only.** The design said the run keys "on the marker, not the code", in the `Failed | Exhausted` arm.
  - **As built,** `is_own_lifecycle_refusal` asks for a `Failed` outcome with the code `agent-terminated` and the reason `agent-lifecycle` (`AGENT_LIFECYCLE_REFUSAL_REASON`). `Failed` is the only outcome the dispatcher delivers for a refusal.
  - **The carrier** the design left to the builder is the refusal's `reason`, an `AgentFailureReason`, which older builds decode.
- **§5.3: the per-kind handling is skipped, but the cell bookkeeping is not.**
  - **Why.** Skipping the whole per-kind block, as the plan said, left a refused delegation, handoff or workflow-start cell `Pending`, and `awaits_children` held the cancelled run `Cancelling` for good.
  - **As built,** the own-lifecycle arm drops only the survival decisions: tool results, fan-in resolution, resting the turn, and the fence exemptions. It settles the cell failed through `AgentLoopState::settle_unsent_cell`, the walk the wind-down fence uses (Task 3 ruling).
- **§3's goal, "the run ends `Cancelled` / `agent-terminated`, whichever reaches it first": a run already winding down keeps its reason.**
  - **Studio's Remove path** is suspend, then terminate. One case on it keeps another reason: a run on which a person decided `Compensate` while the agent was suspended.
  - **That run** was winding down on the decision first, so it ends `Failed` / `effect-compensated`. Its task ends `Cancelled` / `agent-terminated` (Task 4 ruling; `a_suspended_agents_compensation_waits_and_a_terminate_releases_it`). The agent's other runs end `Cancelled` / `agent-terminated`, unless a reason was recorded first.
- **§5.4: the exemption is keyed on the request's kind, not on the run winding down.** So a straggler-chase workflow cancel on a suspended agent's live run passes too (Task 4 ruling). A compensation always belongs to a wind-down, because `schedule_compensation` fences and sets the run's reason.
- **§8, "whether the settle step also runs in `make_local_progress`".** The task's step does not. The root's cancelled-epoch step runs there, and only there.

### 9.3 Rulings

The controller's rulings during the build, each with its stated cost if wrong. The reviews' re-grades each became a test or a doc fix, and their tests are in 9.4.

| Ruling | Decision | Cost if wrong |
|---|---|---|
| R1 | Each task's Step 4 test suites were named by the controller, because the plan's names partly did not exist. T1: `agent_terminate`, `task_unclaimed_expiry`, `task_entity`, `agent_entity`, `handoff_record`. T2: T1's, plus `team_claim_assignment`. T3: `agent_terminate`, `dispatch_refused_before_started`, `delegation_dispatch`, `fan_out_fan_in`, `tool_authority`, `agent_entity`. T4: `agent_terminate`, `workflow_tool`, `tool_slot_compensation`, `tool_authority`. T5: `agent_terminate`, `epoch_lifecycle`, `epoch_admission`, `wake_scanner`, `cancel_closes_the_wake_gate` | a suite missed, caught by `validate.sh` |
| R2 | A failed agent read skips the step (Review Focus 1). It is a plan addition the design did not state, and it binds: a pass that never read the agent must not start failing on it | an operator sees a warning instead of an error on a broken agents store |
| R3 | Task 6 writes the docs and runs focused checks. The controller runs `scripts/validate.sh` after Task 6's review | none |
| Task 1 | The settle step runs after `settle_requested_cancellation`, so the decision recorded first keeps its reason. `request_task_cancellation` owes the run-cancel and finalizes on its own, so nothing is lost by running later | one pass later for a task with nothing pending |
| Task 2 | §5.1's "When" partition is recorded here, not edited into §5.1 | none |
| Task 2 | A refused `Create` reads the agent twice, left as is: every refused command is answered again once against a freshly recovered record | one extra read per refused `Create` |
| Task 2 | The brief's "a never-instantiated agent is refused `agent-not-active`" was wrong. The code answers `agent-not-instantiated`, and the test follows the code | none |
| Task 3 | The plan's "skip the per-kind handling" was a defect. The cell settlement stays and only the survival decisions go, guarded by a fifth test | none |
| Task 3 | §5.3 and §6's "a single send fails the run `effect-failed`" is false (9.2). The tests assert what holds | none |
| Task 4 | On Studio's Remove path, a run on which a person decided `Compensate` while the agent was suspended ends `Failed` / `effect-compensated`, and its task `Cancelled` / `agent-terminated`, as the docs state | none; the task, which Studio reads, ends as promised |
| Task 4 | The exemption is keyed on the kind, so a straggler-chase workflow cancel on a suspended agent's live run passes | a suspended agent's live run can stop its own straggler children |
| Task 4 | A custom `AgentDispatchAuthority` does not inherit the exemption, and the compatibility entry says so | none |
| Task 4 | Studio's condition 3, that a compensation may wait for a person, gets no new test. A compensation spec cannot be gated (issue #128), so its person-wait is an unknown outcome parked for reconciliation, which is the existing path | none new |
| Task 5 | A replayed delivery of a cancelled epoch result reads the epoch agent again, unless the root is marked. That covers a crash between the result's commit and the read | one read per re-delivery |
| Task 5 | Dropping "nothing dispatched" from the agent-owned-root test is accepted. A model call handed to the sink before the cancel is still answered, behaviour older than this change | none |
| Task 5 | `observe_cancelled_epoch` runs inside `make_local_progress` after `settle_requested_cancellation`, mirroring Task 1's order | none |
| Task 5 | Its gate retirement counts on `rakka.agent.goal.lifecycle`. Task 1's settle step stays uncounted under the documented settle-pass exemption | a counter that moves where an operator did not expect |

### 9.4 Proof

Each row of §6, and each row the build added, with the test that holds it. The tests are in `crates/rakka-agent/tests/agent_terminate.rs` unless another file is named.

| Case | Test |
| --- | --- |
| An in-progress task, its run waiting on an effect | `an_in_progress_tasks_run_winds_down_and_the_task_ends_cancelled` |
| A run parked on an approval | `a_run_parked_on_an_approval_is_closed_and_the_task_ends` |
| A run parked on a reconciliation | `a_run_parked_on_a_reconciliation_keeps_it_for_a_person` |
| A run whose next dispatch is refused before its task settles | `a_run_whose_dispatch_is_refused_first_winds_down_as_a_cancel` |
| A refusal of a possibly started generation | `a_possibly_started_generation_still_parks_for_reconciliation` |
| A delegation to a terminated agent, as a single send and as a fan-out member (corrected, 9.2) | `a_delegation_to_a_terminated_agent_stays_a_failed_delegation` |
| A handoff to a terminated target | `a_handoff_to_a_terminated_target_is_refused_and_the_task_goes_on_with_its_source`; `a_handoff_to_a_target_terminated_before_its_decision_goes_back_to_its_source` |
| A handoff from a terminated source to a live target; also the task handed from A to B with A terminated | `a_handoff_from_a_terminated_source_to_a_live_target_goes_on` |
| A team claim by a terminated claimant | `team_claim_assignment.rs`: `a_pending_claim_by_a_terminated_claimant_is_refused_and_the_entry_reopens` |
| An agent-owned continuous root whose own agent is terminated | `an_agent_owned_root_ends_when_its_own_agent_is_terminated` |
| An unassigned task, including one refused before this change | `an_unassigned_task_of_a_terminated_agent_ends_cancelled`; `a_task_refused_before_the_terminate_is_not_skipped` |
| A blocked task | `a_blocked_task_of_a_terminated_agent_ends_cancelled` |
| A suspended agent | `a_suspended_agents_in_progress_task_stays_open`; `a_suspended_agents_unassigned_task_stays_assignable` |
| A workflow cancel on a terminated agent, and on a suspended one | `a_terminated_agents_workflow_cancel_dispatches`; `a_suspended_agents_workflow_cancel_dispatches` |
| A compensation on a terminated agent | `a_terminated_agents_compensation_dispatches` |
| A compensation on a suspended agent, deferred, then released by the terminate (the `Compensate` case on Studio's Remove path) | `a_suspended_agents_compensation_waits_and_a_terminate_releases_it` |
| A compensation that fails after a terminate | `a_failed_compensation_still_ends_the_task_cancelled` |
| Any other kind on a terminated agent | `a_terminated_agents_model_and_tool_calls_are_still_refused`; every kind against every status in the unit test `tools::tests::the_lifecycle_check_passes_only_a_wind_downs_sends` |
| A delegated child of a terminated agent's run | `a_delegated_child_of_a_terminated_agents_run_is_cancelled_and_reports_upward` |
| A continuous goal's root, and the first `AdmitWake` after a terminate | `the_first_wake_after_a_terminate_admits_one_epoch_and_both_end` |
| Ordinary wakes read no agent | `an_ordinary_wake_reads_no_agent` |
| A user-cancelled epoch while the epoch agent is active | `a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on` |
| `Create` for a terminated assignee; a replay; an existing task | `create_refuses_a_terminated_assignee`; `a_create_replayed_after_the_terminate_answers_duplicate`; `a_create_of_an_existing_task_after_the_terminate_answers_already_created` |
| Added: a failed agent read (Review Focus 1) | `a_failed_agent_read_skips_the_step_and_the_pass_completes`; `a_failed_epoch_agent_read_costs_one_more_epoch` |
| Added: a task cancelled first keeps its reason (Review Focus 2) | `a_task_cancelled_first_keeps_its_reason` |
| Added: a second settle adds nothing (Review Focus 3) | `a_second_settle_adds_nothing` |
| Added: a task whose run already failed (Review Focus 4) | `a_task_whose_run_already_failed_ends_cancelled` |
| Added: an agent never instantiated (Review Focus 5) | `an_agent_never_instantiated_ends_nothing` |
| Added: a goal decision recorded first keeps its reason | `a_goal_decision_recorded_first_keeps_its_reason`; `a_goal_decided_by_the_cancelled_result_keeps_its_reason` |
| Added: a pass reads an unassigned task's agent once | `a_settle_pass_reads_an_unassigned_tasks_agent_once` |
| Added: which agent the settle pass reads | the 8 unit tests of `task::lifecycle_agent_tests` |
| Added: the refusal carries its marker | the unit test `tools::tests::the_lifecycle_refusal_carries_its_marker` |
| Added: an own refusal settles the cell its send holds | `a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends`; `an_own_refusal_of_a_handoff_settles_its_cell_and_the_run_ends`; `an_own_refusal_of_a_workflow_start_settles_its_cell_and_the_run_ends` |
| Added: the nested re-entry through `cancel`, on the default debug stack | `an_own_refusal_settles_a_gated_append_through_the_nested_cancel` |
| Added: the root's gate retirement is counted | `the_cancelled_epoch_steps_retirement_is_counted` |
| Added: a refused cancelled result reads nothing | `a_refused_cancelled_result_reads_no_agent` |
| Added by the final review's fix wave: a wake inside the window, under `ForbidAndCoalesce`, admits one more epoch, and both end with the root | `a_wake_before_the_cancelled_result_reaches_the_root_admits_one_more_epoch` |
| Added by the final review's fix wave: a task another agent's live run delegated to the terminated agent, in progress, ends `Cancelled` / `agent-terminated`, its run `Cancelled`, and its report reaches the live parent, which goes on to its own result (the brief's main gap) | `a_task_delegated_to_a_terminated_agent_ends_and_its_live_parent_goes_on` |

### 9.5 Falsification

Each break was applied to the source, and the task's suites were run with `--no-fail-fast`. The file was then restored and compared with the saved copy. Every break failed its own test, and only the tests listed. Each result is as measured at its task's commit, except the rows marked *fix wave*. The final review's fix wave measured those on `05991279`'s source with its two new tests added to `agent_terminate.rs`, 45 in all. Two of them re-measure rows that this documentation's review had measured at `5593da41`, with 43.

| Break | Failed |
| --- | --- |
| Drop the settle step (at `8c358e43`) | `an_in_progress_tasks_run_winds_down_and_the_task_ends_cancelled`; `a_run_parked_on_an_approval_is_closed_and_the_task_ends`; `a_run_parked_on_a_reconciliation_keeps_it_for_a_person`; `a_delegated_child_of_a_terminated_agents_run_is_cancelled_and_reports_upward`; `a_failed_agent_read_skips_the_step_and_the_pass_completes`; `a_second_settle_adds_nothing`; `a_task_whose_run_already_failed_ends_cancelled` |
| Read the assignee in place of `assignment.agent` | only the unit test `an_assigned_task_reads_its_assignments_agent_not_its_assignee`. It is an equivalent mutant over reachable states: every write keeps the two equal |
| Read an agent while a handoff is unsettled | `a_handoff_to_a_target_terminated_before_its_decision_goes_back_to_its_source`; the unit test `a_pending_handoff_reads_no_agent_and_a_settled_one_does` |
| Read an agent while a claim is unsettled | `team_claim_assignment.rs`: `a_pending_claim_by_a_terminated_claimant_is_refused_and_the_entry_reopens`; the unit test `a_pending_claim_reads_no_agent_and_a_settled_one_does` |
| Propagate the read error | `a_failed_agent_read_skips_the_step_and_the_pass_completes`; and at `305f1279`, `a_failed_epoch_agent_read_costs_one_more_epoch` too |
| Run the step before `settle_requested_cancellation` | `a_goal_decision_recorded_first_keeps_its_reason` |
| Refuse instead of cancel in `decide_assignment` | `an_unassigned_task_of_a_terminated_agent_ends_cancelled`; `a_task_refused_before_the_terminate_is_not_skipped` |
| Keep the async skip | `a_task_refused_before_the_terminate_is_not_skipped` |
| Drop `Create`'s refusal | `create_refuses_a_terminated_assignee` |
| Drop the step's `awaits_assignment` filter | `a_settle_pass_reads_an_unassigned_tasks_agent_once` |
| Refuse `Create` before the already-created check | `a_create_of_an_existing_task_after_the_terminate_answers_already_created` |
| Cancel ahead of the handoff and claim checks | `a_handoff_to_a_terminated_target_is_refused_and_the_task_goes_on_with_its_source`; `a_handoff_to_a_target_terminated_before_its_decision_goes_back_to_its_source`; `team_claim_assignment.rs`: `a_pending_claim_by_a_terminated_claimant_is_refused_and_the_entry_reopens` |
| Count a never-instantiated agent as terminated | `an_agent_never_instantiated_ends_nothing`; `task_entity.rs`: `an_assignment_is_refused_when_the_agent_cannot_be_admitted`, `a_standing_refusal_is_recorded_once_however_often_the_task_settles` |
| Count a suspended agent as terminated (`!permits_dispatch()` in `AgentAssignmentReadiness::agent_terminated`; *fix wave*: 4 of `agent_terminate.rs`'s 45 failed, the same 4 that failed of 43 at `5593da41`, and `task_entity.rs` and `team_claim_assignment.rs` stayed green) | `a_suspended_agents_unassigned_task_stays_assignable`; `an_unassigned_task_of_a_terminated_agent_ends_cancelled`; `a_task_refused_before_the_terminate_is_not_skipped`; `a_settle_pass_reads_an_unassigned_tasks_agent_once` |
| Partition the step on `assignment.is_some()` | `a_blocked_task_of_a_terminated_agent_ends_cancelled` |
| Fail instead of wind down on the run's own refusal | `a_run_whose_dispatch_is_refused_first_winds_down_as_a_cancel`; `a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends` |
| Wind down on the code alone | `a_delegation_to_a_terminated_agent_stays_a_failed_delegation`, on its single send, and separately on its fan-out half |
| Drop the cell settlement | `a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends`: the run stays `Cancelling` after four sweeps |
| Drop its handoff, workflow-start or delegation branch (at `c1a55ba6`) | respectively `an_own_refusal_of_a_handoff_settles_its_cell_and_the_run_ends`, `an_own_refusal_of_a_workflow_start_settles_its_cell_and_the_run_ends`, `a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends` |
| Refuse a terminated agent without the marker | `the_lifecycle_refusal_carries_its_marker`; `a_run_whose_dispatch_is_refused_first_winds_down_as_a_cancel`; `a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends` |
| Drop the workflow-cancel exemption, for both statuses or for either alone | `a_terminated_agents_workflow_cancel_dispatches` when the terminated one is dropped; `a_suspended_agents_workflow_cancel_dispatches` when the suspended one is |
| Drop the compensation exemption | `a_terminated_agents_compensation_dispatches`; `a_suspended_agents_compensation_waits_and_a_terminate_releases_it`; `a_failed_compensation_still_ends_the_task_cancelled` |
| Let a compensation pass for a suspended agent | `a_suspended_agents_compensation_waits_and_a_terminate_releases_it` |
| Let every kind pass for a terminated agent (*fix wave*: 7 of `agent_terminate.rs`'s 45 failed, the same 7 that failed of 43 at `5593da41`) | `a_terminated_agents_model_and_tool_calls_are_still_refused`; `a_run_whose_dispatch_is_refused_first_winds_down_as_a_cancel`; `a_possibly_started_generation_still_parks_for_reconciliation`; `a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends`; `an_own_refusal_of_a_handoff_settles_its_cell_and_the_run_ends`; `an_own_refusal_of_a_workflow_start_settles_its_cell_and_the_run_ends`; `an_own_refusal_settles_a_gated_append_through_the_nested_cancel` |
| Widen the workflow-cancel exemption to `WorkflowStart`, or the terminated one to `ClaimAppend` (at `36533ed6`) | the unit test `the_lifecycle_check_passes_only_a_wind_downs_sends`. The first also fails `an_own_refusal_of_a_workflow_start_settles_its_cell_and_the_run_ends` |
| Drop the cancelled-epoch step (*fix wave*; the first four failed at Task 5's commit too) | `the_first_wake_after_a_terminate_admits_one_epoch_and_both_end`; `a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on`; `a_failed_epoch_agent_read_costs_one_more_epoch`; `the_cancelled_epoch_steps_retirement_is_counted`; `a_wake_before_the_cancelled_result_reaches_the_root_admits_one_more_epoch`, whose gate stays `active` |
| Read the epoch agent on every settle | `an_ordinary_wake_reads_no_agent`; `a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on` |
| Read the epoch agent on every result status | `an_ordinary_wake_reads_no_agent` |
| Run the cancelled-epoch step before the deadline and cancellation settles | `a_goal_decided_by_the_cancelled_result_keeps_its_reason` |
| Drop the retirement's count | `the_cancelled_epoch_steps_retirement_is_counted` |
| Drop the `is_accepted()` gate | `a_refused_cancelled_result_reads_no_agent` |
| Retire the gate on a cancelled result before its release promotes, as a root that read its agent inside the result's transition would (*fix wave*) | `a_wake_before_the_cancelled_result_reaches_the_root_admits_one_more_epoch`, which counted one epoch admitted and released, not two; and `a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on` and `a_failed_epoch_agent_read_costs_one_more_epoch`, whose gates the break retires too. `the_first_wake_after_a_terminate_admits_one_epoch_and_both_end` stayed green |
| Drop the settle step (*fix wave*: 19 of 45 failed) | `a_blocked_task_of_a_terminated_agent_ends_cancelled`; `a_delegated_child_of_a_terminated_agents_run_is_cancelled_and_reports_upward`; `a_failed_agent_read_skips_the_step_and_the_pass_completes`; `a_failed_compensation_still_ends_the_task_cancelled`; `a_possibly_started_generation_still_parks_for_reconciliation`; `a_run_parked_on_a_reconciliation_keeps_it_for_a_person`; `a_run_parked_on_an_approval_is_closed_and_the_task_ends`; `a_run_whose_dispatch_is_refused_first_winds_down_as_a_cancel`; `a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends`; `a_second_settle_adds_nothing`; `a_suspended_agents_compensation_waits_and_a_terminate_releases_it`; `a_task_delegated_to_a_terminated_agent_ends_and_its_live_parent_goes_on`, at the child's missing cancellation marker; `a_task_whose_run_already_failed_ends_cancelled`; `a_terminated_agents_compensation_dispatches`; `a_terminated_agents_workflow_cancel_dispatches`; `an_agent_owned_root_ends_when_its_own_agent_is_terminated`; `an_in_progress_tasks_run_winds_down_and_the_task_ends_cancelled`; `an_own_refusal_of_a_handoff_settles_its_cell_and_the_run_ends`; `an_own_refusal_of_a_workflow_start_settles_its_cell_and_the_run_ends` |
| Owe no delegation result (`owed_delegation_result` answers `None`; *fix wave*) | `a_delegated_child_of_a_terminated_agents_run_is_cancelled_and_reports_upward`; `a_task_delegated_to_a_terminated_agent_ends_and_its_live_parent_goes_on`, whose parent run never holds the child's report |

### 9.6 Deferred

- **Costs a deployment sees, each an owner's decision (9.1) or a ruling (9.3).**
  - Wakes until the root cancels itself still admit epochs (9.2), each of which cancels itself before it dispatches anything.
  - An agent-owned root reads its own agent on every settle.
  - A refused `Create` reads the agent twice.
  - A replayed cancelled result reads the epoch agent again.
  - The settle step's gate retirement is not counted.
  - A suspended agent's live run can still stop its own straggler children.
  - On the Remove path, a run on which a person decided `Compensate` keeps `effect-compensated`.
- **Deferred minors a user can see.** None changes behaviour.
  - **The settle step's derived operation id is not pinned by a test.** It is `[tenant, task, "agent-terminated"]` under `Command`, and it appears on the task's history entries.
  - **The lifecycle rule is restated in about nine doc comments,** which can drift apart. They could point at `lifecycle_refusal` instead.
- **Deferred minors that are test-only.**
  - Some test helpers duplicate a literal, or are stringly typed.
  - The one-read test counts the suspended case only.
  - No test drives the delivery path's decision cancel directly; the epoch tests exercise it.
  - One "reason unchanged" assertion cannot tell an overwrite, since both values are `agent-terminated`.
  - The agent-owned-root test could assert the one model call.
  - Before this change, no workflow suite caught the fence losing its workflow-start cell settlement. Only the new own-refusal test does.
- **Deferred, then closed.** Task 3's first review deferred an untested own refusal of a model call. Its fix round closed it: `an_own_refusal_settles_a_gated_append_through_the_nested_cancel` refuses a model call for its own lifecycle and asserts the call `Failed` / `agent-terminated`. The final review's fix wave closed the mid-sentence line break in `authorize_workflow_cancel`'s doc comment.

### 9.7 Not covered

- **A continuous goal that admits nothing never learns of the terminate** (the final review's I1). The owner's decision was pending when #231 shipped.
  - **Closed by issue #236.** The owner chose a wider option than the reviewer's: a continuous root's settle reads its epoch agent while no epoch runs. The record is `docs/superpowers/specs/2026-11-29-idle-continuous-root-ends-design.md`. The bullets below describe this design as #231 shipped it.
  - **Why.** Under option B, a root learns that its epoch agent is terminated only from an admitted epoch's cancelled result. A root whose gate admits nothing gets none.
  - **Which goals.** A goal whose gate is suspended, by `SuspendContinuousGoal` or by its own policy (a goal created `Proposed` among them), and a goal whose triggers stop arriving, such as an event- or A2A-triggered goal whose triggers a host stops. Studio does not drive continuous goals yet (its answer 2 on #231), so which of these it will meet is open.
  - **What happens.** The root stays open until an epoch is admitted again, whose cancelled result ends it, or until a `Cancel`. A resume, or the activation of a `Proposed` goal, can admit an occurrence the gate held meanwhile, and so can a later wake. An agent-owned root whose own agent is the terminated one is ended by its settle pass, as any task is.
  - **`Create` does not close it.** A control root is not agent-owned, so its `Create` reads no agent, and an agent-owned root's reads only its own assignee. So a root whose epoch spec names an agent already terminated is created, unless its own assignee is that agent, and one created `Proposed` is not ended by that terminate before it is activated.
  - **What it misses.** §3's goal that "a terminated agent's continuous goals end", and Studio's "they end" (§2), hold only for a goal that admits an epoch again.
  - **The extension for the owner to decide** is the reviewer's, and stays read-free on wakes: a control root's settle reads its epoch agent only while its gate admits nothing. It is not built, and this wave changed no code for it.

