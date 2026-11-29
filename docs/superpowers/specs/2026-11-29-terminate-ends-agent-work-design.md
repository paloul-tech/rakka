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
