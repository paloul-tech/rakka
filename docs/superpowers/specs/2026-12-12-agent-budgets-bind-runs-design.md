# Bind Every Run to Its Agent's Budgets (Issue #257, Part 4)

Status: draft for the owner's review, 2026-12-12.
Branch: `agent-budgets-bind-runs`, off `main` at 3d232850 (parts 1-3 merged).

## 1. Intent

An agent's envelope states budget ceilings: `AgentAuthorityEnvelope::budgets`,
an `AgentBudgetCeilings`. Admission insists that every one of them is stated
before the agent may work unattended (`admission.rs`, `BoundedBudgets`). But
nothing holds a run to them.
- A task's escrow is seeded from the task's own definition, goal or parent
  (`task.rs`, the creation path).
- A run's grant is opened from that escrow, with the task's limits
  (`decide_assignment`).
- The agent's ceilings are read only to admit the agent, and to check that a
  later envelope narrows this one.

So an agent whose envelope says ten tool calls can run a task whose
definition says a hundred, or says nothing. The host narrows every task
definition to its agent before Rakka sees it. Studio and the host both read
spec 9.7's "definition ceiling" as the agent's. Issue #257's ask 5 is that
Rakka bind the runs itself, so that every deployment gets it.

**The owner's decisions (2026-12-12):**
- Option A: Rakka binds every run, at assignment. (Option B, which was to say
  in spec 9.7 that binding is the deployment's job, was declined.)
- The six calls in the approach message, confirmed by the owner: the
  definition's envelope, narrowing the request rather than the grant, per run
  not per agent, fixed at assignment, no record change, and the setup's
  budgets out of scope.
- One of those calls, "no record change", turned out false while writing this
  design (section 5.3). The owner was told, along with the epoch-task
  exception the builder check found.
- After the builder check: a run stopped by its agent's cap is a per-run
  limit. The task follows issue #254's rule, and the goal is not parked
  (section 5.3a).

## 2. Goals, Non-Goals, Anti-Goals

**Goals.**
- **G1.** Every run's grant is bound by its assigned agent's envelope,
  dimension by dimension. That covers the conserved allocation (iterations,
  model calls, tool calls, effects, effect attempts, tokens, cost) and the
  limits (elapsed time, active time, calls at once).
- **G2.** A top-up never takes a run past its agent's ceiling.
- **G3.** A handoff, a team-board claim, a reassignment, a retry, a delegated
  child's run and an epoch's run are each bound by the agent they are assigned
  to.
- **G4.** An agent allowed zero of something can still be assigned. Its run
  ends on that budget only if it tries to use it.

**Non-goals.**
- **A running total of an agent's spend across its runs.** The envelope bounds
  each run.
- **The per-run setup's budgets.** The host supplies a setup at dispatch, and
  its budgets stay as they are.
- **Re-narrowing a run already going** when the agent's envelope is narrowed
  later. The next run is bound by the new figures.
- **A task definition whose own ceiling is zero in a work dimension.** Its run
  request is refused as empty, as today. The task's `run_allocation` already
  lets it ask for zero.

**Anti-goals: these would make it a failure even if it ran.**
- **A1.** A refusal caused by the agent's ceiling must not be reported as the
  goal's or the task's scope being exhausted. If the goal parked for budget,
  or ended, because the *agent* capped one run, that would be wrong.
- **A2.** Nothing widens. The bound only narrows.
- **A3.** A rollback never silently drops a recorded cap (refuse, never drop,
  as in part 3).

## 3. Approaches

- **A. At assignment (chosen).**
  - **Why it fits:** `decide_assignment` is the one place every run's grant is
    opened, and the run takes whatever its assignment hands it. It already
    loads the assignee's record, before the transition, to check its status,
    its permitted task definitions and its admission (`AgentAssignmentReadiness`).
- **B. In spec 9.7 only** (the issue's offer). Declined by the owner: every
  other deployment would have to rediscover it.
- **At task creation (doesn't fit).** A task isn't tied to one agent: handoffs,
  boards and reassignment move it.
- **At the run's acceptance (doesn't fit).** By then the task's escrow has
  already been debited the wider amount.

## 4. Today, in Code (main 3d232850)

**`decide_assignment` (task.rs ~10476).**
- `task_budget_refusal(task)` (~10341) predicts an unaffordable run from
  `task.definition.run_allocation_request()` and the escrow. That request is
  unbounded unless the task sets `run_allocation`.
- `permanent_budget_exhaustion(task)` (~9626) decides whether that refusal is
  the goal scope's own exhaustion.
- `pending_assignment_refusal(task, readiness)` (~10381) is the settle pass's
  prediction of the same decision. It calls `task_budget_refusal`.
- On success: `task.escrow.open_child(child, &request)`, and the grant is
  `AgentBudgetGrant::new(allocation, *task.escrow.limits())`.

**Top-ups.**
- `apply_top_up` (task.rs ~11410) is applied inside an exchange accept, which
  makes local progress only and reads no other entity.
- It grants `escrow.top_up_child(child, sequence, &task.definition.run_allocation_request())`.
- `top_up_child` (budget.rs ~950) gives up to the full request again, narrowed
  only to what the escrow has left.
- A zero grant in the dimension the run ran out of calls
  `apply_goal_exhaustion`.

**The empty-grant check.** `AgentBudgetAllocation::first_empty_for(request)`
(budget.rs ~488) refuses a grant that holds zero in a work dimension the
request wants. An unbounded request wants everything. That is the issue's
zero-limit trap.

**Other requests.** The goal's own affordability checks for an epoch's next
run (task.rs ~9666, ~11421) also read the definition's run request.

## 5. Design

### 5.1 The agent's ceilings travel with the readiness

`AgentAssignmentReadiness::from_agent_state` reads
`state.definition().envelope().budgets` into the readiness, beside the
envelope facts it already reads. A readiness built for a missing agent carries
none, and that assignment is refused anyway.

Which envelope: the agent definition's, at the revision the assignment already
records (`agent_definition_revision`). Not the admission's copy (owner-confirmed
call 1). An attended agent has no admission, and admission is re-derived
against the definition in any case.

### 5.2 One agent-bound request and agent-bound limits

From the task and the readiness, derive once per decision:
- **The run request:** `task.definition.run_allocation_request()` narrowed to
  `AgentBudgetAllocation::from_ceilings(&agent.budgets)`.
- **The run limits:** `task.escrow.limits()` narrowed to
  `AgentBudgetLimits::from_ceilings(&agent.budgets)`. Those are the elapsed
  limit, the active limit and the limit on calls at once.

The prediction and the decision ask the same question of the same record, as
the code's own comments require. So that one request is what:
- `task_budget_refusal` checks;
- `permanent_budget_exhaustion` checks;
- `pending_assignment_refusal` predicts;
- `open_child` debits.

The grant is `AgentBudgetGrant::new(allocation, bound_limits)`.

One other reader keeps the task's own request (my call, from the builder
check):
- **Where:** `may_retry` (`task/ended_run.rs`) calls `task_budget_refusal`
  from `act_on_ended_run`, which reads no agent.
- **Why it's acceptable:** it can only decline a retry the bound decision
  would have assigned, when the agent's ceiling is zero in a dimension the
  ledger has run out of. The docs say so.

**Effects.**
- **The zero-limit trap goes.** A dimension the agent caps at zero is requested
  as zero, so `first_empty_for` does not refuse it (G4).
- **The task is debited only what the run may use.** The rest stays in the
  task's escrow, for a reassignment to a broader agent, say.
- **The epoch deadline still applies.** It narrows the elapsed limit where it
  applies today (task.rs ~8877) and composes by minimum.

### 5.3 Top-ups: the run's cap (CHANGED: a record change)

Binding only the first grant isn't enough. A run that uses its grant asks its
task for a top-up, and the task grants from its escrow up to the task's run
request. The top-up is applied in an exchange accept that can't read the
agent. So the bound the assignment applied has to be on the task's own record.
- **The cap.** `AgentChildEscrow` (the escrow's per-run record) gains
  `cap: Option<AgentBudgetAllocation>`: the most that run may hold in total,
  top-ups included.
  - It is set when the child opens, from the agent's ceilings.
  - It is serialized only when present.
- **Top-ups respect it.** `top_up_child` never takes `allocated` past `cap`.
  In each dimension it grants at most `cap − allocated`.
- **Recorded only where it can bind** (my call). The cap holds only the
  dimensions where the agent's ceiling is below the most the task could ever
  grant that run. That most is the task's run request, and what its ledger
  holds or could be widened to: its definition ceiling, or without bound when
  it has none (`AgentEscrowLedger::widen`).
  - A deployment whose task definitions never exceed their agents, such as one
    that narrows them itself as the host does, records no cap on those tasks.
  - **The exception is epoch tasks** (corrected by the builder check). An
    epoch task's ledger is seeded from its root's grant of the wake policy's
    epoch budget, not from its own definition (`task.rs`, the creation path
    and the epoch's `open_child` in its root). So a narrowed epoch definition
    can still sit under a ledger wider than its agent, and that task records a
    cap.
  - The cap is computed from the ledger's own allocation. An epoch ledger
    can't be widened, because `resume_goal` needs a goal record.
  - If no dimension binds, `cap` is `None`.
- **A1.** When a top-up is cut short by the cap, the run gets the honest
  smaller grant. If that is zero in the dimension it ran out of, it stops with
  its exhaustion, as it does on an empty escrow.
  - But `apply_goal_exhaustion` runs only when the *escrow* had nothing to
    give, never when the cap stopped it.
  - **When both would give zero, the escrow wins** (my call, from the builder
    check). If the task's ledger is itself empty in that dimension, the goal's
    exhaustion policy runs as today: the goal parks, and a person's top-up
    starts a new run, again bound by its agent. The goal's owner sees what
    they see today whenever the goal's own scope is exhausted.
  - The run's end reports its own ceiling, the agent's figure, as its
    exhaustion's limit.
- **Record versions** (my call, the same pattern as part 3):
  - The escrow ledger moves to version 3, stamped when any child carries a cap.
  - It is never lowered, and `INITIAL_…` stays 1.
  - The ledger's default window widens to versions 1 to 3, as the run state's
    did, so version-1 and version-2 ledgers stay readable.
  - The run record, the grant's shape and the task state don't change.

### 5.3a After a run stops on its agent's cap (the owner's decision: a per-run limit)

Since issue #254, a task acts on how its run ended (`act_on_ended_run`).
The builder check found that a cap stop goes wrong on that path, by code
reading:
- **The task can't tell a cap stop from an escrow stop.** The run's report
  carries only `budget-exhausted` and the dimension. The cap sits on the
  child's escrow record, which `return_child` removes before `ended_run`
  acts.
- **`waits_for_budget` misreads it** (`task/ended_run.rs`). Its second arm
  reads "budget-exhausted in a conserved dimension, the policy is Park or
  Escalate, and the goal was resumed by a person" as "a person topped the goal
  up before the task heard".
  - That inference holds today only because an empty top-up always consults
    the goal's policy first. A cap stop skips that.
  - So on a goal ever resumed, the task would release the capped run and
    assign a new one, again and again up to `max_assignments`, with nobody
    asked.
- **Otherwise the task ends** `RunFailed` (the #254 default), and its goal is
  decided `ExecutionFailed`.

The fix in any case: when `apply_top_up` is stopped by the cap, the task
records that fact durably on its own record (on the assignment, say), and
`waits_for_budget` excludes such a run.
- The fact can only exist where a cap exists, and a ledger with a cap is
  stamped 3. So an older build refuses the task and can't drop the fact.

**What the task then does: the owner decided (2026-12-12) to treat the
agent's cap as a per-run limit, like the time limits and calls at once.**
- The run ends budget-exhausted.
- The task follows issue #254's rule: it ends by default, or retries if the
  task opted in, each retry with a fresh grant bound by its agent.
  **As built:** a run that ends on its budget always reports its work as not
  repeatable (`AgentRunTerminalReason::end_report`), so the task never
  retries it. A cap stop always ends its task, exactly as a time limit does.
- The goal's exhaustion policy is never asked. The goal's own scope isn't
  exhausted, and a person's top-up of the goal couldn't relieve the agent's
  cap anyway.
- When the task ends, its goal is decided as for any run that failed under
  #254.

Declined: keeping the task open, parked for a person under a new wait reason
(to republish the agent or reassign the task).

A1 reads accordingly. The cap never triggers the goal's exhaustion policy,
which is to park, escalate or end for budget. A task that ends by #254's rule
is not a breach of A1.

Consequence, for the docs: 5.2's "the rest stays in the task's escrow, for a
reassignment to a broader agent" holds only while the task lives. A task
ended by a cap stop leaves that remainder unspent, as any ended task does.

### 5.4 Fixed at assignment

A grant and its cap are what the assignment computed. If the agent's
definition is later republished narrower, the next run is bound by the new
figures; a run already going keeps its grant (owner-confirmed call 4). A
widening already stops new assignments until the agent is re-admitted
(`admits_definition`).

### 5.5 Every way a run is assigned

Each of these goes through `decide_assignment`, and is bound by the agent it
is assigned to (G3):
- the first run;
- a reassignment;
- an opt-in retry (issue #254);
- a handoff's target;
- a team-board claim;
- a delegated child task's run;
- an epoch's run.

The builder confirms there is no other `open_child` for a run. The epoch's
`open_child` at ~8875 opens the epoch's escrow in its root; it is not a run's
grant.

### 5.6 The goal's affordability for an epoch's next run

There is one such check, `epoch_ledger_shortfall` (task.rs ~9660; the
builder check corrected the design's second citation, which was
`apply_top_up`'s own request).
- **It keeps the epoch definition's request** (my call). Every caller is a pure
  transition that reads no agent, so the agent-bound request isn't available
  there.
- **Its answer drives the goal's exhaustion policy** (`settle_epoch_ledger_gate`).
  A continuous goal whose own ledger is zero in a work dimension parks or ends
  over it, as today, whatever its epoch agent is allowed. G4 covers
  assignment, not this check (a non-goal, documented).

### 5.7 Spec 9.7

The hierarchy begins at two ceilings, not one:
- the task's definition ceiling, which bounds the task's escrow, as today;
- the assigned agent's envelope, which bounds each run's grant and its
  top-ups, at assignment.

A run's grant MUST NOT exceed either.

**As built:** the first ceiling is the task's escrow ceiling: its definition's,
or for an epoch task its wake policy's epoch budget, which seeds the epoch's
escrow without narrowing to the epoch's definition. The spec text says so.

## 6. Upgrade, Mixed Builds, Rollback

- **No new opt-in.** The binding takes effect as soon as a replica of this
  build assigns a run.
- **An older replica assigns without binding,** as today. It doesn't cap
  top-ups for children it opened.
- **An older replica refuses a version-3 ledger** (`schema-version-ahead`), so
  it refuses a task one of whose runs a newer replica capped.
  - That is the usual N/N+1 posture during a rolling update.
  - It touches only tasks wider than their agents.
  - Deploy fleet-wide promptly.
  - A rollback below this build refuses those tasks until rolled forward
    again: a cap is never dropped (A3).
- **No exchange payload changes.** The grant rides the assignment as today,
  with smaller numbers.

## 7. Cases the Tests Must Cover

1. **The agent's figures win.** A task wider than its agent: the run's grant
   carries the agent's figures in every bound dimension, conserved and
   limits, and the task's escrow is debited only that.
2. **The task's figures win.** An agent wider than its task: the grant is the
   task's, as today. No cap is recorded and the ledger stays at its old
   version.
3. **Zero ceiling.** An agent with zero tool calls is assigned. Its first tool
   call ends the run budget-exhausted, and no refusal is recorded at
   assignment.
4. **Top-up capped.** A run uses its agent's figure and asks for a top-up. It
   gets zero in that dimension and ends on its own exhaustion. The goal is not
   parked or ended for budget (A1). The task then ends `RunFailed` by
   default, including on a goal a person once resumed, which today's
   `waits_for_budget` would misread. A task that opted into retries
   starts a new run, again bound by its agent. **As built:** no run is
   started, because a run that ends on its budget is never repeatable; the
   task ends `RunFailed` whatever its definition allows.
4a. **Both empty.** When the cap and the task's ledger are both empty in the
    dimension, the goal's exhaustion policy runs as today.
5. **Top-up partial.** A run whose first grant was cut short by a low escrow
   tops up to its agent's figure, and no further.
6. **Handoff.** The target agent's figures bind the target's run.
7. **Reassignment** to a broader agent gets the broader figures, from what the
   task's escrow still holds.
8. **Both time limits.** The agent's elapsed and active limits narrow the
   run's limits. The part 3 fire then ends the run at the agent's deadline.
9. **The prediction matches the decision.** The settle pass predicts the same
   refusal or none as the decision, with an agent-bound request (no repeated
   refusal, no skipped decision).
10. **Fixed at assignment.** A republish that narrows the agent leaves a run
    already going with its grant. The next run gets the new figures.
11. **Versions.**
    - A ledger with a cap is stamped 3.
    - A reader with the ledger window `n_plus_one(2)` refuses it.
    - Versions 1 and 2 still load by default.
    - A ledger without a cap encodes byte for byte as before.
12. **Recovery.** A crash after the assignment's commit and before the run
    accepts: the re-driven assignment carries the same bound grant.

## 8. Left to the Builder

- The exact field and helper names, and where the agent-bound request is
  derived. Derive it once and pass it down, rather than recomputing it in
  three places.
- The "could ever grant" computation for the cap (5.3), including an epoch
  task, whose ledger comes from its root. A delegated child's ledger comes
  from its own definition.
- Where the cap-stop fact of 5.3a lives on the task's record.
- Whether `AgentAssignmentReadiness` gains a public field (a source-breaking
  addition for struct literals) or a private one with an accessor.
- Golden bytes for a ledger without a cap.
- The docs: `docs/rakka-agents.md` (Budgets), `docs/rakka-compatibility.md`
  (a new entry, and the records table row for the escrow ledger), spec 9.7,
  and `CHANGELOG.md`.
