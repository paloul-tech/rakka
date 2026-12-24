# A deployment's work gate: hold new runs, cap what each may spend (issue #305)

Status: the owner picked the wiring (optional, like `with_wake_timers`) and
the gate-fault behaviour (option B: only `CreateUnlessHeld` fails) on
2026-12-24. Everything else below is my call unless it says the host asked for
it. A builder check (Fable, extra-high effort) was run and its findings are
folded in. This design is for the owner's approval before planning.

Line numbers are `crates/rakka-agent/src/` at `6bc17aa5` unless a path says
otherwise.

## Intent

rakka.host gives each deployment a monthly allowance of model spend. At the
limit no new run may start, a run that has started is never stopped, and work
already queued starts by itself when the next month begins. Each new run's
cost is also capped, by a figure the host can change at any time.

The host counts spend and keeps the figures. Rakka already makes the decision
this hangs on, the assignment decision (`decide_assignment`, `task.rs:10990`):
it records why it refused, retries on every settle pass, and binds the run's
budget in the same write. From outside, the host can only approximate it
(issue #305, section 2). So Rakka asks a question at that decision and acts on
the answer. Rakka learns nothing about money, months or plans.

## Goals

The host's three asks, which it needs together:

1. **A gate on every assignment decision.** A deployment-supplied gate answers
   "start" or "hold". A held task waits as a suspended agent's task does.
2. **A cap with every "start",** narrowing the run's budget as the agent's own
   ceilings do, and a record that says whose figure stopped a run.
3. **A creation that is refused, not held,** when its caller asks for that.

Plus: every task store the host runs can have the gate (the store builder,
the sharded entity settings, the A2A service), and a gate that faults never
becomes a definitive refusal anywhere.

## Non-goals

- **Item 4 of the issue** (a workflow's model cost charged to the calling
  run). The host says it can wait: no release reaches it. It stays open as a
  follow-up issue.
- A new waiting status, or a Rakka-side timer for held tasks. A held task
  stays assignable and the host's settle sweep (every 30 seconds) asks again.
- Holding a handoff's target or a team claim as a waiting state. They get one
  attempt each today; a hold there is an ordinary refusal that resolves them.
  The host never answers "hold" for a handoff and uses no teams.
- A Rakka-side deadline on the gate call. The gate owns its latency (see
  "The gate").
- Attributing a time-limit stop (elapsed, active) to the deployment or the
  agent. The deployment's ceilings narrow those limits too, but only the
  conserved-dimension cap stop carries attribution, which is what the host
  asked for.
- A2A ingress setting the "refuse, don't hold" flag. A plain A2A creation is
  held like any other; the host's people-facing path is its own task port.

## Anti-goals

- A held task writing anything on a pass that finds it still held.
- A gate fault answered as a definitive refusal: a delegation recorded as
  refused, a handoff resolved, a task cancelled, or a refusal recorded.
- The gate asked about work that cannot start: a human-owned task, a task with
  no assignee, an agent whose own facts already refuse it.
- Anything secret in the request the gate receives.

## Constraints

- A transition does no I/O (specification 9.5). The gate is asked before the
  compare-and-set, beside the agent read; deciding on its answer is pure.
- The host's race is accepted: a decision under way as the limit is reached
  may still start its run.
- Codes are compatibility surface. New ones: `work-held` (refusal reason and
  creation error) and `task-work-gate-failed` (gate fault).
- The stack-depth rule (#162): no new large future inline in the settle pass.
  The gate's future is boxed by its trait.
- MSRV 1.88.

## Approaches

**How a store gets its gate** (the owner's pick).

1. **Optional wiring, like `with_wake_timers` (picked).** A builder method on
   the task store, the sharded entity and its settings, and the A2A service,
   applied in its one `task_store` accessor (`rakka-a2a/src/agents/service.rs:251`).
   Nothing existing breaks. A store nobody wires runs as today, silently; the
   host covers that with one test per wiring place (its proof 7).
2. **Required on every constructor,** with an "always start" gate for
   deployments without limits. It cannot be forgotten, but it changes all 118
   `AgentTaskEntityStore::new` calls, the examples and the host.

**How a caller asks for "refuse, don't hold"** (my call).

1. **A new command, `CreateUnlessHeld { operation_id, creation }` (picked).**
   `AgentTaskEntityCommand` is `#[non_exhaustive]`, so this is additive.
   Delegated children arrive as `Create` from A2A ingress
   (`rakka-a2a/src/agents/ingress.rs:726`), and the creation exchange is its
   own door (`apply_creation_exchange`, `task.rs:13390`) whose only non-test
   sender is a root's epoch creation (`task.rs:9333-9361`). Neither builds the
   new command, so a delegated child or an epoch can never be refused this way
   by construction.
2. **A flag on `AgentTaskCreation` or on `Create`.** Neither type is
   non-exhaustive, so it breaks 95 or 121 struct literals here and the host's,
   and the delegation paths would have to be kept from setting it by hand.

**Where the deployment's ceilings live** (my call).

1. **Beside the agent's, composed where they are read (picked).** The three
   functions that read `AgentAssignmentReadiness::budgets` take the minimum of
   the two per dimension, and the cap records whose figure each capped
   dimension is. This is what makes attribution possible.
2. **Narrow `readiness.budgets` in place** (the host's sketch). No change to
   the three functions, but the agent's own figure is gone by the time a stop
   needs to say who bound it.

## The design

### The gate

A new public trait in `rakka-agent`, in the boxed-future style of
`AgentWakeRewakeParker` (`wake_timers.rs:676`):

```rust
pub trait AgentWorkGate: Send + Sync {
    /// Asked before a decision that would assign a run.
    fn admit<'a>(&'a self, request: &'a AgentWorkRequest) -> AgentWorkGateFuture<'a>;
}
// Future output: Result<AgentWorkAdmission, AgentWorkGateError>

#[non_exhaustive]
pub struct AgentWorkRequest {
    pub task: AgentTaskScope,
    pub agent: AgentId,
    pub origin: AgentWorkOrigin,
}

#[non_exhaustive]
pub enum AgentWorkOrigin { Root, DelegatedChild, Epoch, HandoffTarget, TeamClaim }

#[non_exhaustive]
pub enum AgentWorkAdmission {
    Start { ceilings: AgentBudgetCeilings },
    Hold { code: String },
}
```

`AgentWorkGateError` carries a bounded message. The rustdoc says the gate must
bound its own latency: Rakka awaits it inside the entity's command and settle
paths, so a gate that hangs stalls that task. The request carries no
credentials and no task content.

**The hold code** must be non-empty, at most 64 bytes, of lowercase ASCII
letters, digits and `-`. A code outside that is the gate's fault (below), not a
hold: Rakka never stores an unbounded string it was handed.

**Origin** is derived from what the decision is about, first match wins:

| Decision | Origin |
|---|---|
| `RecordHandoff` command, or a pending handoff (`task_handoff_pending`) | `HandoffTarget` |
| A pending team claim (`task_team_claim_pending`) | `TeamClaim` |
| An epoch: the creation's `wake`, or `is_epoch` (`task.rs:9074`) | `Epoch` |
| A delegated child: `delegation` or `parent` set | `DelegatedChild` |
| Anything else (root work, a dependent task, a retry after a failed run, a continuous root's own run, a plain A2A creation) | `Root` |

### Where it is asked

At exactly the two places that read readiness for a decision: the command
path's `resolve_readiness` (`task.rs:14598`) and the settle pass's
`decide_assignment` (`task.rs:16021`). Both already call `read_readiness`.
Three paths reach them: a command's own transition (`resolve_readiness`); a
settle pass, which every command, a sweep and `settle_side_effects` run; and
exchange delivery (`accept` → `make_local_progress` → `decide_assignment`,
`task.rs:14787`), which is where an epoch and a team claim are decided.
After that read, the gate is asked when all of these hold:

- a gate is wired;
- the agent's own facts admit (`readiness.refusal()` is `None`);
- the answer could matter: for a task that is not handing off or being
  claimed, its assignments are not exhausted.
  As built (the final review's I1), "could matter" is narrower: it excludes
  every decision an earlier step settles whatever the gate says, so a pending
  handoff or claim is asked only while assignments are left, and a claim only
  when its member may coordinate a team; a fault then never delays those.

`CreateUnlessHeld` also asks it when the agent's own facts refuse, except for
a terminated assignee, which `Create` already refuses `agent-terminated`
(issue #231). The gate is asked about the creation, not only about an
assignment that could follow (the host asked for this).

No gate wired, or not asked: the decision runs as today. The answer travels
beside the readiness to `decide_assignment` (a private type, so the public
`AgentAssignmentReadiness` does not change shape).

### What the decision does with the answer

The order inside `decide_assignment` (`task.rs:10990`) becomes:

1. The agent's own refusals, as today. A terminated agent still cancels its
   task; a suspended agent's task still reads `agent-not-active`.
2. The team-coordination door, as today.
3. Assignments exhausted, as today: the task ends `AssignmentsExhausted` (or
   the handoff or claim resolves) whatever the gate said.
4. **The hold.** For a handoff target, the handoff resolves refused with code
   `work-held` (`resolve_handoff_refusal`). For a team claim, the claim
   resolves refused with `work-held`. Otherwise `refuse_assignment` records
   reason `WorkHeld` (`work-held`) with the gate's code as the detail. The
   existing dedupe (`assignment_refusal_is_current`, `task.rs:10913`) makes a
   pass over a still-held task write nothing. The goal's exhaustion policy is
   not consulted. A goal's own deadline still ends a held task (the settle
   pass's deadline step runs before the decision).
5. The budget check, against the request narrowed by both the agent's and the
   deployment's ceilings, so the cap can make a run affordable that the agent
   figure alone would not, and the other way around.
6. The assignment, with the cap (below).

`pending_assignment_refusal` (`task.rs:10823`), which the settle pass uses to
skip a write that would record nothing new, mirrors the same order: a held
task reports `(WorkHeld, code)`; a hold on a pending handoff or claim reports
none, because resolving it is a change.

A held task spends no assignment generation, keeps no escrow open, stays
`awaits_assignment`, and is asked again on the next settle pass. When the gate
answers "start", that settle pass alone assigns it (the host's proof 1).

### A gate that faults

**The owner picked option B on 2026-12-24.** A fault decides nothing: no
assignment, no refusal recorded, and the next settle pass asks again.
`CreateUnlessHeld` fails on a fault and commits nothing, under a new
`AgentTaskError::WorkGate { agent, message }`, code `task-work-gate-failed`,
because it cannot know whether to refuse. Nothing else fails. The two options
as they were put:

- **Option A: a fault fails what asked (the host's words; not picked).** A command that
  reads the agent fails with `task-work-gate-failed`, as on a failed agent
  read. A settle pass fails at the decision and skips its later steps (history
  flush, owed drive) for that pass. Because every command ends in a settle pass
  (`task.rs:14312`), a wake command on an unassigned task also answers the
  fault after it committed (the wake scanner keeps the entry pending,
  `wake_scanner.rs:276-285`). After exchange delivery the sharded actor sends
  no reply (`task.rs:17023`), so the initiator waits out its ask timeout. In
  A2A the fault becomes a retryable attempt error (`task_error_is_ambiguous`,
  `rakka-a2a/src/agents/handoff.rs:584`), but that budget is 3 attempts
  (`delegation.rs:124`) with no backoff by default (`dispatch.rs:431`). An
  outage that outlasts it settles a delegation failed with "no child was
  created" (`run.rs:6924-6975`), or parks a handoff's source run on an
  indeterminate checkpoint a person must resolve (`dispatch.rs:1141-1146`).
- **Option B: a fault fails nothing but `CreateUnlessHeld` (picked).** The decision is
  skipped; the command's own transition commits (a `Create` makes its task, a
  `RecordHandoff` records the transfer with the target not yet offered, which
  `handoff_never_offered` already covers and the settle pass decides); a settle
  pass and exchange delivery carry on past it. The fault is reported by a
  tracing warning and a bounded counter, not to the caller. Delegations and
  handoffs never see it, so a gate outage of any length leaves no durable
  outcome.

A's retry budget turns a short outage into failed delegations and handoffs
that need a person, which is the anti-goal. That is why B.

Under B, the skipped decision differs by path:

- **A command's transition** commits without deciding, as if no gate answer
  had been read; its settle pass then asks again, faults again, and carries
  on, so the command answers its committed outcome.
- **A settle pass** (and so exchange delivery through `make_local_progress`)
  skips the decision step and runs every later step. `settle_side_effects`
  returns its progress as usual; the fault is not an error of the pass.
- **The settle pass's skip prediction** treats a fault as "nothing to decide
  now": it neither records nor clears anything.
- **Reporting:** a `tracing` warning naming the task and agent (no request
  content), and a bounded counter of gate faults. The counter's name and
  labels follow the observability catalogue's rules and are listed there.

`task_refusal_may_be_stale` (`task.rs:17341`) lists `WorkGate` beside
`AgentRead`, as a fault rather than a refusal; only `CreateUnlessHeld` can
return it.

**Out of scope, pre-existing:** an `AgentRead` fault on a delegated child's
`Create` is settled `Refused` by the A2A delegation executor today
(`rakka-a2a/src/agents/delegation.rs:331-343`), because only store faults
count as retryable there. Filed as issue #307 at the owner's word.

### The cap

A "start" carries `AgentBudgetCeilings`. They compose with the agent's
ceilings by minimum in each of the three readers:

- `agent_bound_request` (`task.rs:10846`): what the run asks of the ledger.
- `agent_bound_limits` (`task.rs:10859`): elapsed, active, calls at once.
- `agent_run_cap` (`task.rs:10880`): the escrow cap that holds top-ups.

So a run with no cost limit takes the deployment's figure; a lower limit of
its own keeps its own; top-ups are held to the cap through the task's ledger;
and a cap changed while a task waits applies at its next assignment, with
nothing republished (all asked by the host).

**Whose figure it was.** For each dimension `agent_run_cap` caps, the run's
escrow child records which figure the cap is: the agent's, the deployment's,
or both (equal). When a run is stopped at its cap while the ledger had more
(`task.rs:11974-11985`), the task records, beside `agent_cap_stop` (which
keeps its name and meaning: a per-run cap stopped this generation), a new
`cap_stop_bound_by: Option<AgentRunCapBinder>` with `Agent`, `Deployment` or
`Both`. A record with `agent_cap_stop` and no binder is the agent's, as every
record before this change. The task snapshot and `AgentGoalTaskNode`
(`query.rs:1538-1606`) expose it, and `agent_cap_stop`'s rustdoc stops saying
that widening the agent always helps.

### A creation refused at the limit

`AgentTaskEntityCommand::CreateUnlessHeld` behaves exactly as `Create`, plus:
when the gate answers "hold", it is refused with a new
`AgentTaskError::WorkHeld { agent, code }` (error code `work-held`, the
gate's code in the error) and commits nothing. It is refused at the same
point a terminated assignee is (`task.rs:13985-14005`): after the replay
probe, so a creation that already committed answers with its first result,
and after the already-created check, so an existing task answers
`task-already-created`. A task a person will do, or one with no assignee,
reads no agent and is not asked about. With no gate wired, it is `Create`.

**Through the sharded entity** (my call), every error is flattened to
`Rejected { code, message }` (`task.rs:16830-16845`, `:17006-17009`), so a
sharded caller sees `code: "work-held"` and the gate's code only in the
message. `Rejected` does not change. The host calls the store facade directly
(`rakka.host` `crates/rakka-host-runtime/src/entities.rs:81`) and gets the
structured error with the gate's code; the docs say which caller gets which.

### Records and the roll

Only a `last_refusal` holding `work-held` is content an earlier build cannot
read: its enum has no such variant. Following issue #254, `seal`
(`task.rs:13358`) stamps the task record version 3 once it holds one, and
version 2 for version-2 content as today, never lowering either. An earlier
build then refuses the record rather than failing to decode it. The history
row of a hold is the existing `AssignmentRefused` kind with the text detail
`work-held: <code>`, which every build reads.

**The read window must widen** (the builder check found this). Raising
`CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION` to 3 under the default N/N+1 policy
would read only versions 2 and 3 (`schema.rs:631-633`), and most task records
are version 1 (`schema.rs:66-70`, `task.rs:4714`, checked at `task.rs:4979`).
So the task kind gets the exception the run state and escrow ledger already
have (`schema.rs:700-724`): it reads versions 1 to 3. The compatibility doc
carries the same warning as theirs for a host that overrides the policy.

**The attribution is not stamped** (my call). `cap_stop_bound_by` and the
escrow child's binder are additive fields with serde defaults, and no record
type here denies unknown fields. An earlier build ignores them and drops them
on its next rewrite. The cap itself stays enforced, because the child's `cap`
already holds the lower figure; only the attribution falls back to "agent".
Stamping them would end rollback at the first capped run, which with a host
cap on every run is nearly every task. So the host's rule stays true: rollback
is gone once a task has been held, and only then.

### Wiring

`with_work_gate(Arc<dyn AgentWorkGate>)` on `AgentTaskEntityStore`, on the
hosted sharded entity and `AgentTaskEntityShardingSettings` (next to
`with_wake_timers`, `task.rs:16954` and the settings at about `:17099`), and on
the A2A service, applied in `task_store` so there is no second way to get a
store. The new public types are exported from `rakka-agent` and reach
`rakka::prelude` the way the wake-timer types do.

### Docs

- `docs/rakka-agents.md`: a section on the work gate (what it is asked, the
  order, a hold, the cap and its attribution, `CreateUnlessHeld`, a fault), and
  a host rule: wire it in all three places, keep it cheap and bounded, and keep
  settling held tasks.
- `docs/rakka-compatibility.md`: an entry with the new types, command, codes,
  record version 3, the widened read window and what an earlier build does
  with each record, the new fields, and the compile notes (`AgentTask`,
  `task.rs:4251`, and `AgentTaskSnapshot`, `task.rs:5010`, gain a field and are
  not non-exhaustive; `AgentGoalTaskNode` is; the new enums are
  non-exhaustive).
- `CHANGELOG.md`: an Added entry.

### Tests

The host's proofs, each a test, plus the edges:

1. A held task spends no assignment, opens no escrow, and a second pass
   changes neither its revision nor its history. When the gate opens, a settle
   pass alone starts it.
2. A handoff's target takes the cap; a hold on a handoff resolves it refused
   `work-held`.
3. With root work held, a delegated child (origin `DelegatedChild`, answered
   "start") starts and its parent finishes.
4. A run with no cost limit takes the cap; a task waiting while the cap
   changes takes the new one; a stop at a deployment-bound cap records
   `Deployment`, at an agent-bound one `Agent`, at an equal one `Both`.
5. A gate that errors starts nothing and records no refusal;
   `CreateUnlessHeld` fails `task-work-gate-failed` and commits nothing; a
   `Create` commits its task undecided and answers success; a settle pass
   returns its progress and still flushes and drives; a delegated child's
   `Create` through A2A and a handoff succeed, and the child or target is
   decided by the first settle pass after the gate answers; the fault counter
   moves.
6. `CreateUnlessHeld` with a hold is refused `work-held` and commits nothing;
   a replay of one that committed answers its first result; a suspended
   assignee's creation is still asked and refused; a human-owned task's is not
   asked.
7. A store built through the A2A service asks the gate.

Edges: the agent's own refusal beats a hold (and the gate is not asked);
a terminated agent still cancels; exhausted assignments end the task under a
hold; an epoch is asked with `Epoch`; a goal deadline ends a held task; a
permanently exhausted budget does not apply the goal's policy while held; a
held task's record is stamped 3 and an earlier-version reader refuses it; a
task with nothing new keeps its version, and version-1 and version-2 records
still load; a capped run's record is not stamped; a bad hold code is a fault;
a fault on the exchange-delivery path still lets the exchange reply.

## Left to the builder

- Exact names of the private carrier type and the binder storage on the
  escrow child.
- Whether the testkit's store builders (`testkit.rs:1012`, `:1500`) take a
  gate, if the tests want it.
- The wording of the docs and rustdoc.
- How the tests build a gate (a scripted in-memory gate that counts calls and
  can be switched between start, hold and fault).
