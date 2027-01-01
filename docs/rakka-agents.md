# Rakka Agents

Status: current through gap slice 3 (post-Phase-6) of
[the agent implementation plan](plans/rakka-agent/implementation-plan.md).

Rakka Agents are durable, goal-driven agents built as sharded entities on the
actor framework. An agent is a durable record with a versioned definition; the
work it does is a typed task; the execution of that work is a run whose every
model call, tool call, and outbound message is a durable effect; and every
cross-entity step is an exchange that survives the loss of either side. Nothing
about an agent lives in a pod: a fully passivated agent, task, run, team, or
conversation is still addressable, still correct, and resumes on the next
durable trigger, on whichever node then owns its shard.

This document describes the surface as it behaves. The normative text is
[the specification](plans/rakka-agent/spec.md); where the two differ, the
specification governs and the difference is a defect. The companion documents
are validation artifacts. Where one states something the code can contradict —
a scenario's proving file, a schema version, a pin, a crate row, a link — a
test holds it; the fault, security, and telemetry matrices' clause dispositions
(enforced, delegated, inferred, owed) are hand-recorded and dated, and each
enforced row names the test behind it:

| Document | What it records |
| --- | --- |
| [`rakka-agent-recovery-scenarios.md`](rakka-agent-recovery-scenarios.md) | Specification 18's sixty-one recovery scenarios, each bound to the test that proves it and the fidelity it runs at. |
| [`rakka-agent-fault-injection-matrix.md`](rakka-agent-fault-injection-matrix.md) | Every durable boundary an owner is killed at, in-process and across real pods. |
| [`rakka-agent-security-validation-matrix.md`](rakka-agent-security-validation-matrix.md) | Specification 16 and the memory clauses of 13.1, clause by clause: enforced, delegated to the deployment, or still inferred. |
| [`rakka-agent-telemetry-validation-matrix.md`](rakka-agent-telemetry-validation-matrix.md) | Specification 17 clause by clause, and the pinned SDK, convention, and Collector versions. |
| [`rakka-agent-observability-catalogue.md`](rakka-agent-observability-catalogue.md) | Every `rakka.agent.*` metric with unit, buckets, and bounded labels, and every span class. |
| [`rakka-compatibility.md`](rakka-compatibility.md) | The Agent Domain section: schema versions, N/N+1 rules, stable codes, and the pinned-dependency matrix. |

## What ships, and where

| Crate | Owns | Facade feature |
| --- | --- | --- |
| `rakka-agent-workflow` | The durable execution kernel the agent domain runs on: durable inbox and outbox acceptance, the dispatcher fleet and its claim filters, timers and triggers, runtime events, the compiled execution IR and graph scheduler, the OTLP bridge, and `AgentRunCore`, the run actor's internals for an owner that drives a run itself. | `agent-workflow` (default) |
| `rakka-agent` | The agent domain: the five entity classes and their choreography, the loop runtime, the model adapter trait, effects and tool authority, budgets, admission, guardrails, checkpoints, goals and wakes, delegation and coordination, memory traits and retrieval, telemetry, operational queries, schema policy, and a deterministic testkit. | `agent`; `agent-rig` adds the Rig-backed model adapter, `agent-otel` the GenAI convention mapping |
| `rakka-agent-postgres` | PostgreSQL session memory, context snapshots, agent-private long-term records, the pgvector retriever, and their migrations. | — (depend on it directly) |
| `rakka-agent-knowledge-graph` | The communal knowledge graph: provenance-bearing claims, the trust lattice, the promotion gate, the portable store SPI with optional keyword search, the adapters that serve `rakka-agent`'s communal read ports, an in-memory reference store, and the backend conformance harness. | — |
| `rakka-agent-knowledge-graph-postgres` | The graph's relational backend, with an indexed keyword search and the pass that indexes earlier claims. | — |
| `rakka-agent-mcp` | The MCP client adapter: server bindings with operator-declared tool policies, publish-time descriptor sync, a tool listing for choosing tools before any binding names them, the dispatch executor over an injected transport client with a required egress check, and the child-process launcher seam. | `agent-mcp` |
| `rakka-a2a` (`agents` feature) | The typed A2A surface over the entities: ingress, the state projection, the agent-management and collaboration extensions, replay, and the goal view. | `a2a-agents`; `a2a-otel` adds the ingress span |

Application code reaches the surface through `rakka::agent`,
`rakka::agent_workflow`, and `rakka::a2a`; no agent-domain type enters
`rakka::prelude`. The A2A adapter's service builder, request handler,
settings, and two error types are the one feature-gated exception, re-exported
from the prelude under `a2a` and `a2a-server` and listed in the
[boundary inventory](rakka-api-boundary-inventory.md). `rakka-agent` builds
and passes its tests with `--no-default-features` (Rig is its only default feature and the facade makes
it opt-in), and the `otel` feature adds no dependency: no crate under
`crates/` imports an OpenTelemetry SDK, which specification 17.17 places at the
application binary. The agent crates are outside the publishable crate set
until they are reviewed into it
([`rakka-v1-release-packaging.md`](rakka-v1-release-packaging.md)).

## The shape of an agent

Five sharded entity classes, each a durable record with a schema version,
materialized on its shard owner from the store alone:

- **Agent** — the durable identity. Carries the versioned definition (skills,
  tools, peers, models, credential and knowledge-space references, guardrails,
  budgets, coordination capabilities), setup and settings revisions that may
  only *narrow* the definition's authority, a lifecycle status (`Active`,
  `Suspended`, terminated), and the autonomy admission decision without which
  it does no unattended work. Terminating an agent ends its open work, and
  suspending one stops it until a resume ([Stopping an
  agent](#stopping-an-agent)).

  Every command that changes an existing agent, except `Retract`, can name the
  revision it read, and is refused when that revision has moved, so a late
  command cannot replace a change its sender never saw. `UpdateSettings` always names the settings
  revision, and `Suspend`, `Resume` and `Terminate` the lifecycle revision.
  `PublishDefinition` may name the definition revision (refused as
  `stale-definition-revision`). `Admit` may name the admission revision, which
  every accepted `Admit` and `Retract` advances (refused as
  `stale-admission-revision`), so an admission decided before a retraction
  cannot re-admit after it. `Describe` and every `Applied` or `Duplicate` reply
  report it; a `Rejected` reply carries only a code and a message. Both of those fences are
  opt-in: a command that names no revision applies unchecked. `Retract` names
  none; a late one only returns the agent to the fail-closed default. An
  `Admit` may also carry provenance, which the agent records with the
  admission it accepts.
- **Task** — a typed unit of work with a versioned task definition and result
  rules, dependency edges, an assignment with a generation, and the goal
  contract when it is a root. A task is either agent-owned or human-owned; it
  carries a team-board claim, handoff provenance, and delegation lineage when
  those apply, and its materialized record stays inside a configured bound
  while history flows to a separate log.
- **Run** — one execution of a task by one agent under one assignment
  generation: the loop state, the effect outbox, the escrow ledger, open
  checkpoints, delegation and fan-in cells, and the session-memory scope. A
  task may have many runs over its life; a run has exactly one task.
- **Team** — a board of tasks and the members that may claim them, with a
  claim epoch per entry so a stale claim, release, or transfer fails closed.
- **Conversation** — a moderated multi-agent exchange: participants, rounds,
  whose turn it is, a transcript reference, and conversation-local budgets.

Identities are tenant-scoped and distinct types even where values coincide;
composite scopes flatten injectively into entity and persistence ids, so two
tenants can never alias one record. Every command derives its operation id from
its content rather than generating one, and the derived id is the durable
inbox's deduplication key, so a retried command is answered from the record
and a different command under a reused key derives a different operation.

Entities talk to each other only through **exchanges**, of which there are
eighteen kinds: `creation`, `assignment`, `result-proposal`,
`budget-allocation`, `budget-settlement`, `budget-return`, `epoch-result`,
`goal-evaluation`, `delegation-result`, `run-cancel`, `delegation-cancel`,
`handoff-result`, `team-claim`, `team-claim-result`, `dependency-registration`,
`dependency-outcome`, `team-terminal-notice`, and
`conversation-terminal-notice` (`AgentExchangeKind::ALL`, held to this list by
a test). Run acceptance and the result decision are the replies to assignment
and proposal, not exchanges of their own. A delegation or handoff *send* is not
an exchange either: it is an A2A outbox effect claimed by the dispatcher, never
a courier re-drive, and only its result comes back as an exchange. A delegation
send's exhaustion becomes a fan-in disposition, and a handoff send the task
definitively refused fails its call while the run survives, as does one whose
only attempt provably sent nothing (a definitive refusal, or a credential that
could not be resolved). A send the run's own dispatch authority refused because
the run's own agent is terminated is the exception: the run winds down as a
cancel ([Stopping an agent](#stopping-an-agent)). Any other handoff send that
exhausts its budget without an answer parks the run behind a reconciliation
checkpoint until the task's handoff result settles it or a decision does. An
exchange is a journal entry on the sender, re-driven by a courier
until the receiver answers from its own record; acceptance makes local
progress only and never drives an owed exchange of its own, which is what
keeps the choreography acyclic. The
route resolves the target's shard owner and either asks the local entity or
crosses `rakka-remote` under a versioned codec; the durable record an exchange
leaves behind is the same either way.

## A run, from ingress to terminal

1. **Ingress.** A task arrives through the A2A surface or the typed client. It
   is accepted into the owning entity's inbox under its derived operation id
   before it is acknowledged, so a duplicate send maps to the one task and its
   one initial run.
2. **Assignment.** The task's settle pass decides an assignment against the
   agent's *current* definition and admission: an agent that is suspended, not
   admitted, or whose definition no longer covers the task is refused, and the
   task stays assignable rather than failing. A terminated agent is not
   refused for a task of its own: the task is cancelled ([Stopping an
   agent](#stopping-an-agent)), and `Create` refuses a new task for it. A
   pending handoff's terminated target, or a board claim's terminated
   claimant, is still refused `agent-not-active`, and the transfer or the
   claim resolves.
3. **The loop.** The run persists an immutable memory context snapshot, then
   schedules a model call as a durable effect. The model adapter (Rig behind
   the `rig` feature — `RigModelAdapter` over any Rig completion model, and
   `RigProviderAdapter` over a model profile and an injected HTTP backend
   (`rakka_agent::rig::ReqwestClient`, rig's own `reqwest::Client`, is the
   plain backend a deployment wires without taking a direct `reqwest`
   dependency), building the provider client per attempt from the credential
   the dispatcher resolved; a deterministic adapter in the testkit) returns a
   bounded turn: text, tool-call *requests*, or a typed result proposal. A
   provider is shown each tool under a name inside the providers' tool-name
   rule (`provider_tool_name`: `mcp.crm.lookup` is declared as
   `mcp_crm_lookup_c41f30c9`), and each call is read back to its tool id; the
   provider's name for a tool is never durable. Turns are
   recorded to session memory and dropped, so a run that iterates a hundred
   times persists no more state of its own than one that iterates once.
4. **Effects.** Each model call, tool call, A2A send, workflow start, and
   compensation is its own outbox ticket with a stable idempotency key. A
   dispatcher fleet claims tickets under a lease; workers may declare the
   execution classes they serve and skip the rest before taking a lease. A
   dispatcher write to a run's inbox that loses its compare-and-set to another
   writer is recovered and re-applied, a bounded number of times, inside the
   same pass. A tool call is dispatched only when its binding, dispatch
   grant, credential binding, checkpoint, execution policy, and immediate
   safety check all pass;
   credentials are resolved at dispatch and never outlive the attempt. Remote
   MCP tools are registered from stored descriptor sets synced ahead of time
   at publish, never discovered live inside a call, and are called per attempt
   through the MCP executor over an injected transport client — built with no
   proxy and no redirects, so the request reaches the URL the check judged —
   behind a required egress check; MCP is never an agent-to-agent channel, and
   a server that identifies itself as one is refused. A result too large to
   stay inline is written through an artifact sink the deployment implements
   (`McpArtifactSink`), handed the run it belongs to. A sync refuses a listing
   whose server text echoes the credential it sent, and runs under a time
   bound (`MCP_SYNC_TIMEOUT_DEFAULT_MS`, or the caller's own).
   A call whose request was sent and whose answer was lost has an unknown
   outcome and is settled by its safety class — a non-idempotent tool parks
   for reconciliation, recording how far the call got, when it was handed
   over, and whether a cancellation was issued — and a refusal the
   deployment declares definitive (a non-retryable egress refusal, an
   artifact store's refusal) is not retried. A call the client never handed
   over never left, and fails like any other failure before the send.
   It settles `Exhausted`, as a spent budget does, and its failure reason is
   marked definitive; a run that fails on an effect records how many attempts
   it made and was allowed. An attempt counts once it reaches its durable
   `Started`, so a dispatch refused before that (a policy conflict, the
   dispatch authority's definitive refusal, a grant that fails its check, a
   guardrail revision mismatch) reports the attempts before it, and one
   refused on its first claim reports none (issue #196).
   An outcome settles only the effect it belongs to: the success variant of
   the effect's own request, naming the effect's own call, cell or
   generation, or a failure outcome (`Failed`, `Exhausted`, `Indeterminate`
   or `Cancelled` from a dispatcher; `Failed` or `Exhausted` from a person's
   confirmation). A tool result carries the effect's own call id, and a
   compensation's result the id `compensation_call_id` derives for it. Any
   other outcome is refused `effect-outcome-mismatch` before anything
   changes, on every run; a stale or duplicate delivery still answers as
   stale first. A confirmation carrying `Indeterminate` or `Cancelled`, and
   a confirmed exhaustion of a handoff send, still answer
   `effect-policy-invalid`. The dispatcher records a tool's result under the
   call id the model asked for, even when the dispatch authority transformed
   the call.
   When a deployment's reconciler answers `Executed` with an outcome that
   does not fit the effect, the dispatcher handles the finding as `Unknown`:
   on a live run it burns one attempt and asks again on a later claim, and a
   spent budget parks the generation; a winding-down run parks it at once.
   The failed attempt's line and the park carry `effect-outcome-mismatch`.
   A reconcileable call is asked about before every retry, and each of its
   attempts is counted once (issue #195). After an attempt that failed, and
   was counted when it failed, a finding of "not executed" goes straight to
   the next attempt. An attempt whose worker was lost after its durable
   `Started` is counted before its retry. A finding of "executed", and a
   park made at once (no reconciler wired, or an `Unknown` or mismatched
   finding on a winding-down run), are charged the attempts that started.
   On a live run an `Unknown` or mismatched finding still burns one attempt,
   whichever attempt it was asked about, so a reconciler that keeps
   answering `Unknown` is asked at most once for each attempt in the
   budget, as long as it answers inside the claim's lease. A finding that
   comes after the lease is not acted on (issue #212): it burns nothing,
   and the next claim asks again. So a reconciler that always answers
   slower than the lease is asked once by each claim, and the call waits.
   After a failed attempt the dispatch authority is asked before
   the reconciler, unless the wind-down fence applies to the call or no
   reconciler is wired, and a retry it defers (a suspended agent, say, for
   any call but a workflow cancel) asks
   the reconciler nothing and spends none of the budget. So while it is
   deferred, a finding that would need no attempt, such as "executed",
   waits too. A claim told "not executed" about a failed attempt reads the
   ticket's row and the run again before it makes the retry, and makes none
   if the row moved meanwhile; a row another worker finished is settled
   against the run as it now stands, so the run is told if nobody has told
   it.
5. **Waiting.** A consequential effect parks the run `WaitingForApproval` on a
   durable checkpoint whose grant is bound to the exact intent digest; a
   changed argument invalidates it. A worker lost after a non-idempotent effect
   was `Started` parks one `Indeterminate` outcome and waits for an explicit,
   deduplicated reconciliation decision — never an automatic re-invocation.
   A run that is winding down cancels a call whose next attempt has not
   started, except an idempotent call with an attempt already made: that
   attempt may have reached its target, so the call parks `Indeterminate`
   under `run-cancelled-after-attempt`, charged the attempts made, and the
   run waits for the decision (issue #206). A model call or a goal
   evaluation is cancelled whatever its class, since it produces only its
   result. An idempotent attempt lost after `Started` that no claim has
   counted yet is still retried with the same key.
   A run whose dispatches the fleet fenced is settled by the same rule
   (issues #209 and #211). The fence comes from
   `AgentDispatcherFleet::request_run_cancellation`, or from the workflow
   tier's `AgentDispatcherWorker::cancel_run_dispatches`.
   - **A ticket whose attempt was in flight** is cancelled by the workflow
     tier's cancellation with that attempt counted, under the row line
     `cancelled while an attempt was in flight`
     (`DISPATCH_CANCELLED_IN_FLIGHT_LINE`). The call parks `Indeterminate`
     under `run-cancelled-after-attempt`, unless it is read-only, a model
     call or a goal evaluation.
   - **A reconcileable call whose failed attempt was counted** parks the same
     way, since nothing asks the reconciler about it.
   - **The agent dispatcher's per-run sweep settles a fenced ticket** that no
     worker holds, as the workflow tier's `refresh_run` would. So a
     deployment that pumps runs only through `AgentRunEffectDispatcher`
     needs no `refresh_run`. A ticket a worker still holds is left to that
     worker. The row is cancelled as it stands when the write lands, so a
     late worker's failure in between is cancelled too, and the entry is
     finished only once its row is.
   - **A row the run put back** after the ticket's own row was lost is
     parked `ticket-row-missing`. That holds when the sweep's settlement of
     it is interrupted, and when the workflow tier cancelled it; then the
     park comes a lease after the entry was last written.
   - **A run fenced at the fleet without being cancelled** parks its call
     `ticket-row-settled` once a lease has passed.

   A reconciliation checkpoint never expires. `ConfirmedNotExecuted` sends the
   call again under a new generation. On a run that is not winding down, two
   things refuse that. Each writes nothing, so the call stays parked behind the
   same checkpoint.
   - **`run-redispatch-unaffordable`:** the run cannot reserve the call's
     attempts. Only a call that counts against them is refused so: a model
     call, a tool call, an A2A send, a workflow start or a goal evaluation.
     A workflow cancel, a memory promotion and a claim append are sent again
     whatever the run's attempts (issue #257).
   - **`run-redispatch-past-deadline`** (issues #253 and #257): either of the
     run's time limits is reached (its wall-clock deadline has passed, or its
     active time has reached its limit), and the call is a model call, a tool
     call, an A2A send or a workflow start. A turn commits those, and commits
     none past either limit. The exhaustion the refusal carries names the
     limit. A goal evaluation, a workflow cancel, a memory promotion and a
     claim append are still sent again: their first send never checked the
     limits.

   On a run that is winding down, a cancelled one included,
   `ConfirmedNotExecuted` settles the call `Cancelled` and sends nothing. So a
   refused call can be settled by cancelling the run and then answering. A run
   that has ended still sends its memory promotion or claim append again. The
   run's timer command decides the end of a run parked past either time limit
   (issue #257, under Budgets), but that end waits for the answer like any
   other, so a run parked on a call nobody answers still waits for a person.

   Parked runs consume no live task, thread, or timer. When the last
   ambiguous outcome is answered, a run that is still live and not winding
   down leaves `WaitingForReconciliation` for the status of what it rests on
   at that moment: the dispatch wait while a call whose outcome moves the
   run is outstanding (the model call, a tool call, an A2A send, a workflow
   start), and `Running` otherwise. A memory promotion, a claim append, a
   goal evaluation and a workflow cancel are no part of that status. An
   answer that fails the model call or a tool call winds the run down, as
   that failure always does. One that fails a workflow cancel does not: the
   failure stays on the cancel's effect record and the run goes on (issue
   #197). `Compensate` winds the run down behind the compensation, and
   `Escalate` keeps the park. A record an
   earlier binary left parked with nothing to reconcile is repaired by the
   first settle pass that reaches it. While an outcome is unanswered the
   loop takes no step. A rejection of the run's proposal, or the deadline of
   a fan-in wait, that reaches a parked run that is not winding down is
   taken, and the run goes on from it when the park is answered: it prepares
   the turn the rejection began, or records the turn the wait closed once
   every call of that turn is back. A child
   the deadline timed out is sent its cancellation without waiting for that
   answer. On a parked run that is winding down, the rejection begins no
   turn and the deadline resumes nothing. A turn does not rest while one of
   its own calls has an unknown outcome: the result of another of its calls,
   or a wait resolved meanwhile, leaves it open at `AwaitingTools`. It rests
   when the answer says what the call returned, or, where the answer sends
   the call again, when that call returns, so a turn is recorded with the
   result of every call it made (issue #189). A goal evaluation or a
   workflow cancel whose outcome is unknown holds a turn the same way, and
   while the turn waits for one sent again the run reads `Running`. A gate that closes without a grant
   (denied or expired) fails its effect. For a tool call that winds the run
   down. Where the run survives the failure, as it does for a goal
   evaluation and for the send or start of a fan-out member, a run that
   was on that gate's `WaitingForApproval` or `WaitingForAuthorization`,
   with no other gate of that kind standing, has its dispatch wait
   recomputed: the wait of a gate that still stands, or
   `WaitingForEffect`.
   A call the run committed and has not sent is cancelled in place when the
   run stops dispatching: when a call fails for good, on a `Cancel`, when a
   compensation is scheduled, when a handoff is accepted, and when the run
   ends. Four kinds are exempt and are still sent: a compensation, a
   workflow cancel, a memory promotion and a claim append. An approval or
   authorization a cancelled call waited behind is closed in the same
   transition, so a decision that arrives after is refused
   `checkpoint-already-resolved`, or `run-terminal` once the run has ended.
   A goal evaluation still unsent when a run ends is cancelled the same way
   and its gate closed. An ended run therefore holds no waiting approval or
   authorization but that of a memory promotion or a claim append. A record
   an earlier binary left holding such a gate has it closed by the first
   settle pass that reaches it; until then a decision for it is refused the
   same way and the timer leaves it alone.
6. **Budgets.** Every run holds an escrow ledger: allocations flow down from a
   parent scope in the parent's own transition, settlements and returns flow
   back up through the exchange path, and a `Started` attempt that becomes
   `Indeterminate` still consumes the attempt budget it reserved. A call
   cancelled before it was sent consumes none, and what it reserved is
   released in the transition that cancels it; a compensation is reserved
   after the calls its decision cancels are released.

   **A model turn's tokens and cost are charged once** (issue #357): when the
   turn is recorded, or when the run ends in the middle of it. A run ends
   mid-turn when it is cancelled, when a call of the turn fails, when it runs
   out of budget or time, and when it hands its task over. Its settlement
   carries that turn too.
   - **A run in progress does not show the turn it is on.** While it waits on a
     tool, a person or a child, its totals hold the turns before it.
   - **A failed run counts against a retry.** What its last turn spent is gone
     from the task's ledger, so the next run is given less, and there is none
     if nothing is left.
   - **An answer Rakka refuses is charged too** (issue #358): one a guardrail
     blocks, one that breaks a bound, and one the provider adapter cannot map.
     It is charged as the run records the failure. An adapter that fails a call
     after a provider answered says what was billed with
     `AgentModelError::billed`; an error without it charges nothing.
   - **So is an answer the `rig` library refuses** (issue #360). Rig refuses
     some answers before Rakka's adapter sees them, and its error has no usage.
     Which ones depends on the provider: an answer with no text and no tool call
     is one for most, as when the output limit runs out before the model writes
     anything. `RigProviderAdapter` reads the tokens from the response itself. A
     response that was cut off or states no usage is not charged.
   - **A refused answer the provider does not bill is not charged.** Its response
     states tokens all the same, so `RigProviderAdapter` applies the rules the
     providers publish: Anthropic's for a refusal before any output, Gemini's for
     each finish reason and a blocked prompt, and OpenRouter's for an answer that
     ended in an error, or with no output and no finish reason. A provider can change its rules after a
     Rakka release. An answer that becomes a turn is charged the tokens it states.
   - **A token total below its own parts is raised to their sum** (issue #365),
     in an answer in the form of OpenAI's Chat Completions. Rig takes the
     prompt from it unchecked, so a total below the prompt would be charged as
     about 2^64 tokens. `RigProviderAdapter` corrects it before rig reads it.
   - **An application that calls rig itself does the same with
     `rakka_agent::rig::RigMeteredBackend`.** So does one that gives
     `RigModelAdapter` a model of its own, which cannot see the response. Build
     the model over one for each call, ask it for `billed_usage` when the call
     fails, and charge what `agent_model_usage` makes of it: the input and output
     alone miss the thinking or cached tokens of some providers.
   - **Of a call tried several times, one try at most is charged:** the one the
     run is told the result of. The default is one try. An earlier refused try
     is in no total. Its dispatch span has its tokens, and nothing exported has
     its cost. An adapter that asks its provider again inside one try adds the
     bills up and reports the sum, and then none is missed.
   - **A failure the run hears of second-hand is not charged.** A worker that is
     lost, whose lease runs out, or whose write fails before it tells the run
     takes the bill with it: the run is told from the ticket's own record, which
     does not hold one.

   **A workflow's model usage is charged to the run that called it** (issue
   #308). Rakka does not see a workflow's model calls, so the host sends what
   they used with the workflow's outcome:
   `AgentRunEntityCommand::RecordWorkflowResult`'s `usage`, set with
   `with_usage`. It is the total for the workflow and everything it ran in
   turn. The run is charged its tokens and its cost, as it is for a model turn,
   in the transition that records the outcome, and the task gets them with the
   run's settlement. A workflow is not one of the run's own model calls, so
   `max_model_calls` does not count it.
   - **Any recorded outcome is charged:** completed, failed or cancelled, and
     on a run that is winding down too.
   - **A refused report charges and records nothing.** A workflow can run
     although its start settled failed, when the reply to every attempt was
     lost. The run then holds no workflow under that call, so the host's report
     is refused `workflow-result-not-owned`, and the usage is in no record of
     Rakka's. A report that arrived before the start settled stays recorded and
     charged, whatever the start then answers.
   - **Once.** Only the first report of an outcome is recorded, so a re-send
     charges nothing, even one that adds a usage the first left out.
   - **Past a limit, the next model call is refused.** The run asks its task
     for more, and ends `budget-exhausted` if there is none. The limit does not
     stop a workflow part-way, so one costly workflow can take a run past it.
   - **After the run has ended, the usage is recorded and not charged.** Some
     ends leave a workflow working, such as an accepted result or a spent
     budget. The run has then reported its spend, which its task takes once.
     The workflow's record, which the goal view shows, holds the usage with
     `usage_charged` false, and neither the run's totals nor the task's ledger
     includes it.

   **Calls that are not the agent's own work do not count against its
   attempts** (issue #257). `max_effect_attempts` bounds the attempts of the
   agent's own calls: its model calls, tool calls, A2A sends, workflow starts
   and goal evaluations. A goal evaluation counts because it is a paid model
   call the run makes to judge its own work. A compensation, a workflow
   cancel, a memory promotion and a claim append never count, and nor does
   a new generation of one after "not executed". None of these four is
   refused, or left unsent, because the run's attempts are spent. Each is
   bounded only by its own `max_attempts` in the effect policies.
   - **They still reserve.** Each of the four reserves its `max_attempts`
     when it is committed, or when a new generation begins, and releases
     them when it resolves, as every call does. So the ledger holds the
     figures an older build reads and writes. A model turn, a tool turn, a
     goal evaluation and a new generation of a counted call are checked
     against the agent's own attempts: those made, less those the four
     kinds made, plus those reserved, less what the four kinds still
     `Pending` or `Ready` hold (`AgentLoopState::attempts_held_uncounted`).
     A refusal reports that figure as its exhaustion's `consumed`, so a
     refused turn's top-up request and the run's `budget-exhausted` reason
     carry the agent's own attempts.
   - **What reports the run's spend.** `AgentRunBudget::consumption()` is
     the agent's own spend: its `effect_attempts` leave out the attempts the
     four kinds made, which `AgentRunBudget::uncounted_attempts` counts. The
     settlement a terminal run sends its task carries it, so the task's
     escrow, and whatever the task reports upward from it, holds only the
     agent's own attempts, and the task gets the rest back. The goal view's
     live consumption and the struggle signals read it too. There is no
     branch on the limit: a run with no limit on attempts reports its spend
     the same way.
   - **What the record shows.** The run record, its snapshot and the goal
     view's run nodes hold the ledger as it is stored.
     `consumed.effect_attempts` counts every attempt made, the four kinds'
     included, and `uncounted_attempts` beside it, written only when it is
     not zero, says how many of those were theirs. Subtract it for the
     agent's own. `reserved_attempts` counts every attempt held. Each call's
     `attempts`, and each dispatch segment's attempt number, still show
     every attempt. No metric counts attempts.
   - **A workflow cancel an earlier build gave up on.** An earlier build
     marked a workflow cancel it could not afford `Unaffordable` on the
     invocation cell and never sent it. This build reads the mark as no
     decision. The next settle pass of a run that still chases the child
     records its decision in the mark's place: it commits the cancel, or
     records `Unsupported` when the workflow tool's descriptor does not
     support cancellation. Like any cancel, it waits for a later pass while
     the run already holds eight `Pending` or `Ready` calls
     (`AGENT_RUN_MAX_PENDING_EFFECTS`). A run that has ended, or whose child
     has reported, keeps the mark and sends nothing.

   **A call over the limit on calls at once waits** (issue #257).
   `max_concurrent_effects` bounds how many calls a run has out at once. A
   turn commits all its calls, sends as many as there are free slots, and
   sends the rest as earlier calls come back. The limit ends a run only at
   zero.
   - **What holds a slot.** A `Ready` effect of any kind but a memory
     promotion and a claim append, which copy work the run already recorded.
     `AgentLoopState::calls_at_once` is the count. A call behind its gate, or
     waiting for a slot, is `Pending` and holds none. A delegation or a
     workflow start holds its slot only while it is handed over, not while
     the child works. A call whose outcome is unknown gives its slot up. It
     may still be running at the other end, so the number running there can
     briefly exceed the limit.
   - **What waits.** Only the four kinds a turn commits: a model call, a tool
     call, an A2A send and a workflow start. A call sent again after "not
     executed" keeps its place among them and waits like any other. A
     workflow cancel and a goal evaluation go out at once and hold a slot
     while they are out, so they can take the count over the limit. The
     turn's calls then wait until it is below the limit again.
   - **The order.** Waiting calls that hold a grant go first, then the rest,
     each in the order the run recorded them. That shortens an approval's
     wait, and cannot rule out that it runs out: an approval that runs out
     while its call waits is refused at dispatch and ends the run, as a late
     approval does. The gate is not opened again.
   - **The time limits.** A call that waits for a slot can go out long after
     its turn. The send step checks both of the run's time limits before it
     sends one, as it does in every run, and at or past either it sends none
     of the calls it took and the run ends. See the run's two time limits
     below.
   - **What a reader sees.** A run whose calls wait rests as it does for any
     call out: `WaitingForEffect`, or the approval wait while a gate is open.
     On a live run, a `pending` model call, tool call, A2A send or workflow
     start among the snapshot's `pending_effects` that needs no grant, or
     holds one, waits for a slot. Its `dispatched_at` is set when it goes
     out. `outstanding_effects` still counts waiting calls.
   - **Room under the cap of eight.** A run holds at most eight `Pending` or
     `Ready` effects of every kind (`AGENT_RUN_MAX_PENDING_EFFECTS`). A turn
     that does not fit beside what the run holds waits for room instead of
     failing every pass: its model call waits while the run holds eight, and
     the model's result waits while what the run holds, plus the tool calls
     the model asked for, is more than eight. This applies to every run,
     with a limit or without. Waiting writes nothing, and the run rests
     `Running` with the effects that fill the cap listed in its snapshot.
     Commands that fit are still taken meanwhile, and one past the cap is
     still refused `effect-pending-overflow`. So a memory write behind its
     gate, or a human review of a goal, can make a large turn wait for a
     person.
   - **A limit of zero** still ends the run at its first model call, as
     `BudgetExhausted` on `concurrent-effects` with a limit of 0 and 0
     consumed. No slot would ever free.

   **A run has two time limits** (issue #257). Each ends the run
   `BudgetExhausted` when it is reached. Neither is escrowed, and no top-up
   grants time.
   - **The elapsed limit,** `max_wall_clock_millis`, counts all the time since
     the run accepted its assignment. Its deadline (`AgentRunBudget::deadline`)
     is fixed then: `started_at` plus the limit. It ends the run on
     `wall-clock`.
   - **The active limit,** `max_active_millis`, counts the run's time less the
     time it waits for a person or for the work it handed on. It ends the run
     on `active-time`. The clock stops for good once the run is winding down
     or has ended.
     - **A wait for a person** is a status: `WaitingForApproval`,
       `WaitingForAuthorization` or `WaitingForReconciliation`. The status
       alone decides, so the clock stops even while the run's other calls
       run: a turn with one call behind a gate shows `WaitingForApproval`
       while the rest are out.
     - **A wait for the work it handed on** is a fan-in wait (issue #336): the
       run called the await verb, its group has not resolved, and no call of
       its turn is out, so it rests in the phase `AwaitingChildren`. The group
       may hold agents, workflows or both. The clock starts again when the
       group resolves: the policy is met, every member settled, or the wait's
       own deadline fired. How the children spend the time makes no
       difference, a child's own wait for a person included. A goal
       evaluation requested during the wait is the run's own work, so the
       clock runs until its result is in, a person's review of the goal
       included. A memory promotion or a claim append is not, and leaves the
       clock standing still.
     - **Every other wait counts:** for a call, for a top-up, for the task's
       decision on a proposal, or for the answer to a handoff.
     - **Bound the fan-in wait another way.** The active limit no longer does.
       The wait has a deadline when the model gave the await call one, or when
       the run's task has one: its goal's, or for a delegated task the one its
       parent set. The earlier holds, and the host fires it, as
       `AgentRunEntityCommand::FireFanInDeadline`. The run's elapsed limit
       ends the run itself. A coordinator with none of these waits for as long
       as its children take, so set `max_wall_clock_millis` beside
       `max_active_millis` for an agent that delegates.
   - **Where they are set.** Both are fields of `AgentBudgetCeilings` and
     `AgentBudgetLimits`, and the active limit is narrowed down the hierarchy
     as the elapsed one is: a grant takes the smaller of the two, unbounded
     being no limit, and a narrowed envelope that raises it or leaves it
     unbounded is refused. Autonomy admission's `BoundedBudgets` requirement
     does not ask for it. A continuous goal's epoch deadline narrows the
     elapsed limit only. Set the active limit only once every replica runs a
     build that knows it: see the issue #257 part 3 entry in
     [`rakka-compatibility.md`](rakka-compatibility.md).
   - **How the active clock is kept.** The run's budget holds the active time
     counted so far, when it was last counted and whether the clock is
     stopped (`active`, written only for a run with the limit). Each write
     that changes the run's record counts the stretch since the last count,
     unless the clock was stopped over it, then stops or starts the clock for
     where the write leaves the run. A delivery that changes nothing writes
     nothing, and counts nothing. In between,
     `AgentRunBudget::active_millis(now)` reads it without a write. A clock
     that reads earlier on another pod adds nothing, and the last count never
     moves back. Once the run winds down or ends, its clock is frozen where
     it was, through whatever the ended run still takes.
   - **Where they are checked.** At `now`, the elapsed limit first: every
     turn's charge, the recovery check, the send step and the re-send after
     "not executed" (item 5). A check reads the clock and changes nothing.
   - **No call a turn committed leaves past either limit.** In every run,
     with a limit on calls at once or without, the send step checks both
     before it sends a model call, a tool call, an A2A send or a workflow
     start. Past either, it sends none of the calls it took, however late a
     person approved one, and the run ends: its unsent calls are cancelled
     and their gates closed, and calls already out are waited for. A run
     that committed a call and crashed before sending it, and recovers past
     a limit, ends the same way instead of sending it. The other kinds are
     not checked: when the run ends, the four the wind-down fence exempts
     are still sent, and an unsent goal evaluation is cancelled with the
     rest. A call the send step had already made `Ready` before the limit,
     whose hand-off to the sink was lost, is handed over again by a later
     flush.
   - **The timer command ends a run past either limit.** Rakka fires no
     timer itself: the host delivers
     `AgentRunEntityCommand::FireCheckpointTimers` at the operational
     snapshot's `next_wake`, which includes the time limits. After its
     checkpoint sweep, the command ends a run past either limit
     `BudgetExhausted` on that limit, through the run's ordinary end: what
     the run never sent is cancelled and its gates closed, a call still out
     is waited for (`Cancelling`), and a call of unknown outcome holds the
     run `WaitingForReconciliation` until a person answers. So a run parked
     on an approval past its deadline is ended by the fire, and the approval
     closes. A run waiting on its children or on a top-up is ended the same
     way. Its end does not wait for its children, and cancels them ([Working
     with other agents](#working-with-other-agents)). One waiting on its
     children reaches its active limit only if it had already crossed it when
     the wait began, since its active clock stands still. A run that has
     ended, or is winding down (for a cancel, say), is left as it is, and
     keeps its reason. The command reads the clock and never counts it,
     so a fire with nothing due still changes nothing and answers
     `Unchanged` with no write.
   - **A run resting on its result proposal, or awaiting the answer to a
     handoff whose send has left it, is not ended by the timer command.** A
     run resting on its proposal has done its work, and its task is
     deciding. A run whose handoff's send has left it has offered its task
     to another agent: the send is out, in flight or of unknown outcome, or
     the task recorded the transfer, and the target has not answered. Ended
     there, it would keep a handoff the target could still accept. Either
     way that time still counts on its active clock. If the task sends the
     run back to work, or the handoff is refused, by its target or by the
     task (issue #274), its next turn's charge ends it if it is over a limit. If the target accepts, the run
     ends `HandedOff`. A handoff whose send has not left the run, because it
     waits behind an approval or an authorization or for room, is ended
     like any unsent call: the send is cancelled, the handoff settles
     `Failed` and the gate closes.
   - **What a reader sees.** `AgentOperationalSnapshot::time_limit_at` is the
     instant a time limit will end the run if nothing changes, or `None`: the
     earlier of the deadline and the instant the run's active time reaches
     its limit (`AgentRunBudget::time_limit_at`). While the run waits for a
     person its active clock is stopped, so it is the deadline, or `None`
     with no elapsed limit: the instant to show the person being asked. The
     same holds while it rests on a fan-in wait. A run
     whose clock stopped after it crossed its active limit, as a park on an
     unknown outcome can leave it, reports the earlier of the instant it
     crossed, already due, and the deadline. `next_wake` is the earlier of
     the checkpoint wake and `time_limit_at`, and a limit that has passed is
     reported until a fire acts on it. Both leave the time limits out for a
     run that has ended, is winding down, rests on its result proposal or
     awaits the answer to a handoff whose send has left it, as the timer
     command does. The snapshot's
     `budget` holds the clock as it is stored, and
     `AgentRunBudget::active_end` reads the instant active time reaches its
     limit.

   **A run is bound by its agent's budgets** (issue #257). The ceilings in an
   agent definition's envelope (`AgentAuthorityEnvelope::budgets`) bind each
   run the agent is assigned, whatever the task's own definition allows. A
   deployment need not narrow its task definitions to their agents.
   - **At assignment.** Every assignment decision reads the assigned agent's
     ceilings from its definition, at the revision the assignment records, and
     not from the admission's copy. This covers the first run, a
     reassignment, a retry, a handoff's target, a team-board claim, a
     delegated child task's run and an epoch's run. The task's run request is
     narrowed to the agent's figures in each conserved dimension, and the
     run's limits to the agent's elapsed limit, active limit and limit on
     calls at once, each by minimum, the epoch deadline included. The task's
     escrow is debited only what the run may use; the rest stays in it, for a
     reassignment to a broader agent while the task lives.
   - **Per run, fixed at assignment.** The envelope bounds each run, not the
     agent's total across its runs. A run keeps the grant its assignment
     computed. An envelope republished narrower binds the next run, never one
     already going. The per-run setup's budgets are not touched.
   - **A prediction and a decision agree.** The settle pass predicts an
     unaffordable run from the same agent-bound request the decision checks
     and debits.
   - **Zero is assignable.** A dimension the agent caps at zero is asked for
     as zero, so an empty escrow there refuses nothing and the agent is
     assigned. The run ends on that dimension only if it tries to use it.
   - **The cap on top-ups.** A top-up is applied inside the task's own
     transition, which reads no agent. So where an agent's figure is below
     the most the task's ledger could ever give one run, the child's escrow
     records it as a cap (`AgentChildEscrow::cap`): the most the run may hold
     in total, top-ups included. A top-up grants at most the cap less what
     the run holds. No cap is recorded in a dimension where the agent's
     figure cannot bind, and none at all where no dimension binds. An epoch
     task's ledger comes from its wake policy's epoch budget, not from its
     own definition, so an epoch task can record a cap even where every task
     definition is narrowed to its agent.
   - **A cap stop is a per-run limit, the agent's or a deployment's work
     gate's.** A run whose top-up the cap alone cut to zero in the dimension it
     ran out of ends `BudgetExhausted` as it does on an empty escrow, and the
     task records the generation (`AgentTask::agent_cap_stop`). It never asks
     the goal's exhaustion policy, because the goal's own scope is not exhausted
     and a person's top-up of the goal could not lift the agent's cap. A run
     that ends on its budget always reports its work as not repeatable, so the
     task acts on it by issue #254's rule as for a time limit: it ends
     `run-failed`, and its goal is decided as for any run that failed. No retry
     is started, even where the definition allows them. The task does not
     release such a run to wait for a top-up, even on a goal a person has
     resumed. A reader sees the stop as `agent_cap_stop` on the task's snapshot
     (`AgentTaskSnapshot`) and on the task's node in the goal view
     (`AgentGoalTaskNode`) (issue #264). The run of that generation carries the
     dimension and the limit in its own terminal reason, unless something else,
     such as a time limit or a cancellation, ended it first.
   - **When the ledger is empty too,** in the dimension the run ran out of,
     the ledger wins: the goal's exhaustion policy runs as it does without a
     cap.
   - **A top-up delivered again** (for the sequence the run's escrow last
     granted) is answered with the original grant and nothing else. It
     records no cap stop and no longer consults the goal's exhaustion policy
     a second time, so a zero top-up re-delivered after a person resumed the
     goal does not park it again. This holds for every task, capped or not.
     A top-up for an older sequence is refused `escrow-top-up-stale`, as
     before.
   - **Two readers keep the task's own request.** `epoch_ledger_shortfall`,
     which asks whether the goal's ledger can pay for an epoch's next run,
     and the retry check read no agent. A continuous goal whose own ledger
     is empty in a work dimension parks or ends over it, whatever its epoch
     agent is allowed, and a retry can be declined where the agent caps at
     zero a dimension the ledger has run out of.
   - **Records.** A ledger holding a cap is stamped version 3 and never
     lowered. A task records no cap where its agent's figure cannot
     bind, and keeps its ledger bytes. See the issue #257 part 4
     entry in [`rakka-compatibility.md`](rakka-compatibility.md).
7. **Terminal.** A typed result passes the task's result rules before the task
   completes; a malformed or rejected one records a rejection decision and
   costs bounded iterations. The terminal transition stamps the run's
   `terminal_at`, the clock retention is measured from.

   **A run that ends without a result ends its task** (issue #254): a call
   failed, a budget ran out, or somebody cancelled the run. Once no run of the
   task holds budget any more, the task asks its run how it ended and acts on
   the answer on a settle pass. Whatever waits on the task (a delegating run,
   a goal, a team board, dependent tasks) hears in that same pass (issue
   #281).
   - **A failed run fails its task.** The terminal reason, `run-failed`, names
     the agent, the run and the code the run ended with, such as
     `effect-failed` or `budget-exhausted`. Where the run recorded them, it
     also carries the cause behind that code and who decided it. The code is
     `unreported` when the run's answer did not say how it ended. When the run
     refused to answer, it is the refusal's own, such as
     `run-cancel-unassigned` for a run whose record is gone.
   - **A cancelled run cancels its task,** with the reason `run-cancelled`.
   - **An earlier reason is kept:** a cancel, a passed goal deadline or a
     terminated agent.
   - **A run whose record is too full for its next call fails** (issue #266).
     Before the loop sends the next model call, or the tool calls the model
     asked for, it measures the run's record. The measure leaves out the
     decision events and session entries the record only owes their stores.
     Over `AGENT_RUN_MATERIALIZED_MAX_BYTES` (208 KiB), nothing of the step is
     kept, and the run ends `Failed` with `EffectFailed` and the code
     `run-state-too-large`. The effect it names is one the record never held.
     The run winds down as it does for any failed call, and its task ends with
     the cause `run-state-too-large`. The failure is not retried, whatever
     `max_run_retries` says. A store or sink outage never fails a run, and a
     step that commits nothing is not checked. What has already happened is
     recorded whatever the size of the record: a call's result, an unknown
     outcome, a turn's record and a proposal.
   - **Three kinds of task stay open:** one that may retry, described next,
     and, under [Goals](#goals-finite-and-continuous), the root of a goal that
     waits for budget and the root of a continuous goal.

   **A task can replace its failed run, if its definition allows it.**
   `AgentTaskLimits::max_run_retries` is how many times. It is 0 by default,
   because a retry does the work again and nobody looks first. The new run
   goes to the agent whose run failed and starts from the beginning. It spends
   one of the task's `max_assignments`, so the retry limit must be the lower
   of the two. A run is replaced only when all of this holds:
   - It ended because a call failed, and trying again could help. A failure
     marked definitive, a person's denial, an expired approval and an
     abandoned reconciliation are never retried.
   - Nobody cancelled it, not even while it was already failing.
   - It made only model calls, goal evaluations and calls to tools declared
     `ReadOnly`. A tool the deployment has not classified does not count as
     safe, and neither does an `Idempotent` one: its key comes from the run,
     so a new run sends a new key and the target does the work again.
   - The task has an assignment left and can pay for another run, and its
     goal, if it holds one, is not decided or waiting.

   Otherwise the task ends `run-failed`, naming its last run. A retry that
   cannot start yet, because its agent is suspended, waits as any assignment
   does.

   **Keep settling a task until it has ended and owes nothing.** Rakka sweeps
   no tasks, so a host does this. Settle a task until a pass returns with the
   task ended, `outstanding: 0`, and no budget out on its ledger
   (`outstanding_escrow` is 0 in its snapshot). The pass that ends the task
   counts (issue #281). Five facts are behind the rule:
   - The pass that lets a run go can report nothing outstanding, but it
     assigns no new run. The next pass does.
   - A delivery can end a task, and a delivery sends nothing. A run's accepted
     result completes its task this way, which is the ordinary success. Its
     dependents hear on the task's next pass, so a host that stops at the end
     leaves them waiting.
   - A command's reply carries no report of its pass. After a command ends a
     task, settle it once to read what is still owed.
   - An epoch or a delegated task reports what it spent, so it owes that
     report only once its run's budget is home. A run lost between its result
     and its budget return leaves an ended task that owes nothing yet. The
     run's own settle pass brings the budget home, and no pass of the ended
     task does, so settle the run, then the task.
   - The loop needs a bound. A lost delivery keeps `outstanding` above 0 until
     a later pass gets through, and a refusal no retry can settle, which
     `unsettleable` counts, keeps it there. A dependency registration that its upstream refused
     because it is full (`task-dependents-exhausted`), too large
     (`task-state-too-large`) or not created yet (`task-not-created`) is
     counted there too, but no delivery will ever settle it: its upstream owes
     the dependent nothing. Only a later pass of the dependent asks again, and
     the first pass after the upstream ends gets the upstream's outcome. So
     bound the loop, but settle a `Blocked` task again later, periodically or
     once its upstream has ended. A run that has not ended keeps the
     ledger open, such as one parked on a call whose outcome is unknown, which
     waits for a person.

   **Wire the work gate everywhere a task is created, and keep it cheap.** A
   deployment that supplies an `AgentWorkGate` sets it on the task store
   builder (`AgentTaskEntityStore::with_work_gate`), on the sharding settings
   (`AgentTaskEntityShardingSettings::with_work_gate`) and on the A2A service
   (`RakkaAgentA2AService::with_work_gate`). A place left out decides without
   the gate. The task waits on the gate's answer, so bound its latency and
   make it a lookup, not a computation. Rakka sweeps no tasks, so a held task is
   asked again only when a host settles it, as the rule above says ([A
   deployment's work gate](#a-deployments-work-gate)). That includes a held
   delegated child and a held epoch: each is its own task, under a derived
   id, so a host that settles only its roots leaves the parent run or the
   continuous goal waiting on it for good.

Every step above is a durable write, and each is a boundary the fault-injection
suites kill the owner at; the [fault-injection
matrix](rakka-agent-fault-injection-matrix.md) records, per boundary, which
sweeps are demonstrated and which are still inferred.

### The dispatcher fleet record

The fleet keeps its index in one durable record per database. Every
registration, claim and settle is a compare-and-set of the whole record, and
every worker reads it. Three rules hold at every site that writes it or a
run's outbox (issue #145):

1. **A fleet entry is finished only after its outbox row is finished or
   absent.** The dispatcher settles a ticket at the run's outbox first and at
   the fleet second. The workflow-tier worker's cancellation fences a run's
   unfinished entries, settles their rows, and only then finishes them.
2. **A registration's list of due tickets is never older than the fleet
   record it writes against.** The fleet record is read first and the run's
   outbox after it.
3. **No settle rewrites a finished outbox row.** A settle that finds its row
   already `Dispatched`, `Exhausted` or `Cancelled` writes nothing, and the
   worker's fleet entry follows the row. A worker that still holds the claim
   and finds its row `Exhausted` tells the run so; a worker whose lease
   lapsed tells it nothing. The workflow-tier worker never dispatches a row
   that is finished or gone.

A settle that loses its compare-and-set to another writer reads the record
again and re-applies, up to three more times, under the claim's own fence:
this worker, this fencing token, a lease still active.

**A write that loses its compare-and-set** (issues #159 and #160). Every
worker writes the one record, so a write made from one read of it can find
that another worker's write landed first. Five writes are then read again
and made again, each at most three more times: a registration, a claim, a
settle, a release and a prune. The loss after that is returned as
`revision-conflict`, and a pass that meets it fails.

- **Each attempt is made whole from the record it read.** A claim made again
  takes what is due, the class and target limits, its batch and its fencing
  tokens from that record, at that instant. What a lost attempt claimed is
  dropped: its write did not land, so it leased nothing.
- **A registration is made again by its caller, not by the fleet.** The list
  of due tickets it registers has to be no older than the record it is
  written against (rule 2 above), so the record is read again and then the
  list. `AgentRunEffectDispatcher` and `AgentDispatcherWorker::refresh_run`
  do this. A deployment that calls
  `AgentDispatcherFleet::register_due_effects` itself gets one try, and
  `AgentDispatcherFleet::registration_lost` tells it whether to go again.
- **`AgentDispatchPass::registered` is what the write that landed changed.**
  A ticket another worker registered in between counts for nothing.
- **A re-application waits a short random time first,** so that writers
  that lost to the same write do not read again together: between 5 and
  10 ms before the first, 10 and 20 ms before the second, 20 and 40 ms
  before the third. One write asks for under 70 ms in all.
- **Only a settle's first re-application follows at once.** A settle is
  written from the copy its claim left, which is as old as the call it
  settles, so its first loss says the copy was old. Every other write
  follows a read, so its first loss is already a write that got in between.
  A settle asks for under 60 ms in all, while its claim's lease runs.
- **The wait is never on the fleet's clock.** A fleet handed a logical clock
  that moves only when it is told to still waits and goes on. By default a
  thread sleeps and wakes the task, which needs no async runtime and no
  timer. `AgentRunEffectDispatcher::with_fleet_write_pause` and
  `AgentDispatcherFleet::set_write_pause` replace it
  (`AgentFleetWritePause::with`): with a runtime's `sleep`, with a wait in a
  simulated time, or with one that ends at once, which turns the waiting
  off.
- **A wait does not shorten the time a write can be lost in.** A write is
  lost when another lands between its read and its compare-and-set, and
  that time grows with the record. Pruning is what shortens it.

**A batch and its leases** (issue #157). A claim pass leases every claim of
its batch at one instant, and a worker runs the claims one after another.
Five rules keep a claim from being taken by another worker while its pass
is still working on it, and from being run by two:

- **Every settle renews what the pass still holds.** In the same write, each
  claim the pass has taken and not started is leased for a full lease from
  that settle. A renewal costs no write of its own, and the lease has to
  cover the longest single call, not the sum of a batch. The claim being run
  is renewed by nothing: a call that outlives the lease loses its claim, and
  the claims held behind it lapse with it. An entry whose run's cancellation
  was requested is not renewed either.
- **A claim whose lease lapsed is not started.** The pass passes it over,
  counts it in `AgentDispatchPass::lapsed` and writes nothing. Any worker
  can claim it.
- **A claim makes a later attempt only under a lease that covers it**
  (issue #171). One claim makes more than one attempt only for a
  reconcileable effect whose attempt ends unknown and is found not
  executed. Each attempt after the first is made only if the lease is still
  active for the length of an attempt: the effect's `timeout_ms`, or the
  instant itself when it declares none. That attempt's `deadline_at` is
  counted from the instant the claim asked, so it falls inside the lease,
  and the `timeout_ms` its executor is handed is what is left of the bound
  when the attempt starts.
  Otherwise the claim ends there, writes nothing and is counted in
  `AgentDispatchPass::lapsed`. Its batch ends with it: nothing renewed the
  claims behind it, so the pass gives back each whose lease still stands,
  claimable at once. Once
  the lease has lapsed, the next claim asks the reconciler about the
  attempt that one left and goes on from its answer, as for an attempt
  whose worker was lost. The lease has to cover one attempt, not a budget.
  A claim's first attempt is not asked whether the lease covers it, and an
  attempt that spends the budget has no attempt after it to cover. The
  reconciler's finding, whichever attempt it is about, still needs a
  current lease (below).
- **The reconciler's finding is acted on only under a current lease**
  (issues #195 and #212). The reconciler can answer after the claim's
  lease lapsed, and by then another worker may hold the ticket and have
  the attempt out. So right after the reconciler answers, whatever it
  finds, the claim asks whether its lease is still current. If it is not,
  the claim ends there, writes nothing, as above, and leaves the ticket to
  the claim that follows, which asks again:
  - a late `Unknown` burns nothing and parks nothing, so it records no
    failure over another worker's call and parks no call that succeeded;
  - a late `Executed` is not delivered;
  - a late "not executed" makes no attempt. With no budget left, the claim
    that follows settles it. Where the late answer was about the claim's
    own attempt, that claim finds the row as a lost worker leaves it, and
    the run fails under `dispatcher-lost-after-started` rather than the
    attempt's own code, as every earlier attempt whose claim ran out of
    lease has been burned since issue #171;
  - on a winding-down run, a late finding neither cancels nor parks.

  An attempt the claim asked about stays as the ticket's row holds it, and
  the claim that follows counts it once. Only that the lease is current is
  asked, not that it covers the attempt: every such claim asks the
  reconciler first, so a rule that the lease cover the attempt too would
  never retry an effect whose answer and call together outlast the lease.
  On this path the lease has to cover the reconciler's answer and the
  call, and after a failed attempt the authority's answer before the
  question too. A reconciler that always answers slower than the lease is
  asked once by each claim, and the call waits, spending nothing. An error
  from the reconciler is not a finding and keeps its handling. A worker
  that stalls past its lease between the check and its first write (the
  burn, the delivery, the park or the cancel) can still act.

  After a failed attempt, a claim told "not executed" under a current lease
  also reads the ticket's row and the run again, and makes no attempt
  if the row is no longer where the claim read it: it ends as one out of
  lease does, unless what it reads is what a claim settles with no attempt
  (the row finished, gone or put back in a lost row's place, or the call
  resolved), which it settles as a claim that read it first would.
- **The dispatch authority's decision on an attempt is acted on only
  under a current lease** (issues #196 and #207). The authority can
  answer after the claim's lease lapsed, and by then another worker may
  hold the ticket and have the attempt out. So right after the authority answers, whatever the
  answer, the claim asks whether its lease is still current, and otherwise
  ends there, as above, writing nothing more (a lost attempt it counted
  first stays counted); the ticket is left to the claim that follows. A
  late grant makes no attempt, so it calls no tool beside another worker's
  call and never reaches `credential-resolver-missing`; a late refusal,
  definitive or transient, tells the run nothing. The same holds for the
  question asked before the reconciler after a failed attempt (issue #195):
  a late answer there ends the claim before the reconciler is asked. A
  definitive refusal the dispatcher makes without asking the authority (a
  model call's policy conflict) is checked the same way before it is
  delivered. Only that the lease is current is asked. The lease has to
  cover the authority's answer: an authority that always answers slower
  than the lease, granting or refusing, leaves the run waiting, spending
  nothing. An error from the authority is not an answer and keeps its
  handling. The authority's review of a call's response
  (`review_tool_response`, `review_model_response`) comes after the call
  and is not checked. A worker that stalls between the check and what
  follows it can still act.
- **What is thrown away is logged** (issue #297). A late answer, finding or
  refusal of the three kinds above leaves one warning, because
  `AgentDispatchPass::lapsed` counts claims and does not say whose. It names
  the `effect_id`, `generation`, `attempt`, `worker` and the claim's
  `fence`. A late authority answer adds `answer` (`granted` or `refused`)
  and, for a refusal, its `code`; a late finding adds `answer` (`executed`,
  `not-executed` or `unknown`); a late policy conflict adds its `code`. A
  refusal's message and an executed finding's outcome are application
  content and are never logged. An `executed` line that repeats for one
  effect is a call that is done, on a run that waits because its reconciler
  answers slower than the lease.

A renewed batch stays with its worker. A ticket claimed behind long calls
waits for every one of them, and no other worker can take it meanwhile,
where one lease used to bound that wait. The batch size bounds it now.

**A pass that fails gives back what it did not start.** The first error a
claim meets ends the pass. Before the pass returns that error, one write
puts the claims it had not started back to `Pending` with no lease. Another
pass can claim them at once, and they stop counting against their class's
concurrency limit. The claim that failed keeps its lease, which is its
backoff: a ticket that fails every pass would otherwise be first in every
batch. That lease can be a full one, counted from the settle before the
failure. A killed worker gives nothing back, and neither does a pass whose
release fails, which is logged. Those claims wait out their lease.

A renewal and a release keep the settle's fence, and each reads the record
again when it loses its compare-and-set. A deployment that drives a fleet
handle itself has the two calls, `AgentDispatcherFleet::hold_claims` and
`AgentDispatcherFleet::release_claims`; `AgentDispatcherWorker::run_once`
uses both. A hold is spent by the settle that lands, so a worker names the
claims it still holds before each one it runs, and a claim nobody names
again is leased for at most one more lease. The `AgentDispatchClaim` a
worker was handed keeps the expiry of its claim pass; the entry holds the
lease as it stands. `AgentDispatcherFleet::is_current_claim_for` asks
whether a claim's lease is still active a given time from now, from the
handle's own copy of the record and its clock.

**The concurrency limit counts leases.** An entry counts against its class
and its target from its claim until it is settled or its lease lapses,
because the settle is what tells the record a call has ended. A batch's
claimed and unstarted tickets count too, and the batch size is the lever.
`AgentDispatchPass::concurrency_limited` is how many due tickets a claim
left at a limit before its batch filled. The claim stops counting once the
batch is full, so zero is not evidence that no limit binds.

**Pruning.** Nothing else removes an entry, so without a prune the record
holds one entry for every effect a deployment ever dispatched. An application
calls it on its own schedule:

| Call | From |
| --- | --- |
| `AgentRunEffectDispatcher::prune_fleet(before)` | A dispatch worker |
| `AgentDispatcherFleet::prune_terminal(before)` | An operator command that holds only the fleet store |

- It removes the entries that are `Completed`, `Exhausted` or `Cancelled`
  and finished before `before`. A pending, claimed or retry-scheduled entry
  is never touched, nor is a claimed entry whose lease has lapsed.
- Any horizon is safe while workers run, including one in the future: no
  effect is run again because its entry was pruned. In the workflow tier
  the three rules above mean a finished effect is never registered again.
- A prune that finds nothing writes nothing. One that loses its write reads
  again and re-applies.
- **What goes with an entry is its `last_error_code`**, the only durable copy
  of a cancelled ticket's settle reason. The horizon is how long that stays
  readable.

**Before the first prune** on an existing deployment: every node runs a build
with this change; a deployment that cancels through `AgentDispatcherWorker`
refreshes each run that holds a `Cancelled` fleet entry once on that build;
and a deployment that must prune during a roll keeps the horizon at an hour
or more. [`rakka-compatibility.md`](rakka-compatibility.md) says why.

**Watching it.** A dispatcher built `with_metrics` records its fleet's
series too. `rakka.agent_workflow.dispatcher.entries` is the record's entry
count by status; the finished statuses are what grows when nothing prunes.

Each lost compare-and-set of those five writes is counted once on
`rakka.agent_workflow.dispatcher.fleet`, under the `operation` that lost it
(`register`, `claim`, `settle`, `release` or `prune`):

| `outcome` | `detail` | The lost write |
|---|---|---|
| `reapplied` | `1`, `2` or `3` | was read again; `detail` is which re-application of that write it led to |
| `revision-conflict` | `none` | was returned under that code, the three re-applications spent |

`reapplied` with `detail=1` is how many writes were read again at all, and
`detail=3` how many came within one loss of running out. A registration
made through `register_due_effects` alone is counted only if its caller
asks `registration_lost`.

`revision-conflict` under `settle` is the one that costs something. The
ticket's outbox row is finished and its fleet entry is not: the entry stays
`Claimed`, holding its slot, until its lease lapses and it is claimed again.
What that re-claim finds depends on how the call ended:

- **A result that was delivered.** The run already has it. The re-claim
  invokes nothing and ends the entry `Cancelled`.
- **A call that spent its attempts.** The row is `Exhausted` and the run has
  not been told: on that path the fleet is settled before the run. The
  re-claim ends the entry `Exhausted` and tells the run then, a lease late.
- **A failure with attempts left.** The row is scheduled to be tried again,
  and the re-claim is that next attempt.

**A ticket whose outbox row is gone.** A fleet entry outlives its row when a
run's workflow record is purged, or when one store is restored without the
other. `AgentRunEffectDispatcher` writes nothing to the missing row: the
entry is finished as `Cancelled` with `last_error_code` `ticket-row-missing`,
and the pass goes on with its batch. A run that still holds the effect
unresolved is parked on it as `Indeterminate` under the same code, behind the
usual reconciliation checkpoint, whatever the effect's safety class. The row
was the only record of whether an attempt started, so that effect is not
invoked again until someone decides.

A lost row gets that answer however it is reached. A run puts a missing row
back whenever it settles: every command it handles and every settle pass
sends its ready effects to the outbox again, as new rows with no attempt
history, and the park is itself such a command. A settle round hands all of
its ready effects over in one call, and the workflow outbox sink loads the
run's record once for them (issue #25), so the re-send costs one read per
round, not one per effect. The fleet entry records
which row it was registered from (`AgentDispatchEntry::row_scheduled_at`),
so a claim that finds another row in its place parks the effect in the same
way and finishes the row the run put back; when one run lost several rows
together, every one of them is parked. A winding-down run that is pumped is
fenced before anything is claimed, and the fence reads the fleet record for
a ready effect that has no row: a ticket with a fleet entry once had a row,
so it is left to the claim, or parked by the fence when no claim will come,
and only a ticket the fleet never indexed is cancelled as a flush that never
landed.

Two things are not told apart. A ticket with no fleet entry, never
registered or finished and pruned, has no witness: the row the run puts back
runs as a first attempt. And an entry registered by a build that recorded no
row stamp behaves as it did before, until it finishes.
[`rakka-compatibility.md`](rakka-compatibility.md) has the cases.

**A ticket that is finished while its run still waits.** A worker that spends
a ticket's budget writes the outbox row `Exhausted`, then finishes the fleet
entry, then tells the run, and it can be lost between any two. The row then
holds what it knew: the attempt count and the last failure line. A claim that
finds a finished row under an effect the run still waits on starts no
attempt. It settles the fleet entry to follow the row and tells the run what
the row says: for an `Exhausted` row, the outcome and code its worker was
about to deliver, without the collaborator's failure reason, which no
durable record keeps. When the entry is finished too, no claim will come, and
the per-run half of a pass (`register_run`, `pump_run`) tells the run instead,
once the entry has been finished for a lease, so that it does not speak ahead
of a worker that is about to. It also parks a live run whose finished ticket
lost its row, which nothing else reaches. An ordinary pass reads nothing more
for this. The repair runs only in a pass: a deployment that pumps a run only
when something happens to it should also pump the runs that are waiting on an
effect. [`rakka-compatibility.md`](rakka-compatibility.md) has the tables.

**What is not bounded.** The record is still one record, written whole. A
prune bounds it to the live entries plus the finished ones inside the
horizon, which on a busy fleet can be megabytes. A write that is made again
is another read and another attempt to write all of it. A registration or a
claim that lost used to leave the record alone until its next pass; it now
reads and tries again within tens of milliseconds, so the same writes land
sooner and closer together. The two writes of a cancellation through
`AgentDispatcherWorker` are still one try each and are not counted. So is
the agent dispatcher's per-run write finishing an entry a cancellation
request fenced (issue #211): a pass that loses it fails as
`revision-conflict` before it claims anything, and the next pass finishes
the entry from the row the lost one left cancelled.

`AgentRunEffectDispatcher` checks a claim's lease when its pass reaches the
claim, again right after the reconciler answers (issue #212), and again
right after the dispatch authority answers (issue #207), and not again
before it marks the ticket's row `Dispatching`. A finished row is
protected at both ends: the mark and a settle each leave a row that is
`Dispatched`, `Exhausted` or `Cancelled` as it is. What is left concerns a
row that is not finished:

- A worker that stalls past its lease between the check after the
  authority's answer and its durable `Started` can still start an attempt
  on a ticket another worker has since claimed and is running. Between the
  two the dispatcher only checks the grant against the intent; it writes
  nothing and calls nothing.
- A worker that stalls past its lease between the check after the
  reconciler's answer and its first write can still act on the finding
  beside another worker. That write is the burn, the delivery of an
  executed outcome, the park, or the wind-down's cancel.
- Nothing renews a lease during a call. A call that outlives its lease loses
  its claim, and the next claim recovers the ticket as an attempt that
  disappeared, by its safety class, while that call may still be out. The
  lease has to be longer than the longest call. A claim's later attempts
  are held to that (see "A batch and its leases"); its first is not, and
  neither is an attempt of an effect that declares no `timeout_ms`, which
  is asked only whether the lease has already lapsed.
- A worker whose lease lapsed during its call still writes that call's
  result to a row that is not finished. Its failure burns an attempt, and
  can exhaust the row, under a ticket another worker is running; its success
  finishes the row under that worker. Only then is it answered
  `claim-fenced`. If the fleet fenced the run meanwhile and the row was
  settled, by the per-run sweep or by the workflow tier, the worker's
  success finds the row finished. On a winding-down run the settlement
  parks or cancels the call at once, so the worker's result is then
  refused, and the call stays as the settlement left it (issue #211).

## Goals: finite and continuous

A goal has no entity of its own. The root task carries the goal contract —
owner, objective, success criteria, budgets, allowed references, evaluator,
escalation — and every goal transition commits in the same compare-and-set as
the task transition that decided it. A finite goal becomes `Satisfied` only
through the configured evaluator's assessment of the current criteria revision
against durable evidence; an agent may propose completion, and with an
evaluator configured that proposal has one door. An evaluation the
deployment's spec gates opens its gate in the `EvaluateGoal` command's own
transition: a `SecurityAuthorization` when the spec requires authorization,
with or without a checkpoint, else an `Approval`. A human review always opens
one, and takes its verdict from that gate's grant. The command moves neither
the run's status nor its phase.

An evaluation is also checked for room (issue #259): the run needs room for
the largest result the evaluation's cell can receive, an
`AgentGoalEvaluationRecord` of at most
`AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` (16 KiB), and `EvaluateGoal` is
refused `run-state-no-room` when it has none. Each evidence item's artifact
reference is held to 2,048 bytes (`AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES`). The ways a result over budget is refused, and the room
check itself, are in the Memory section.

**When a finite goal's budget runs out,** its exhaustion policy decides.
`Terminate` ends the goal and its root. Under `Park` or `Escalate` the goal
waits for a person, and its root lets the spent run go and stays open (issue
#254). A `ResumeGoal` with a top-up then starts a new run, which does the work
from the beginning.

- **Each new run spends an assignment.** When `max_assignments` is used up, a
  top-up could start nothing, so the root ends `run-failed` at once, and its
  goal with it.
- **No top-up grants time, or more calls at once.** A run that passes either
  time limit, or has a limit of zero on calls at once, ends its root.
- **No top-up widens the agent.** A run stopped at its agent's cap (issue
  #257) ends its root `run-failed` without asking the policy, and its goal is
  decided `execution-failed`. The agent's figure holds every run, the one a
  top-up starts included. So when the goal parks because its own ledger is
  empty and a person tops it up, the next run is still held to its agent's
  figure: if that figure is the real limit, the run stops at its cap and the
  goal ends `execution-failed`. Widen the agent by republishing its
  definition, and admit it again if it works unattended, rather than only
  topping up the goal. The task's snapshot and its node in the goal view tell
  the two cases apart: `agent_cap_stop` is set only when a per-run cap
  stopped the run, and `cap_stop_bound_by` says whose: when it is `Agent` or
  `Both`, widen the agent; when it is `Deployment`, the deployment's gate holds
  the figure.
- **The old run's children are cancelled** as it ends (issue #337), whether or
  not a top-up follows. The new run neither waits for them to stop nor reads
  them, and may delegate the same work again. So work can still be done twice:
  a cancel does not undo what a child has done, or stop a call it has already
  sent. To see how they ended, list them before the top-up: once the new run
  is assigned, the goal view follows that run and no longer shows the old one
  or its children. After that, the `AssignmentReleased` row in the task's
  history still names the old run and its agent, and that run's snapshot lists
  the children.

**A decided goal ends a root that has no run** (issue #254). A decided goal is
assigned no new run, so an agent-owned finite root that holds no assignment
ends `Cancelled`, whatever the decision was. Its reason is `goal-<code>`, such
as `goal-criteria-not-met`, and the goal keeps its own decision. A root that
never had a run, or whose spent run was let go, ends on its next settle pass. A
root with a run is left to that run, and a human-owned one to the person who
submits its result, unless the goal was cancelled or expired, which ends any
root.

An agent-owned continuous root ends the same way once nothing is out on its
ledger (issue #273): its own run, if it had one, has ended, no epoch runs, and
no assignment is still only offered. The decision retired its gate, so no epoch
can come, and its own ended run does not end it. When the ledger is already
empty, the decision ends it as it is recorded: in the decision command's settle
pass or, when the goal names an evaluator, in the delivery of the run's
evaluation report, which a run still owes after it has ended. Otherwise the
delivery that takes the last budget home ends it: its run's end, or the last
epoch's result. When the end lands in a delivery, what it owes, the cancel to
its run and its dependents' outcomes, goes out on the root's next settle pass,
which the rule under step 7, Terminal, asks a host for. A settle pass whose own
later steps empty the ledger, such as one that settles a refused epoch
creation, ends it on the next pass. So does one that first takes back a waiting
handoff whose run has already ended (issue #274).

**Under an evaluator, an epoch's verdict decides a continuous goal** (issue
#293). An evaluation decides a goal on its criteria only when it comes from a
run the root can vouch for. For a finite goal that is the root's own assigned
run. A continuous goal's work is its epochs, and an epoch's run may evaluate
the goal too. So an agent-owned continuous root whose own run has ended, and a
human-owned continuous root, which never has a run, can still be decided on
their criteria.

- **The epoch keeps the verdict.** Its run reports the evaluation to the epoch's
  task, which keeps it while the epoch is open: the last one, if the run
  evaluates more than once. An epoch that has ended refuses a report, since its
  run is no longer assigned (`task-goal-evaluation-forged`). A verdict that would
  leave the epoch less than its growth reserve is refused `task-state-too-large`,
  and nothing is kept, not even an earlier verdict it would have replaced, so
  the goal is never decided on a verdict the evaluator superseded. A kept
  verdict can still leave the epoch no room for a large result: the epoch then
  fails, and its verdict still decides. An epoch cannot see whether its root
  can use the verdict, so this cost falls on the epochs of a root with a goal
  binding and no goal record too, and that root turns every verdict down.
- **Both outcomes are terminal.** `NotSatisfied` from an epoch ends the
  continuous goal `Unsatisfied` for good, and an agent-owned root is then
  cancelled `goal-criteria-not-met`. An epoch run that evaluates after each
  epoch must return `AgentGoalEvaluationFinding::Refused` for "not met yet, keep
  working", as `AgentGoalEvaluationOutcome` says; the run's `failed_evaluation`
  then shows the code it refused with (issue #294). A goal with no evaluator
  configured is decided by an epoch's verdict too, as by its root's own run's.
- **The root decides when the epoch's result arrives,** through the same fences
  as its own door: criteria revision, evaluator, required evidence, and room. It
  decides before the epoch's settlement reads the goal, so the decision retires
  the gate, no parked wake is promoted, and no stagnation action is taken. An
  agent-owned root then ends as described above, once nothing is out. The goal
  of a root that has already ended, such as a human-owned root whose person
  submitted its result while an epoch was out, is decided too; the root stays
  as it ended.
- **A verdict never refuses the result it rides on.** The root turns one down
  when it judged criteria since revised, names another goal, comes from another
  evaluator than the goal's, lacks evidence the criteria require, does not fit
  the root, fails to decode, comes from an epoch the root holds no budget out
  for, reaches a goal already decided (common when epochs overlap), or reaches a
  root with no goal record. The goal stays as it was, the result
  settles the epoch as it would with no verdict, and the root's `epoch-settled`
  history row ends ` verdict-refused <code>`. It is also logged as a warning
  that carries the code and no tenant, task, goal or wake id. On a goal already
  decided the line is at debug level, because no verdict is waited for.

**Creation refuses an evaluator no run can reach** (issue #293). A human-owned
root that names an evaluator and has no epochs, a finite one or a continuous one
with no epoch spec, could never be decided on its criteria, so its creation is
refused `task-goal-evaluator-without-run`, by command and by creation exchange.
One gap remains: a human-owned continuous root whose person submits its result
before any verdict lands, with no epoch out, is `Completed` with its goal still
`Active`. An ended root admits no epoch, so no verdict can come; a cancel, a
decision that needs no evaluation, or a deadline still ends that goal.

**A task whose goal is decided cannot be handed off** (issue #274). The target
could never be assigned, so the task refuses the handoff with
`handoff-goal-decided`. The run is told and carries on, and the task ends with
it: `Completed` if it proposes a result the task accepts. A handoff can also be
waiting when the goal is decided, because its target cannot be offered the task
yet: the goal is parked, as a suspended continuous goal is, or the task was made
to depend on another after its run began. That handoff resolves refused under
the same code, and the task goes back to the run that made it. A target already
offered the task still answers for itself. A decision that ends the task, a goal
cancelled, retired or expired, still cancels it, handoff and all.

A continuous goal executes as bounded **epochs**. The wake controller derives
one `AgentWakeId` per logical occurrence — from a schedule, an event, a
callback, or an A2A trigger — and admits at most one child epoch task and run
for it; concurrent triggers coalesce while one epoch owns execution, a downtime
backlog admits one coalesced representative, an obsolete schedule revision is
fenced, and a pod, actor, or dispatcher restart never creates a wake by
itself. Failure backs the goal off through durable re-wakes and escalates into
suspension; an exhausted goal window defers to the window boundary. An
occurrence whose epoch the goal's own ledger cannot pay for is deferred too,
and no epoch is created for it: it is admitted when an epoch still out returns
the budget, and where no epoch holds any, the goal's exhaustion policy decides. Between
every wake, admission, epoch, and result the controller, task, and run may
passivate. Three things reactivate them, and nothing else: the wake scanner
over the durable timer index for a scheduled occurrence, an `AdmitWake` command
at the task for an event, callback, command, or A2A-trigger occurrence, and the
courier re-driving an owed exchange at its receiver — a restart by itself never
does.

An epoch is a finite task, so it ends with its run (issue #254). One whose run
failed, with no retry left, reports `Failed`: its place frees, and the failure
counts toward the backoff and the escalation. One whose run was cancelled only
frees its place. The goal's root is the exception: if a run of its own fails,
the root stays open and goes on admitting epochs while its goal is undecided.
Once the goal is decided, the root ends when nothing is out on its ledger (issue
#273).

An epoch's definition must be agent-owned (issue #238): an epoch is a child
task and run, and only an agent-owned definition has a run. Creation refuses
a continuous goal whose epoch definition is not, with
`task-epoch-not-agent-owned`, whether it is created directly or delegated.
The root itself may be human-owned. A goal an earlier build created with a
human-owned epoch definition admits no further epoch, as a goal that
declares no epoch admits none. A delivery that would admit an epoch is
refused with the same code and records nothing, and the wake scanner keeps
it pending. A delivery the goal would not admit anyway, such as one barred
by a retired gate, is recorded as before. An epoch's result, a hand release,
a resume and an activation still apply, but promote nothing into the place
they free, as an ended goal's release does. An epoch already running runs to
its end, an occurrence already parked stays parked, and the root stays open
until a `Cancel` ends it, or, once no epoch runs, its epoch agent's terminate
does. A host stops scheduling such a goal and cancels it. A goal with no
epoch spec is unchanged: its admission answers `task-epoch-undefined`.

A continuous goal whose epoch agent is terminated ends in one of two ways
(issues #231 and #236). Each reads the epoch agent, and a terminated one
cancels the root, which retires its wake gate. From then on no wake admits
an epoch.

- **While no epoch runs,** the root's settle pass reads its epoch agent. That
  is a paused goal, a `Proposed` one, an `Active` one no trigger wakes, and
  one between epochs. A host's sweep runs that pass, and so does every
  command to the root. A human-owned root reads it even when it is the
  root's own assignee.
- **While an epoch runs,** the root reads its epoch agent when it accepts a
  result that reports `Cancelled`. An epoch admitted for a terminated agent
  is cancelled by its own assignment decision before anything is
  dispatched, so its result is how a busy root learns of the terminate.

A wake reads no agent, and the settle pass that ends its command reads no
epoch agent while an epoch runs. An agent-owned root's settle still reads its
own agent, as every agent-owned task's does. A wake that admits an epoch, or that coalesces or
pends behind a running one, finds an epoch running there, so wakes stay
read-free while an epoch runs. A wake that commits while none runs, such as
one a paused gate holds, ends with a settle pass that reads the epoch agent
once. A wake an open root refuses outright ends with no settle pass and
reads nothing. A wake answered as a duplicate, or one an ended root refuses,
runs the settle pass before it answers (issue #277), and reads what that
pass reads. An idle root's settle reads one agent and
writes nothing while that agent is active. An occurrence released by hand
with `CompleteWakeOccurrence` while its epoch runs empties the running list,
so the root reads then. A terminated agent's live epoch still ends through
its own settle step.

**A closed gate is left alone.** Once a goal's gate is retired or expired,
no epoch can be admitted again, so the epoch agent no longer bears on the
root, and neither way reads it. A goal its criteria decided retires the gate.
A human-owned root is then left to the person who submits its result, and an
agent-owned one to its own run while that run is live. Once nothing is out on
an agent-owned root's ledger, the decided goal ends it (issue #273).

So wakes after the terminate are admitted as before until the root cancels
itself, at its first idle settle or its first accepted cancelled result. A
cancelled result reaches the root later than the terminate, through the
epoch's courier, so for a root with an epoch running the bound is not the
first wake:

- **Under the default overlap policy** (`ForbidAndCoalesce`), the wakes that
  come while an epoch is active coalesce into one pending occurrence. The
  cancelled result's own transition releases the wake and promotes that
  occurrence, when one is pending, before the root reads its agent. So one
  more epoch is created, and it cancels itself the same way.
- **Under `Parallel`,** each wake within the concurrency bound admits its own
  epoch.
- **A crash or a failed read.** A crash between the result and the read
  leaves the root open, and so does a failed read. The root is idle then
  unless the result's own release promoted an occurrence coalesced behind
  its epoch, or another epoch runs under `Parallel`. An idle root's next
  settle pass ends it, and a wake that comes before that settle is admitted
  the same way. A root that is not idle waits for the next cancelled
  result.

A completed or failed epoch's result reads no agent. When it releases the
last running epoch, the root is idle after it, and its next settle reads. An
agent-owned root is also ended by its own agent's terminate, on its settle
pass, as any task is. When its epochs go to a different agent, its settle
reads that one too while no epoch runs, and a terminated one cancels the
root and its own run, while the root's own agent is active.
`Create` reads no epoch agent, so a root is created even when its epoch
agent is already terminated, and its first settle pass ends it.

A failed read of the epoch agent on the settle pass skips that step, with a
warning that carries the error's code and no tenant, task or agent id. The
next pass reads again. The settle pass's cancel is not counted on
`rakka.agent.goal.lifecycle`, as no request the settle pass makes is. A
cancel on accepting a cancelled result is counted.

**A refused epoch creation** (issue #246). An admitted epoch is created at
its own derived task scope, and its target can refuse the creation: another
task already lives at that scope, say, or the creation fails validation. The
root settles a refusal as a failed epoch that consumed nothing. It releases
the occurrence, returns the epoch's budget to the goal's ledger, records an
`epoch-settled` history entry whose detail is `creation-refused <wake>
<code>`, and counts the failure toward the goal's failure streak. So the
backoff holds the next occurrence until its re-wake, which the same pass
parks, and an escalation threshold suspends a goal whose target refuses every
epoch. A root that has already ended, because a person submitted its
result, takes the settlement alone, as it takes an epoch's result: the budget
comes back and the place is released, and no streak is counted. The refusal
is counted on `rakka.agent.epochs` as `refused` and logged
as a warning that carries its code and no tenant, task, goal or wake id; its
message is not kept. Before this, the root kept the place and the budget for
good, and the goal admitted no further epoch.

The settlement is a step of the root's settle pass, after the reply drive. It
finds its work through the budget the root reserved: each epoch's escrow
child still open whose creation the root's exchange log holds as refused.
That covers a refusal this pass settled, one a pass that failed after its
drive left behind, one an earlier build settled and left stuck, and one whose
occurrence an operator released by hand with `CompleteWakeOccurrence`, which
frees the place but not the budget. Settling a refusal returns its child, so
each is settled once, and a root with nothing to settle writes nothing. The
step stops before it settles more refusals than one transition may record
history for, and the next pass settles the rest.

The target answers `accepted`, with the task's current outcome, when the task
already at the epoch's scope is that root's epoch for that wake: the same
parent, goal and wake. A creation re-driven after the target's exchange
journal has forgotten its first delivery is therefore not refused while its
epoch runs. Any other task at the scope is refused `task-already-created`, as
before.

**One case stays stuck: a refusal older than the root's last 64 settled
exchanges** (`AGENT_EXCHANGE_LOG_CAPACITY`). The root no longer holds the
answer, and an open escrow child alone does not prove a refusal. A hand
release frees the place there, and the budget stays reserved.

**The record's bound in the wake path** (issue #248). A task's record is
bounded at 32 KiB (`AGENT_TASK_MATERIALIZED_MAX_BYTES`), and admission keeps
9 KiB of that in reserve (`AGENT_TASK_STATE_GROWTH_RESERVE_BYTES`) for the
growth an admitted task can still make. A continuous root's epochs and wake
deliveries hold only the wake controller's growth to that reserve. A
transition that adds an occurrence, by admitting, promoting or parking one,
must leave the record within the bound less the reserve. Four are checked
against the full bound instead: an epoch's result, a hand release
(`CompleteWakeOccurrence`), the settlement of a refused creation, and a
delivery answered without adding an occurrence, such as one a retired gate
bars or a coalesce that replaces a parked occurrence. So a root that
something else took past the reserve line, such as a goal decision with
large evidence, still takes its epochs' results, frees their places and
gets their budget back, and a cancel waiting on them finishes. A release
whose promotion would not fit within the reserve applies without it: the
place frees, and the occurrence stays parked. An admission or a park that
does not fit is still refused `task-state-too-large`, and the wake scanner
keeps that delivery pending. A later delivery tries the parked occurrence
first, so while the record stays that large it is refused the same way.
While another epoch runs, its result or its hand release makes the record
smaller and tries the parked occurrence again; once none runs, nothing in
the wake path makes it smaller. A delivery's occurrence is measured against
the reserve where it is added, before the goal projections, because what
those record, such as the park or termination a spent goal's exhaustion
policy makes, is growth the reserve keeps room for; the whole delivery is
then checked against the full bound. The goal's other commands, such as a
schedule update, a resume, an activation or a criteria revision, keep the
reserve as before. Before this, a root a goal decision took past the line
refused its running epoch's genuine result, which is never sent again, so the
epoch's place and budget were held for good.

**A result an older build refused for the root's size** (issue #248). The
root keeps the refusal it answered, not the result, so it cannot know what
such an epoch spent. The settle-pass step that settles refused creations
also settles these: an epoch's escrow child still open whose result the
root's exchange log holds as refused with exactly the code
`task-state-too-large`. Any other refusal is left alone. The step settles
the epoch as cancelled, which neither grows nor resets the failure streak,
and charges it the child's whole allocation: each bounded dimension at its
allocated amount, and an unbounded one at nothing. As with any settlement,
the place is released when it is still active and the budget comes back, so
a cancel waiting on the epoch then finishes, and a root that has already
ended takes the settlement alone. An `epoch-settled` history entry records
`result-refused <wake> task-state-too-large`, and the settlement is counted
on `rakka.agent.epochs` as `stranded` and logged as a warning that carries
the code and no tenant, task, goal or wake id. The result, if it ever
reaches the root again, is answered from the log with the stored refusal
and changes nothing.

The charge assumes the worst. A delegated root's report upward overstates its
consumption by at most that epoch's allocation. On a live goal, when the
charge leaves the goal's ledger short with an occurrence waiting, the goal's
exhaustion policy runs in the same settlement, as it would had the epoch
spent its whole allocation, and parks, escalates or terminates the goal. A
goal a decision has settled, which is how a root is usually taken past the
line, is not asked about exhaustion.

The repair holds while the refusal is among the last 64 exchanges the root
received (`AGENT_EXCHANGE_LOG_CAPACITY`). Commands and wake deliveries do not
move that window; later epoch results, goal evaluations and other exchanges
the root receives do. A refusal older than that stays stranded: a hand
release frees the place, and the budget stays reserved.

An operator asking what a goal or run is doing gets an **authoritative
operational snapshot** from the durable record, with the revision it read,
correct while every telemetry path is down. Each pending effect names its
target (`tool:{tool id}` for a tool call), when it was handed to the sink, and
its last error code and reason; each open checkpoint names the effect it gates,
the decisions it allows, and its summary. A run snapshot's `next_wake` is the
earliest instant the run's timer command will act on: the earliest deadline
the run's checkpoint timer will act on (`AgentCheckpoint::next_timer_deadline`)
or the instant a time limit ends the run (`time_limit_at`, issue #257, under
Budgets), whichever comes first. An expiry counts, except on a
reconciliation checkpoint, which never expires. An SLA due time counts only
while the checkpoint is `Open` and names an escalation target, so a due time an
escalation has spent is not reported. A person can escalate only a
reconciliation checkpoint, which carries no expiry, so after a person's
`Escalate` that checkpoint adds nothing to `next_wake`. On an ended run a
checkpoint not bound to a memory promotion or claim append adds nothing either,
because the timer leaves it alone. A run's end closes every other approval and
authorization, so what is left is a reconciliation checkpoint parked on a call
of another kind: a run whose result is accepted while a goal evaluation's
outcome is unknown ends holding one, and no decision answers it. A deadline
or a time limit that has passed but that no timer has fired yet is still
reported. The checkpoint views keep `due_at` and
`expires_at` as the record holds them. The session view by `AgentRunId`
joins that snapshot with retained decision events and trace segments, exposes
its own lag, and is a projection, never a second state machine.

**A failed goal evaluation or memory promotion stays readable** (issue #294).
Neither ends the run, and a finished effect can leave a live run's record at
its next turn, so the run keeps the last failure of each kind until it commits
the next one of that kind. `failed_evaluation` and `failed_promotion`, in the run
snapshot's `collaboration` and on the run's node in the goal view, name the
effect, its status, its error code and reason, and when it failed:

- an evaluator that answers "not met yet"
  (`AgentGoalEvaluationFinding::Refused`) is `failed` under its own code;
- one whose attempts were spent is `exhausted`. If it answered with an error,
  the code is `dispatch-collaborator-failed` and its own code is in the reason.
  If a dispatcher was lost during the last attempt, the code is
  `dispatcher-lost-after-started` and there is no reason;
- one that is not wired is `failed` under `evaluation-executor-missing`, and a
  promotion with no executor under `memory-promotion-executor-missing`.

Match the `effect_id`: the failure is not always of the effect sent last. A run
can have several promotions out at once, and only the last to fail is kept. An
evaluation of unknown outcome does not stop the run from committing another, so
it can fail, by a person's decision, after the newer one was sent. An effect
that is still out is among the snapshot's pending effects.

## Working with other agents

- **Delegation** is a run-state cell plus an A2A send effect: the child task
  and run identities are derived, so a replayed send converges on the one
  child or answers an explicit conflict, and the parent task's identity and
  ownership never change. Depth, fan-out, descendant, concurrency, budget, and
  cycle ceilings fail closed and are charged once across coordinator loss.
- **Fan-in** groups a fan-out's members into one durable cell resolved when
  every member has a disposition; child results arrive as an exchange, and the
  root resumes its model deterministically from the resolved group.
- **Workflow tools** invoke a compiled workflow as a child by a derived
  invocation id that is also the child run id and the deduplication key, so a
  replay adopts the same child and its internal effects run once. The host
  reports the child's end, and what its model calls used is charged to the run
  that called it (under Budgets).
- **Cancellation, deadlines, and revocation** propagate durably down the tree
  through cancel exchanges and effects, never claiming a started effect
  stopped: a child with an ambiguous consequential effect stays nonterminal in
  reconciliation, and the root finalizes only after its ledger closed.
  - **What a run's end does to its children.** A cancelled run, a run that
    fails on a call, a run whose budget is spent, in any dimension, and a run
    whose result its task rejected as often as it allows
    (`max_result_rejections`) each cancel every child task and started
    workflow they have not seen settle. A child gets its parent's reason, and
    passes it on to children of its own. A run whose result was accepted
    leaves them working.
  - **What waits for what.** A cancelled or failing run ends after its
    children have. One out of budget or out of rejections does not wait for
    them (issue #337): it ends `Failed` as soon as the calls it sent are
    known, as `budget-exhausted` or `result-rejections-exhausted`, and its
    children end cancelled after it. A workflow's
    cancel is a call the run sends, so with a workflow still working the run
    first shows `Cancelling`, and ends once that cancel is answered or has
    failed. If the cancel's outcome is unknown, the run waits in
    `WaitingForReconciliation` for a person. A workflow whose tool does not
    support cancellation does not hold such an end up: it works on, and the
    run records that it could not be asked.
  - **Stragglers.** A fan-in that resolves early chases the members it left
    behind with a cancel. A straggler's workflow cancel that fails, because no
    executor is wired, the executor refuses, its retries are spent or a person
    abandons it, leaves the live run going: the child is left to report on its
    own, and the goal view shows the cancel's status and error code beside the
    invocation (`cancel_status`, `cancel_error_code`).
  - **A continuous goal.** A cancel closes its wake gate at the request,
    whether or not its control task holds a goal contract: the epochs already
    admitted run to their ends, and no further one is admitted.
- **Handoff** transfers the same `AgentTaskId` to another agent: the source run
  is fenced, one target run is created, `HandedOff` is recorded strictly after
  the target's durable acceptance, and no session or private memory travels.
- **Teams** post tasks to a board; members claim them atomically through the
  A2A surface, a claim drives the assignment under an epoch fence, and stale
  commands fail closed. Terminal tasks close their board entries.
- **Moderated conversations** run bounded rounds with a designated turn owner;
  a replayed turn is absorbed by a dense ledger, and participant, round, turn
  owner, transcript, and budgets recover across passivation.
- **Human-owned tasks** complete through authenticated, deduplicated
  submissions and unblock their dependents; a failed one propagates its
  declared dependency policy.
- **Capability envelopes** gate all of it: board membership and a participant
  roster are trusted wiring, never authority, and an agent whose definition
  does not grant `Team` or `Moderation` is refused at the operation it spends
  that capability on.

## Stopping an agent

An agent is stopped by `Suspend`, which a `Resume` undoes, or by `Terminate`,
which is final. The dispatch authority reads the agent's lifecycle before
every attempt. A stopped agent starts no new work, but its wind-down still
sends what it owes (issue #231):

- **A workflow cancel** passes for a suspended or a terminated agent. It asks
  work the agent was earlier authorized to start to stop, and exercises no new
  capability. That holds whether a wind-down or a fan-in's straggler chase
  committed it.
- **A compensation** passes for a terminated agent, which has no later chance
  to run it. A suspended agent's is refused as transient
  (`agent-dispatch-suspended`), so the dispatcher defers it, spending no
  attempt, until a resume or a terminate.
- **Every other call** is refused: as transient for a suspended agent, which
  defers it, and definitively for a terminated one. The checks after the
  lifecycle one still apply to the two that pass.

This is the rule of `AgentToolAuthority::authorize`, which `AgentEntityAuthority`
wraps. A custom `AgentDispatchAuthority` decides for itself.

**Suspending an agent ends nothing.** Its tasks stay assignable, and its runs
and compensations wait for the resume.

**Terminating an agent ends its work.** Nothing indexes an agent's tasks or
runs, so each task notices on its own settle pass, a command's or a sweep's.

- **A task** reads its agent's lifecycle there. The agent is the current
  assignment's, or else the assignee, and none is read while a handoff or a
  board claim is unsettled. A terminated agent cancels the task with
  `CancellationRequested { reason: "agent-terminated" }`. That is the request
  a `Cancel` makes, so the run is told to cancel, and the task ends
  `Cancelled` once its ledger closes.
  - A task that awaits assignment is cancelled by its assignment decision
    instead, which reads the same agent.
  - A pending handoff's terminated target, or a board claim's terminated
    claimant, is not the task's own agent. It is still refused
    `agent-not-active`, so the task goes back to its source or the board
    entry reopens.
  - A reason recorded first, a goal decision's or a cancel's, is kept.
  - A failed read of the agent skips the step for that pass, with a warning
    that carries the error's code and no tenant, task or agent id.
- **Its run** winds down as a cancel does. Approvals and authorizations close,
  a reconciliation checkpoint stays for a person, and delegated children are
  chased with the same reason. So a child ends `agent-terminated` even when
  its own agent is active.
  - **A run whose own dispatch is refused first,** because its own agent is
    terminated, winds down the same way, whatever the kind. Before, most
    kinds failed the run, and a few, such as a memory promotion or a fan-in
    member's send, left it live. The default authority's refusal,
    `AgentAuthorityRefusal::agent_terminated`, carries the lifecycle marker
    `agent-lifecycle` beside the code `agent-terminated`.
  - **The run keys on the two together.** A delegation to a terminated agent
    is refused under the same code with no marker, and stays a failed
    delegation.
  - **A refusal of a generation that may already have started** still parks
    for reconciliation.
  - **A run already winding down** keeps its reason.
- **`Create`** refuses a terminated assignee with `agent-terminated`, and
  commits nothing.
- **A continuous goal** ends on its root's next settle pass while no epoch
  runs, or through its next cancelled epoch while one does ([Goals: finite
  and continuous](#goals-finite-and-continuous)). A paused or `Proposed`
  goal, and one no trigger wakes, end the first way.

The task's `terminal_reason` and snapshot carry `agent-terminated`. Its
cancellation and terminal history entries, and a parent's delegation report,
carry the reason's code, `cancellation-requested`, as for every cancel. A
root's goal record, when this cancel decides it, is decided
`root-task-cancelled`, and its `goal-decided` history entry says `cancelled
root-task-cancelled`. So a reader deciding whether an agent's work has ended
reads each task's status.

## A deployment's work gate

A deployment can decide whether new work starts, and under which ceilings,
before a task assigns a run (issue #305). It supplies an `AgentWorkGate`, whose
`admit` is given an `AgentWorkRequest` and answers an `AgentWorkAdmission`:
`Start { ceilings }` or `Hold { code }`. The request names the task scope, the
agent and the work's origin, and nothing else. No task content, input or
credential reaches the gate. The origin is an `AgentWorkOrigin`: `root` (a
task's first assignment, and a retry after a failed run), `delegated-child`,
`epoch` (a continuous goal's next epoch), `handoff-target` or `team-claim`.

The gate is optional. With none wired, a task decides exactly as before.

**What a gate must keep.** The gate may be asked any number of times about the
same work: a held task on every settle pass, a creation that holds by its
command and again by the settle pass that follows it, a refused
`CreateUnlessHeld` twice, and a decision again after it lost a write race. An
answer decides one attempt and promises nothing: a `Start` can still be refused
by the task's budget check. So answer from what the deployment has recorded, and
never count, reserve or debit anything on an answer; a gate that counts each
`Start` counts the same work several times. The hold code is stored on the task
(`last_refusal`) and in its history, and an error's message is returned to a
`CreateUnlessHeld` caller, so neither may carry credentials or personal data.

**When the task asks.** On both paths that can assign work: a command, and the
settle pass, which an exchange delivery also reaches. It asks only when the
answer could change the decision: the agent's own facts already admit the work,
the task has an assignment left, and a pending team claim's member holds the
team-coordination capability. A decision that steps 1 to 3 below settle is made
without asking, so a gate that cannot answer never delays it: an exhausted task
still ends, and a pending handoff or claim on one still resolves. A command
judges this from the record before its transition, so it can ask about work the
transition leaves waiting; that answer is not used. A plain `Create` that
declares a dependency is not asked: the task is created waiting on it, and
nothing is decided (issue #315). A human-owned task, and one with no assignee,
is never asked. The decision runs in this order, and the first step that settles
it wins:

1. The agent's own refusals, such as a suspended or terminated agent.
2. The team-coordination door.
3. Assignments exhausted.
4. The gate. A hold ends the decision here.
5. The budget check, against the ceilings the gate composed.
6. The assignment, with the cap.

**A hold assigns nothing and spends no assignment.** The task records
`last_refusal` as `work-held` (`AgentAssignmentRefusalReason::WorkHeld`), with
the gate's code as the detail. It is recorded once, and again only if the code
changes. The task stays waiting and asks again on every settle pass; a held
task's pass writes nothing while the answer is the same.

- The code is 1 to `AGENT_WORK_HOLD_CODE_MAX_BYTES` (64) bytes of `a-z`, `0-9`
  and `-`. Anything else is a fault (below).
- The goal's exhaustion policy is not consulted, so a hold never fails or
  decides a goal. A goal deadline still ends the task, and a terminated agent's
  task still cancels.
- A pending handoff resolves refused `work-held`, so the task goes back to the
  source's run, which takes the refusal as its tool result. A pending team
  claim resolves refused `work-held`, so the board entry reopens. The refused
  claim still spends one of the task's claims (`max_team_claims`), and the
  unclaimed wait (`max_unclaimed_millis`) starts again from the refusal, so a
  hold that outlasts many claims can use up the task's claims.

**A start narrows the run's budget.** `Start { ceilings }` is an
`AgentBudgetCeilings`. The task takes the minimum of each dimension of the
agent's own ceilings and the deployment's (`AgentBudgetCeilings::narrowed_to`)
in the run's grant, in its limits and in its cap, so the deployment's figure
binds each run the way the agent's per-run cap does (issue #257, part 4). A
run whose agent states no figure takes the deployment's. A task that waited
takes the cap in force when it starts, not when it was created, and a retry
after a failed run is asked again and takes the current cap. A start whose
ceilings leave nothing to spend still assigns the run; its first model call is
stopped before it goes out, and nothing is spent.

**A cap stop says whose cap it was.** The stop is `agent_cap_stop`, as before
(issue #264). Beside it, `cap_stop_bound_by` on `AgentTask`, the task snapshot
and the goal view's node is an `AgentRunCapBinder`: `Agent` (the agent's ceiling
cut the run), `Deployment` (the gate's did) or `Both` (they were equal). A build
with issue #305 sets it whenever `agent_cap_stop` is set. The task stores it
only for `Deployment` and `Both`; a snapshot from a build before issue #305
reads as `None`, which means the agent's. A person deciding whether to widen the
agent or ask the deployment reads it.

**`CreateUnlessHeld` refuses work at creation.** The command
`AgentTaskEntityCommand::CreateUnlessHeld { operation_id, creation }` is
`Create`, plus the gate is asked for every creation that has an assignee and a
definition that is not human-owned, whether or not the agent is suspended or
the creation waits on dependencies. A terminated assignee is refused
`agent-terminated` first, as for `Create`. A hold refuses the creation
`work-held` (`AgentTaskError::WorkHeld`) and commits nothing. The replay probe
and the already-created answer come first, so a replay of a creation that
committed answers its first result and an existing task answers
`task-already-created`, with no ask. A refused creation is re-answered once
against durable state, so the gate is asked twice. With no gate wired it is
`Create`. A sharded caller sees `Rejected { code: "work-held" }`, with the
gate's code only in the message.

**A fault skips the decision and fails nothing, except at creation.** A gate
that returns an error (`AgentWorkGateError`, its message bounded to
`AGENT_TASK_DETAIL_MAX_LENGTH`) or a hold code out of bound is a fault. A
command commits undecided, a settle pass returns its progress and runs every
later step, and an exchange delivery replies. A recorded hold stays on record.
The next settle after the gate recovers decides. Only `CreateUnlessHeld` fails,
with `AgentTaskError::WorkGate` and the code `task-work-gate-failed`, and
commits nothing.

- **A command commits undecided only if the decision it skips would fit** (issue
  #313). Before it commits, the command makes that decision on a copy, as if no
  gate were wired, and when it would assign a run, checks that the record would
  still leave 1 KiB under the 32 KiB bound for the ceilings a later `Start` adds
  (481 bytes at their widest). If not, the command is refused
  `task-state-too-large` and commits nothing, as it would be with no gate;
  committed, it would leave the settle pass a decision that can never fit, and
  that pass would fail on every attempt. Every command that reads the gate
  checks this: a creation, a dependency declared or resolved, a handoff, and a
  goal's activation or resume. A task's first assignment always has room, since
  admission keeps the growth reserve for it, so the check meets a handoff, or a
  later assignment on a record that has grown.
- **A task's fault is logged once until the gate answers about it** (issue
  #315). Its first fault logs a tracing warning naming the tenant, the task, the
  agent and the origin, never the gate's message; its later faults log the same
  at debug, until the gate gives a usable answer about that task. An answer
  about another task ends nothing, so a gate that fails for one tenant and
  answers for the rest still warns once per failing task. A warning stands for
  15 minutes: a task still faulting after that warns again, so a long outage is
  reported again, and a task that ended mid-outage stops holding a place. The
  record is the gate value's: every task entity wired with the same `Arc` shares
  it, however many facades a deployment builds, and it names at most 1,024 tasks
  at once, past which a task's first fault logs at debug too. Every fault counts
  once on `rakka.agent.work_gate.faults`.

**A delegated child** is asked as `delegated-child`. A held child leaves the
parent's delegation `ChildCreated` and the parent run waiting, not failed.
During a fault the child is created undecided and starts after the gate
recovers. A held child, like a held epoch, is asked again only when the host
settles that task, whose id is derived, so a host must settle children and
epochs as well as roots.

**Testing.** `rakka_agent::testkit::ScriptedWorkGate` records each request and
answers from a script (a `ScriptedWorkAnswer` per origin, else a default), and
`InProcessTaskEntityTransport::install_work_gate` wires it.

## Memory

Memory is context, never the correctness source: an empty, lagging, or
unavailable store degrades a turn's context and cannot make a run resume
incorrectly.

- **Session memory** is scoped `(TenantId, AgentId, AgentRunId)`, append-only
  with idempotent operation ids, and isolated by both agent and run. A
  tool-result entry names the tool that produced it and the effect whose
  outcome it records — provenance, never authority — so claims and
  promotions can be derived from durable session memory by tool. An entry
  holds at most 8 KiB once serialized. Text that would not fit is cut, and
  the entry carries `text_truncated: true`; an entry whose text was not cut
  does not carry the field.
- **Context snapshots** are immutable and persisted before every model effect;
  a retry reuses the snapshot, so drift in a store or an index cannot change a
  retried model input.
- **Agent-private long-term memory** is scoped `(TenantId, AgentId)`,
  promoted from session memory through a checkpoint-gated executor — by
  sequence window and, optionally, by role — and ranked for retrieval by a
  retriever (pgvector in `rakka-agent-postgres`). A promotion or a communal
  claim append is not new work but a copy of work already recorded: neither
  is fenced by a wind-down, neither holds a slot under the run's limit on
  calls at once nor counts against its limit on attempts (issue #257),
  neither is among the effects a turn waits on —
  one committed beside a turn's in-flight tool never holds the turn open,
  and its outcome never rests one — a failure of either stays on the effect
  record, and a promotion's in the snapshot's `failed_promotion` once that
  record has left (issue #294), rather than ending the run (except that, on a live run, a refusal
  because the run's own agent is terminated winds the run down as a cancel,
  issue #231), and a run that has ended still accepts
  both for a deployment-configured window after its terminal stamp, its
  effects riding the ordinary outbox the application keeps pumping. A
  promotion or claim append the deployment's spec gates opens its gate in
  the command's own transition, on a live run and on an ended one: a
  `SecurityAuthorization` when the spec requires authorization, else an
  `Approval`. The gate is not the turn's wait. It moves neither the run's
  status nor its phase, it is listed among the snapshot's open checkpoints,
  and a tool-calling turn never opens it. A grant dispatches the effect, and
  a denial or an expiry fails that generation only. A `Cancel` closes the
  gate and, in the same transition, settles the effect `Cancelled` if it is
  still `Pending` and ungranted, releasing its attempt reservation; a
  granted one still dispatches. A run whose own dispatch is refused because
  its own agent is terminated winds down through that same cancel, so the
  gate closes then too. A wind-down that is not a cancel, such as
  one after a failed effect, leaves the gate open, and the open gate keeps
  the run from ending until it is answered, it expires, or a `Cancel`
  arrives. A run already holding eight `Pending` or `Ready` effects (calls
  that wait for a slot among them), or at its bound of eight gates still
  waiting for an answer, refuses the command whole with
  `effect-pending-overflow`. Only a waiting gate counts toward the eight. A
  parked call's reconciliation checkpoint is always opened, so a ninth parked
  write is recorded and can be answered. If a
  promotion's or claim append's attempt may have run and its recovery retry
  is refused (the agent was terminated just after the run ended), the
  generation parks `Indeterminate` behind a reconciliation checkpoint, as a
  live run's does.
  An ended run's checkpoint lists `confirmed-completed`,
  `confirmed-not-executed`, `escalate` and `abandon-and-fail`, never
  `compensate`: one opened after the run ended is opened without it, and the
  point query drops it from one opened while the run was live, whose durable
  record keeps it. A `Compensate` decision on an ended run is refused
  `run-terminal`. Either `ResolveCheckpoint` or
  `ResolveIndeterminateEffect` answers it, at any time after the run ended;
  the window bounds new commands, not the answer. The terminal status,
  reason and stamp never move. `ConfirmedCompleted` records the outcome it
  carries, which must be the effect's own receipt, a `Failed` or an
  `Exhausted`; any other outcome, such as a model turn, is refused
  `effect-outcome-mismatch`, as on a live run, because it would move the
  ended run's loop. A confirmation carrying `Indeterminate` or `Cancelled`
  still answers `effect-policy-invalid`. `AbandonAndFail` fails that
  generation only. `ConfirmedNotExecuted` is a person's assertion that the attempt never ran, not a probe: it re-sends
  under a new idempotency key, so if the first attempt did land, a re-sent
  claim append appends a second claim and a re-sent consolidation is refused
  on a stale revision. A person who does not know chooses `AbandonAndFail`:
  `ConfirmedCompleted` must carry the effect's receipt (the promoted
  memories' ids and revisions, or the claim's id), which only someone who
  knows what happened has. For a plain promotion, one without a `target`,
  `ConfirmedNotExecuted` is safe too: the memory's identity comes from its
  session entry, not the generation, so a re-send after an attempt that
  landed converges on the memory it wrote. A re-send the authority still
  refuses fails definitively; after memory retention has purged the run's
  session rows, a re-sent promotion settles without parking (`Exhausted`,
  code `memory-promotion-source-missing`, once its attempts run out). A timer
  escalates the checkpoint but never expires it, and the settle pass opens
  the checkpoint for a park that has none. A gate on an ended run's
  promotion or claim append, whether it was open when the run ended or a
  command opened it after, is answered and timed as on a live run. The run's
  status does not move. The decision events all of this records follow the
  run's end event (see Observability below). A run does not end while it
  holds any other call it sent. When its end is decided for it (its result
  accepted, its proposal refused or its rejections spent, a budget spent
  that cannot be topped up) it records that reason and waits, for the cancels
  that spent rejections or a spent budget send its workflows as well (issue
  #337): `Cancelling`,
  or `WaitingForReconciliation` while one of those calls has an unknown
  outcome. It takes their results and answers their parks as any live run
  does, and ends under the recorded reason when the last is known, so an
  accepted result still ends `Completed` (issues #123, #172 and #173). Only
  a record an earlier build ended can hold such a call. It stays as it was,
  and every other resolution on an ended run is still refused
  `run-terminal`. A
  model, compensation or workflow-cancel spec may not require a checkpoint
  or an authorization: the run opens no gate when it records any of the
  three, so the spec is refused where it is set (`effect-policy-invalid`,
  issues #128 and #176). The retriever supplies a ranking and nothing else:
  every ranked identity is resolved through the authoritative store before it
  is admitted, so a foreign or forged record is dropped and counted, and an
  unauthorized read reveals nothing about existence.
- **Room in the run's record for memory writes** (issue #259). A promotion,
  a claim append and a goal evaluation are each checked for room as the last
  step of their command, so none of them can leave a run without room for an
  ordinary turn. (A run no longer depends on this check to record what has
  happened: see step 7 above. The check keeps room for new work.)
  - **The room check.** A command is refused `run-state-no-room`, before it
    is recorded, unless the record keeps the run's growth reserve after
    counting what the command and every other unfinished write or evaluation
    can still add: `AGENT_RUN_MATERIALIZED_MAX_BYTES` less
    `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`, which is 80 KiB. Each unfinished
    write is counted by what it can really add over the rest of its life: its
    own record, a possible reconciliation park and re-send, and the gate and
    grant a gated write holds. At ordinary identifiers a default claim append
    counts about 4.8 KB of future growth and a default goal evaluation about
    21.8 KB. The check also counts, once while any write is unfinished, a
    run-level term (about 3.5 KB), and while any promotion is unfinished the
    receipt list's free room (up to 16 KiB), so fewer writes fit than those
    figures alone suggest. Decision events the run still owes its sink are not counted, so
    a sink outage never refuses a write. The code is retryable: nothing was
    recorded, so the command can be sent again, but room may never return. A
    live run regains room only as its finished writes leave the record when
    it records a turn, and any run regains it when its unfinished writes
    finish. A delegation's or workflow-tool call's stored input leaves once
    it was sent and its turn closed (issue #266): the cell stays, with a
    `null` input, and a workflow cancel then carries `null` too. What else the
    record holds never leaves: the cells themselves, the run's definition and
    input, and the finished effects of other kinds from earlier turns. A kept
    failure (issue #294) leaves only when the run commits the next effect of
    its kind. A run whose record rests above
    the room, less the command's own growth, refuses every `PromoteMemory`,
    `AppendClaim` and `EvaluateGoal` for the rest of its life, live or ended.
    A goal evaluation counts about 21.8 KB at ordinary identifiers, so on a
    run whose record has grown that large its evaluation is refused well
    before 80 KiB. Applications should bound their retries and treat a
    lasting refusal as final.
  - **When a finished write leaves.** On a live run, a promotion or claim
    append that has finished leaves the record when the next turn is
    recorded, whatever turn it was sent in. One that is outstanding,
    `Indeterminate` or gated behind an open checkpoint stays. A run resting
    on its result proposal records no turn, so a write it accepts stays until
    its next turn, or for good if the run ends first. An ended run records no turn, so its finished
    writes stay for the life of the record, and a write that does not fit is
    refused there too. An application that counts a live run's finished write
    records must not rely on them staying; on an ended run they stay.
  - **Receipts.** The run keeps at most `AGENT_RUN_MAX_MEMORY_PROMOTIONS`
    (16) promotion receipts, and now also at most
    `AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES` (16 KiB) of them serialized,
    oldest first. A receipt larger than the whole budget is not kept, but its
    promotion still succeeds: a receipt is provenance, and the private store
    is the source of truth.
  - **Evidence references.** A claim append's evidence reference longer than
    `AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES` (2,048 bytes of its JSON)
    is refused `run-claim-append-invalid` when the run receives it. This is
    new: such a claim used to be appended, and then no read ever returned it.
    A goal evaluation's evidence item's artifact reference is held to
    `AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES` (2,048 bytes), at the request (`run-goal-evaluation-invalid`, cause
    `evaluation-evidence-artifact-too-large`) and at the result the
    dispatcher builds (`evaluation-record-invalid`).
  - **An evaluation's result.** The record an evaluation's cell receives is
    held to `AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` (16 KiB), cause
    `evaluation-record-too-large`. The request is refused when its evidence
    alone could not fit, the record is refused when it is built, and both
    result doors refuse a larger one: a dispatcher's result is recorded as
    the failure `evaluation-record-invalid`, and an operator's confirmation
    carrying one is refused. Which status such a failure ends in depends on
    the door; the code is the stable fact. Nothing stored is checked on
    decode.
  - **Checkpoint decisions.** A decision's operation id is capped at
    `AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES` (1,024 bytes), on every
    checkpoint of a live or an ended run: a longer one is refused
    `run-checkpoint-operation-id-too-long`. A re-sent effect keeps only its
    current generation's grant.
  - **An escalation can be refused for room.** A parked write's checkpoint
    holds the keys of the escalations submitted to it, and a parked write
    holds a live run on its park, so no turn is recorded while it waits, and
    an ended run's record never shrinks. An escalation submitted to a promotion's, claim append's
    or evaluation's checkpoint is therefore checked for room, and refused
    `run-state-no-room` when there is none. The checkpoint stays open; the
    operator confirms it, abandons the write or, on a live run, compensates
    it. No other decision is refused for room.
  - **Not covered.** A principal string has no length bound anywhere
    (`requested_by`, a checkpoint resolver, an evaluation's `evaluated_by`),
    and the cases differ. `requested_by` is part of the request and is
    counted exactly as it serializes, so an over-long one is inside the
    proof and can be refused `run-state-no-room` for good. A grant's resolver
    that is not yet known is counted at 256 characters, so a longer one is
    outside the proof; a submitted escalation's resolver is measured as
    applied. `evaluated_by` sits inside the evaluation record, which is
    counted whole at 16 KiB, and a longer one fails the build with
    `evaluation-record-invalid`. Applications send their own principals; keep
    them within 256 bytes.
- **The communal knowledge graph** holds provenance-bearing claims in a
  `(TenantId, KnowledgeSpaceId)` space. Claims are born `Proposed`; trust moves
  through `Verified`, `Disputed`, and `Retracted` by append-only transitions,
  promotion to `Verified` passes the checkpoint grant, and every backend passes
  one conformance suite unchanged. Concurrent specialist appends keep goal,
  task, run, and delegation provenance under stable idempotency.
- **Reading the graph into a model context** is the communal read path
  (issue #69). A run reads nothing from the graph until its memory is wired
  with a bundle: `AgentRunMemory::with_communal_retrieval(AgentCommunalRetrieval::new(retriever, authority, grants, guardrails, policy))`.
  An unwired run behaves, and writes its snapshots, exactly as before.
  - **What happens on a turn.** After the session window and the private
    selection are assembled, the same assembly derives a query from the recent
    session text, reads the run's read grant, and searches each granted
    knowledge space, in ascending id order, up to the policy's `max_spaces`
    (4 by default, 16 at most). The rankings are merged best first. Each
    ranked identity is then resolved through the authority, in the space whose
    ranking named it, and the record the authority answers is re-checked,
    evaluated at the memory-ingress guardrail boundary, and embedded in the
    snapshot's `communal_claims`: up to 8 claims and 64 KiB of statements and
    evidence references by default, 16 claims at most. A claim whose record is
    outside a claim's bounds, an evidence reference over 2 KiB among them, is
    not read. The selection is a prefix of the merged
    ranking: the walk stops at the first claim that does not fit, and does not
    skip it for a smaller one.
  - **A ranking is not authority.** A retriever answers identities and scores
    and nothing else. Trust state, classification, confidence and required
    capabilities are decided on the authoritative record at the moment of the
    turn, so a claim retracted, tombstoned, deleted or reclassified since it
    was indexed is not read. A claim of another space or tenant is simply
    absent, and is counted `unverified`.
  - **Three things bound what a run reads.**
    1. *The space.* A run searches only the knowledge spaces its definition
       grants (`knowledge_spaces` on the authority envelope), narrowed by its
       setup and by its delegation. A space outside that grant is never named
       to the retriever.
    2. *The claim's own requirements.* A claim may require read capabilities
       (`ClaimAccess::required_read_capabilities`). A run reads it only when
       its **read capabilities** hold every one. Read capabilities are a set
       of their own on the authority envelope
       (`AgentAuthorityEnvelope::read_capabilities`): they are not tool
       capabilities, and holding one authorizes no tool dispatch. A setup may
       only narrow the set, and an autonomous admission is refused when the
       envelope would hold one it was not admitted with
       (`widened-read-capability`). A delegation passes on what the catalog's
       target states (`AgentDelegationTarget::with_read_capability`). When the
       delegating run was itself delegated, that statement is intersected with
       what the run was delegated. At a root (a goal-bearing or plain task) it
       is passed on as it stands: it is not intersected with the root agent's
       own definition, so the catalog is what bounds a root's delegation, and
       a root can pass on a read capability it does not itself hold. A
       delegated run holds what its delegation states and no more: stating
       nothing delegates nothing. A handoff follows the same rule for every task: its
       target holds what the catalog states for it, intersected with the
       task's own statement where the task has one (a delegated task, or a
       goal specification that names knowledge spaces), and stating nothing
       passes on nothing. That holds for communal appends as for reads. When
       the target delegates, it passes on no more than it was passed; like a
       root, it can pass on what its own agent is not granted. When it hands
       the task off again, the next target holds the catalog's statement for
       it, not intersected with the earlier handoff's. A task with no
       envelope of its own used to be the exception: one that institutes no
       goal, carries no delegation, and whose definition declares no
       delegation ceilings, which includes a wake-epoch task and a task that
       only names a goal. Its handoff narrowed nothing, and the target kept
       its own agent's whole grant (issue #142). A catalog target such a task
       can be handed to must therefore state the knowledge spaces and read
       capabilities it needs (`with_knowledge_space`, `with_read_capability`).
    3. *The policy.* `CommunalRetrievalPolicy` names the trust states and
       classifications a deployment admits into a model context at all.
       **The default admits only `Verified`, `Unclassified` claims.** A
       `Proposed` claim is one agent's unreviewed assertion; admitting it is a
       decision a deployment makes with
       `CommunalRetrievalPolicy::verified_only().with_trust(...)`. No policy
       can admit a `Retracted` claim.
  - **Claims are untrusted input.** Each claim's statement is evaluated by the
    bundle's memory-ingress chain, as JSON `{"subject", "predicate",
    "object"}`, with the claim id and its space in the guardrail context
    (`AgentGuardrailContext::claim`, `claim_space`). A blocked claim, and one
    a stage would park on a checkpoint, is dropped. A stage may rewrite the
    subject, the predicate, or an inline value; a transform that changes a
    node object or an artifact reference, or that is not a valid statement,
    drops the claim. **A stage written for private memory does not protect
    claims until it reads this shape.** A private memory is evaluated as its
    bare content; a claim is evaluated as the statement object, with its text
    under `object.value.inline`. A stage that inspects a top-level string
    therefore allows every claim, and one that replaces the value with a bare
    string drops every claim. Branch on `context.claim` in each memory-ingress
    stage before wiring the bundle, and run the chain against a claim first:
    `rakka_agent::testkit::evaluate_claim_at_memory_ingress` evaluates one
    through the step assembly runs and answers what assembly would do with
    it, and `CommunalClaimFixture` builds a claim carrying text the chain
    should catch. That clause attests nothing; Rakka does not know whether it
    was run. The chain must be the one the dispatch
    authority declares: `AgentToolAuthority::with_memory_ingress` attests the private
    and the communal bundle together, and refuses a memory in which either
    carries a different chain (`guardrail-chain-mismatch`). Rakka selects claims and records
    them; rendering them into a prompt is the application's model adapter's
    job, and it must present them as untrusted data, with each claim's trust
    state and provenance, which the snapshot carries for that purpose.
  - **The graph's adapters.** `rakka-agent` declares three ports and cannot see
    the graph crate. `KnowledgeGraphCommunalRetriever` and
    `KnowledgeGraphCommunalAuthority` (in `rakka-agent-knowledge-graph`)
    implement two of them over any `KnowledgeGraphStore`; the retriever
    refuses a store that does not report the `keyword-search` capability.
    The retriever ranks by shared words, or, given an embedder and a store
    that reports `semantic-search`, by meaning (below).
    `AgentEntityCommunalReadGrants` implements the third from the run's own
    agent entity, and from its setup when given a setup resolver.
  - **Search is by shared words.** `KnowledgeGraphStore::search` is an
    optional store operation. A claim's words are those of its subject, its
    predicate, and its object (a node id, or the text of an inline value; a
    value held by artifact reference gives none). Words are runs of
    alphanumeric characters, lowercased. Nothing is normalized or segmented:
    a decomposed accent splits a word where the precomposed letter does not,
    text without spaces (Chinese, Japanese) is one word per run, and case
    folding is Unicode lowercasing only, so `STRASSE` does not match `Straße`.
    Such text is not found, and the search does not say so. A claim is a hit
    when it shares at least one word with the query, and its score is the
    share of the query's words it holds. Restrictions apply before ranking, so a claim the reader
    may not read takes no place in the ranking.
  - **Search by meaning is opt-in (issue #140).** A deployment that wants a
    claim found when the turn asks about it in other words gives the
    retriever an embedder: `KnowledgeGraphCommunalRetriever::with_embedder`,
    over a store that reports the `semantic-search` capability. The
    retriever then embeds each turn's query and the store ranks the space's
    claims by how near their stored embedding is to it. The same
    restrictions apply before ranking, every ranked identity is still
    resolved through the authority and re-checked, and context assembly and
    the snapshot's shape do not change. The retriever reports version 2
    instead of 1, which the snapshot records; `ranking()` says which of the
    two a retriever is, and the choice is made when it is built. Given a
    store that cannot rank by meaning, the embedder is dropped and the
    retriever ranks by words.
    - **What a store keeps.** One embedding per claim, beside the model,
      dimension count and pipeline version that produced it. Only vectors
      under the query's own reference are compared with it. A store never
      calls a model and never returns a vector. Storing an embedding changes
      no byte of the claim's record; `Claim.embedding` is the appender's own
      note and is not written. A tombstone and a delete remove the embedding
      in the operation that withdraws the content, and nothing can store one
      for a tombstoned claim afterwards.
    - **How a claim gets its embedding.** An append executor given an
      embedder (`KnowledgeGraphClaimAppendExecutor::with_embedder`) embeds
      each claim it appends, best effort: a failed embedding never fails the
      append. It embeds the claim as the store holds it after the append, so
      a retry of an append whose claim was retracted meanwhile sends nothing. `embed_claims` is the pass that embeds whatever is left: claims
      from before the deployment opted in, claims whose embedding failed at
      append, and, after a change of model or pipeline version, every claim.
      **No loop in Rakka calls the pass.** A deployment calls it for each
      space until it answers no cursor. A claim the model refuses is counted
      `failed` and does not stop the claims after it.
    - **What is sent to the embedder.** The embedder is the deployment's and
      may be a service outside it. Two kinds of text reach it. *Claims:* the
      subject, predicate and object text of each claim the executor or the
      pass embeds. Both take the set of classifications they may send, and
      **the set has no default**: a deployment states it. It should cover
      every classification the read policy admits, because a claim that is
      never embedded is never found by meaning, and a search that admits it
      reports `index_incomplete` for as long as it is not. A `Redacted` claim
      is never sent whatever the set says, and a `Retracted` or tombstoned
      claim is not embedded. *Queries:* the retriever sends each searching
      turn's query, up to 1,024 bytes derived from the run's recent session
      entries, with no classification of its own. The private tier's
      meaning-based retrieval already sends its query to its own embedder.
    - **Limits.** The score is cosine similarity on the private tier's
      scale: 10000 for the same direction, 5000 for unrelated, and a claim
      that scores 0 is not ranked. There is no relevance floor: the nearest
      admitted claims are answered however far they are. A query with no
      text ranks nothing and calls no model. A retriever remembers the
      vectors of its last 16 query texts, so a turn that searches several
      spaces embeds its query once. A query that cannot be embedded
      fails that space's search, which is counted `degraded`; the retriever
      never falls back to words. The embedding model is not recorded in the
      snapshot, only the retriever's version. No metric counts embeddings
      that failed at append, and nothing bounds the embedder call in time.
      An artifact-backed object is embedded from its subject and predicate
      alone.
    - **PostgreSQL.** `PostgresKnowledgeGraphStore::with_semantic_search`
      opts a store in: it then reports the capability, and its `migrate`
      adds four nullable columns to the claim table, a check and a tombstone
      trigger, and needs the `vector` extension (pgvector). A store that does
      not opt in never names the extension. The search is an exact scan of
      the claims of one tenant and space that pass the filters, so its cost
      is linear in those. **No approximate index is shipped, and the search
      statement cannot use one a deployment adds.** The vector column has no
      fixed dimension, so that a model change needs no schema change; pgvector
      indexes only a fixed-dimension expression, and the statement orders by
      the bare column. An approximate index also picks its candidates before
      a filter runs, so a selective filter loses results behind one. Ranking
      through one is not available in this release. The roll order is in
      [`rakka-compatibility.md`](rakka-compatibility.md).
  - **A fault never fails the turn.** A grant that cannot be read selects
    nothing; a space whose search fails costs that space's ranking and the
    others continue; an authority fault part-way keeps the claims already
    verified. Each is counted `degraded`. The counters are
    `rakka.agent.communal.retrievals` (`backend`, `outcome`) and
    `rakka.agent.communal.ingress.outcomes` (`outcome`); no label carries
    claim text, a claim id, a space id or the query.
  - **`index-incomplete`.** A backend that indexes its claims can hold claims
    its index does not cover. PostgreSQL does after an upgrade, and whenever a
    node on an earlier build appends: search does not find such a claim, and
    says so. The snapshot's communal record carries `index_incomplete`, and
    the outcome counter counts `index-incomplete`. The remedy is the
    deployment's: call `PostgresKnowledgeGraphStore::index_claims` for the
    space until it answers no cursor. No loop in Rakka calls it. A search by
    meaning reports the same thing for a claim it admits that has no
    embedding under the retriever's embedder, on every backend, and the
    remedy is `embed_claims`.
  - **What a snapshot keeps.** A snapshot is immutable and is reused on every
    retry of its turn. A claim that is tombstoned, deleted, retracted, or put
    out of the run's reach after it was selected stays in the snapshots that
    already hold it, until the run's snapshot purge. It cannot enter a later
    snapshot. Rakka keeps no index from a claim to the snapshots that hold it.
  - **The snapshot record.** A snapshot for whose turn a communal search ran
    is written at schema version 2 and carries `communal`, the record of the
    search: the query, the spaces searched, the policy in force, and the
    definition and setup revisions the grant was read under. Every other
    snapshot is still written at version 1 with the bytes it always had. The
    roll order is in [`rakka-compatibility.md`](rakka-compatibility.md).
- **Erasing from the graph** is three operations an application calls on the
  store (issue #68). No run effect, command, or tool reaches them.
  - `tombstone` withdraws one claim's content and returns a stub. The stub
    loses the statement (subject, predicate, object), the evidence, and the
    embedding. It keeps the claim's identity, provenance, classification,
    access set, trust status, statement fingerprint, and whole transition
    history. `get` still returns the stub; a query lists it only when the
    filter says `including_tombstoned()`; no subject, predicate, or object
    filter matches it; traversal never follows it. Its trust status is frozen.
  - `delete` removes one claim and its transition history. A delete may carry
    the transition count and tombstone state the caller read; if the claim has
    moved since, it answers `claim-delete-stale`, changes nothing, and can be
    tried again under the same operation id.
  - `KnowledgeSpaceRetentionSweep::discharge` ages claims out of one space
    under a `KnowledgeSpaceRetentionPolicy`: a window per trust status, counted
    from when the claim entered that status, a separate window for stubs, and
    a legal hold. **Nothing ages out by default.** One call examines a bounded
    batch and returns a cursor; call again until there is none. The
    application names the spaces it sweeps and runs the sweep on its own
    schedule. A legal hold stops the sweep; it does not block an explicit
    `tombstone` or `delete`.

  After a tombstone or a delete, a replay of any earlier operation of that
  claim answers `claim-operation-erased` and writes nothing, so a retried
  append cannot bring the claim back. The store keeps one small row, with no
  content, for each erased or deleted operation, and never removes it.

  **One operation id per claim.** Derive each tombstone's and each delete's
  operation id from the claim it addresses (`ClaimOperationId::derive_tombstone`,
  `derive_delete`). An id already spent on one claim answers
  `claim-operation-conflict` when it is sent for another, so an application
  that reuses one request id across a batch of deletes is told, rather than
  being answered "done" for claims that are still there.

  **A claim whose stored history is damaged** (issue #138). A store writes a
  claim and its transition history together. Rows edited by hand, or tables
  restored to different moments, can leave a claim whose stored transitions
  are not the ones its record counts: a row missing, a row too many, a row
  that is another claim's, or a row that cannot be read. On PostgreSQL a
  `tombstone` or a `delete` of such a claim answers `claim-history-damaged`,
  writes nothing and spends no operation id. It is not a lost race, and a
  retry answers the same. The refusal is deliberate: the stored result of a
  transition whose row is gone holds the whole claim as it stood, and no row
  names it, so erasing only what the rows name would leave a copy behind and
  report success.

  A store built `with_damaged_history_erasure()` erases such a claim, and
  clears those stored results too. To find them it reads every transition
  row of the tenant and space in the operation ledger, on each attempt to
  erase a damaged claim, which takes time in proportion to that ledger. Build
  one for the operator's action that answers a `claim-history-damaged`.

  The retention sweep counts such a claim in `damaged` where it meets the
  damage, leaves it, and goes on to the claims behind it. It deletes no claim
  whose history does not end where its record says, through either store. It
  is no scan for damage: a `damaged` of zero does not say a space holds no
  damaged claim. The in-memory store cannot be damaged this way.

  **Erasure reaches the search index.** On PostgreSQL a claim's search words
  are held beside its row. A tombstone clears them in its one statement, a
  delete removes the row, and a trigger on the table clears the words of any
  tombstoned row, so the rule holds for a tombstone written by a binary from
  before the index too.

  **Erasure does not reach copies outside the graph.** The `ClaimAppend`
  request on the run record, the session memory the claim was mapped from,
  evidence artifacts, the context snapshots of runs that read the claim, and,
  after a tombstone, the free-text reason of a trust transition, all still
  hold what they held. To erase a subject's content, delete the claims and
  also discharge the retention of the runs that produced them and of the runs
  that read them.

  **Nor the database's own copies.** After a tombstone or a delete the content
  is gone from every row a query can read. PostgreSQL still holds the old row
  versions until vacuum reclaims them, and write-ahead-log archives, backups,
  and replicas hold them for as long as you keep those. Set backup retention
  and vacuum policy to match the erasure promise you make.

  **A stub can confirm a guess.** A tombstoned stub keeps the statement's
  fingerprint, and a gated promotion in its history keeps a second one.
  Neither is salted, so someone who knows or can enumerate the statement can
  confirm it against the stub. Use `delete` when that is not acceptable.

  **Roll order on PostgreSQL.** First run `migrate` from the new build: its
  reads need the new column, and the migration is safe under binaries that
  have not been upgraded. The first run takes an exclusive lock on the claim
  and ledger tables for catalog changes only, with no table scan or rewrite
  under it; the scan that validates the wider ledger check runs afterwards
  and does not block reads or writes. `migrate` sets no `lock_timeout`: if a
  long-running session holds a lock on either table, the upgrade and the
  statements queued behind it wait, so set one on the migrating session if you
  would rather fail fast. Then upgrade every binary that reads the graph. Only
  then call `tombstone`, `delete`, or the sweep. A binary that was missed
  fails closed: it refuses a stub with `schema-version-ahead`, and answers a
  replay of an erased operation `claim-operation-conflict`.
- **Retention** discharges a terminal run's session rows and snapshots after a
  per-tenant policy, snapshots first; agent-private memory outlives every run.
  Guardrails evaluate all seven boundaries — model and tool request, model
  and tool response, memory ingress, A2A ingress and egress — and a
  deployment attests that the chain its retrieval bundles, private and
  communal, and its A2A surface evaluate is the chain its dispatch authority
  declares
  (`with_memory_ingress`, `with_a2a_guardrails`). A blocked model response
  fails the effect once under `guardrail-blocked`; the run's record names the
  stage and the reason code that decided beside that code; a transformed one
  is what the run records. Four dependency-free stages ship in
  `guardrails::builtin`.

## The A2A surface

With the `agents` feature, `rakka-a2a` serves the entities as A2A agents: the
public task id is the `AgentTaskId` verbatim, ingress is deduplicated by the
owning entity before it is acknowledged, and task state is projected
row-for-row from the authoritative task and run condition. Two versioned
extensions carry what plain A2A cannot: agent management (settings updates,
suspension, resumption, termination, and description) and collaboration
(delegation, handoff, team claims, and conversation turns), each identified by
a versioned URI with the envelope schema inside it. Typed result submission is
plain ingress — a message carrying the `io.rakka.agent.result` metadata key —
and admission has no wire operation at all: it is an entity command an
authorized evaluator issues, deliberately outside the A2A surface. Reads —
task state, task-event replay, coordination-event replay across task, team,
and conversation logs, and the bounded goal view — answer from durable state
with explicit cursors and an explicit `WindowExpired` when a retention window
was outgrown, and each carries its own authorization operation class. The
`io.rakka.*` metadata keys, the extension echo keys, and the refusal-code
families are public commitments, registered in
[`rakka-compatibility.md`](rakka-compatibility.md).

## Observability

The loop, the entities, and the dispatcher close bounded **segments** for the
operations a run performs, always compiled and feature-free; under `otel` they
map to the pinned GenAI semantic-convention revision with a status, a stable
`error.type`, and the attributes the tail-sampling retention classes select
on. The `PromoteMemory`, `AppendClaim` and `EvaluateGoal` commands close the
`checkpoint-open` segment of a gate they open once the command commits, under
the parked identity the checkpoint stores, as the loop does for a gate a turn
opens; a replayed command closes none. Metrics are catalogued as data with
units, buckets, and bounded label keys, and a source scan holds the catalogue
to the call sites. Decision events are
durable records with a bounded outbox and a sink that may lag but never blocks.
The outbox is bounded by count (32) and by bytes
(`AGENT_RUN_DECISION_OUTBOX_MAX_BYTES`, 40 KiB); an event over the byte bound on
its own is dropped and counted (`decision_drops`, `rakka.agent.decision.drops`).
Besides the proposal decisions (`continue`, `call-tools`, `submit-result`, `evaluate`), the stream records a run's
lifecycle: checkpoint opens (`request-approval`, `request-authorization`),
reconciliations (`reconcile`, including the one a handoff notice settles, and
`request-reconciliation`, `Version2` only), checkpoint resolutions and escalations
(`resolve-checkpoint`, `escalate-checkpoint`), the waits a run enters (`wait`,
slots `wait-top-up-{sequence}`, `wait-children-q{n}`, `wait-handoff-q{n}`,
`wait-winding-down`), and the run's end (`complete`, `fail`, `cancel`,
`handoff`, `supersede`). Every new event but the approval and authorization
opens (`request-approval`, `request-authorization`, whose kind names the
checkpoint) carries a `reason_code`. Under `Version2`, and where they apply,
events also carry the optional `checkpoint`, `effect`, `outcome`
(`AgentDecisionOutcome`) and `run_status` fields; readers should key on
`reason_code`, since an
`awaiting-children` wait entered during a wind-down reads `run_status`
`cancelling`, a `budget-top-up` wait reads `running` (the run parks for a
top-up under `Running`), and a wind-down begun while an effect's outcome is unknown reads
`waiting-for-reconciliation`. The A2A coordination replay shows only a run
event's kind and `reason_code`. When a call is cancelled before it is sent (by
a failed call, a scheduled compensation, an accepted handoff or the run's
end), the approval or authorization it waited behind records
`resolve-checkpoint` with outcome and reason `cancelled`, as a cancel's close
does, before the run's end event (under `Version2`; see below). On an ended
run, events can follow the run's end event: for a parked memory promotion or
claim append, `request-reconciliation` (the checkpoint's open),
`escalate-checkpoint` and `reconcile`; for a gate left open on one of them,
`resolve-checkpoint` (its grant, denial or expiry); and for a gated one
commanded after the run ended, or a re-sent gated generation, the
`request-approval` or `request-authorization` of its new gate. A record an
earlier binary left ended with another call's approval or authorization
waiting gets no close event when a settle pass closes it: that run's end
event closed it for readers.
`request-reconciliation`, `escalate-checkpoint` and `resolve-checkpoint` are
written only under `Version2`; the other three are written under
`Version1` too. `AgentDecisionEventVocabulary` selects what is written:
`Version1`, the default, writes only the kinds an earlier reader decodes
(`request-approval`, `request-authorization`, `reconcile`, `complete`,
`fail`, `wait`) and none of the four fields, so a binary at the earlier pin
writes back exactly the event it read; `Version2` adds the six newer kinds and
the four fields and stamps events with schema version 2. Select it with
`with_decision_event_vocabulary` once every process that loads the run store or
reads the sink reads version 2 (see `docs/rakka-compatibility.md`).
The SDK, exporter, and Collector live at the application binary;
`examples/agent-otlp-export-acceptance` is that binary, and
`docs/plans/rakka-agent/kubernetes-agent-otel-collector-topology.yaml` is the
Collector topology it exports to. Telemetry is never a correctness input.

## Security

The security matrix records the posture clause by clause. The rules that hold
by construction: no resolved credential or secret is persisted anywhere
(durable state, effects, memory, runtime events, telemetry, logs, metrics,
snapshots); setup and settings revisions can only narrow a definition; a tool
call is undispatchable until every gate passes; retrieved memory, private and
communal, is untrusted input to the guardrail chain and can never widen a
capability; a communal claim is read only by a run granted its space and
holding every read capability it requires; failure text an
executor or resolver returns is bounded before it is persisted, and never a
credential; and workload isolation is routed at the claim by execution class.
Authentication, tenant resolution, and what an execution class isolates are
the deployment's, and are named as such rather than assumed.

## Recovery

An owner loss at any durable write is the ordinary case, not the exception.
In-process suites kill the owner at every write of every exchange and rebuild
the entity from the store; the multi-pod harness kills a real process whose
store is a directory outside it, downs the departed pod, moves the shards, and
finishes from the record — including after an external system committed and
before it returned a receipt. Which scenario is proven where is the roster's
table; which boundary is swept at which fidelity is the fault-injection
matrix's.

## Compatibility

Every persisted record carries a schema version and is read under an N/N+1
window that fails closed in both directions (the run state's and the escrow
ledger's windows reach back to version 1, issue #257); the exchange codec, the A2A
extensions, and the A2A protocol version are pinned; the Rig, A2A SDK,
OpenTelemetry SDK, GenAI convention, and Collector pins are recorded in one
table a test holds to the manifests. See the Agent Domain section of
[`rakka-compatibility.md`](rakka-compatibility.md) and the agent items of
[`rakka-v1-rolling-update-upgrade.md`](rakka-v1-rolling-update-upgrade.md).

## Examples

The five acceptance walks (durable agent, continuous goal, multi-agent goal,
coordination capability, OTLP export) are in-process and deterministic, print a
numbered transcript, and have a test that asserts that transcript verbatim. The
other three differ: the minimal kernel example prints six fixed lines whose
typed facts `rakka-agent-workflow`'s `minimal_local_workflow` test holds (the
lines themselves are documented in its README, not asserted); the multi-pod
soak's counts vary run to run, and its gate is the compatibility matrix's
gated exit-status check; the clustered A2A example is a long-running server
with fixtures only.

| Example | Demonstrates |
| --- | --- |
| `examples/minimal-local-agent-workflow` | The smallest durable command boundary of the kernel: a `StartRun` accepted into a durable inbox, recovered, executed once. |
| `examples/durable-agent-acceptance` | The M1 statement: one sharded agent from ingress through checkpoints, dispatcher and owner loss, reconciliation, and a terminal result. |
| `examples/continuous-goal-acceptance` | The M3 statement: one continuous goal through wakes, coalescing, downtime, backoff, fencing, renewal, and retirement. |
| `examples/multi-agent-goal-acceptance` | The M4 statement: a root goal delegating to specialists, invoking a workflow tool, surviving root and child loss, and reaching `Satisfied` through its evaluator. Its `tests/communal_read_path.rs` wires the communal read path into the same world and shows a run reading only the claims it is granted. |
| `examples/coordination-capability-acceptance` | The M5 statement: a board claim, a handoff, a human-owned upstream, a moderated conversation, and cursor replay across pod loss. |
| `examples/multi-pod-agent-fault-soak` | Two real processes, a shared durable directory, and a sweep that aborts a pod at every durable write. Gated. |
| `examples/agent-otlp-export-acceptance` | A real OpenTelemetry SDK exporting one real run over OTLP to an in-process receiver, asserted on the decoded protobuf. |
| `examples/clustered-sharded-entity-a2a-agents` | The A2A adapter over sharded runs with file or etcd discovery and Kubernetes manifests. |

## What is owed

Every matrix ends with an "Owed" section, and the roster says what it does not
claim. The open items as of this document are recorded there rather than here:
the segment classes with no production call site and the untested two-replica
tail-sampling gateway in the telemetry matrix; the coordination workload
across pods, the PostgreSQL arm for the shared substrate, and detected rather
than announced departure in the fault-injection matrix. The items a consumer
reported and the gap slices carry forward are tracked as GitHub issues, cited
from the implementation plan's "Owed onward" lines.
