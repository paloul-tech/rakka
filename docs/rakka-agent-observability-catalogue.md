# Agent Domain Observability Catalogue

Status: implemented (slice 6.3a).

[Specification 17.12](plans/rakka-agent/spec.md) requires agent metric labels
to be bounded **and documented**. Before this slice nothing documented them.
The only agent-domain metric table in the repository —
[`plans/rakka-agent/technical-guidance.md`](plans/rakka-agent/technical-guidance.md)'s
— was aspirational: fifteen of its eighteen rows named metrics that did not
exist, and the three that matched by name did not match by label. Meanwhile
the in-crate list that was supposed to keep the label vocabulary honest had
gone stale on four keys already in use.

So this document is not the source of truth. `AGENT_DOMAIN_METRIC_INSTRUMENTS`
in `crates/rakka-agent/src/observability.rs` is, and
`crates/rakka-agent/tests/metric_catalogue.rs` scans the crate's own sources to
prove the two agree in both directions: a metric the code declares but the
catalogue omits fails the suite, and a catalogue entry naming a metric no
constant binds fails it too. What follows is that data, rendered.

The companion documents are
[`rakka-agent-security-validation-matrix.md`](rakka-agent-security-validation-matrix.md)
and [`rakka-agent-fault-injection-matrix.md`](rakka-agent-fault-injection-matrix.md).
[`rakka-agent-telemetry-validation-matrix.md`](rakka-agent-telemetry-validation-matrix.md)
records which telemetry claims are enforced, which are delegated to the
deployment, and which remain inferred; it cites this page rather than
repeating it.

## Metrics

Bucket column: *latency* is `AGENT_LATENCY_BUCKETS_MS` (1 ms to 15 minutes),
*count* is `AGENT_COUNT_BUCKETS`. One ladder rather than a bespoke set per
instrument, because the agent domain's durations span the same range for the
same reasons — a bounded in-process segment at the bottom, a durable round trip
in the middle, a human or an external system at the top — and a shared ladder
is what lets a dashboard compare a model call against the wait it caused
without re-bucketing.

| Metric | Instrument | Unit | Bounded labels | Buckets | What it measures |
| --- | --- | --- | --- | --- | --- |
| `rakka.agent.decisions` | Counter | `{decision}` | `decision_kind`, `decision_source` | — | Agent-loop decisions durably retained by a decision sink. |
| `rakka.agent.run.transitions` | Counter | `{transition}` | `phase` | — | Committed loop transitions, by the phase they advanced from. |
| `rakka.agent.effect.outcomes` | Counter | `{effect}` | `effect_kind`, `safety_class`, `outcome` | — | Resolved effect generations, including indeterminate outcomes. |
| `rakka.agent.effect.outstanding.duration` | Histogram | `ms` | `effect_kind`, `outcome` | latency | Durable acceptance to durable result, as the run observed it. |
| `rakka.agent.turn.duration` | Histogram | `ms` | `outcome` | latency | One bounded active turn, across its durable model round trip. |
| `rakka.agent.model.tokens` | Histogram | `{token}` | `direction` | count | Provider-reported token usage per recorded turn, by direction. |
| `rakka.agent.recovery.events` | Counter | `{recovery}` | `outcome` | — | Run recoveries after restart, passivation, or shard movement. |
| `rakka.agent.recovery.duration` | Histogram | `ms` | `outcome` | latency | One run recovery, measured in the process that performed it. |
| `rakka.agent.decision.drops` | Gauge | `{decision}` | — | — | Decision events a run's bounded outbox ring dropped. |
| `rakka.agent.telemetry.flush.failures` | Counter | `{failure}` | `signal` | — | Telemetry flush attempts a sink refused, by signal. |
| `rakka.agent.telemetry.export.queue` | Gauge | `{record}` | `backend`, `signal` | — | Records a bounded telemetry sink is holding, awaiting export. |
| `rakka.agent.telemetry.export.drops` | Counter | `{record}` | `backend`, `signal` | — | Records a bounded telemetry sink dropped at capacity. |
| `rakka.agent.telemetry.export.unmappable` | Counter | `{record}` | `backend` | — | Records a telemetry sink refused as unmappable. |
| `rakka.agent.memory.retrievals` | Counter | `{retrieval}` | `backend`, `outcome` | — | Private-memory retrievals run by context-snapshot assembly. |
| `rakka.agent.memory.ingress.outcomes` | Counter | `{record}` | `outcome` | — | Memory-ingress guardrail outcomes on retrieved records. |
| `rakka.agent.communal.retrievals` | Counter | `{retrieval}` | `backend`, `outcome` | — | Communal-claim retrievals run by context-snapshot assembly. |
| `rakka.agent.communal.ingress.outcomes` | Counter | `{record}` | `outcome` | — | Re-check, guardrail and coverage outcomes on ranked communal claims. |
| `rakka.agent.wake.dispositions` | Counter | `{wake}` | `outcome`, `trigger` | — | Wake dispositions the continuous controller durably recorded. |
| `rakka.agent.wakes` | Counter | `{wake}` | `outcome`, `trigger` | — | Wake delivery attempts made by the shared scanner. |
| `rakka.agent.epochs` | Counter | `{epoch}` | `outcome` | — | Continuous-goal epoch admissions, results, refused creations and stranded results: `admitted`, `completed`, `failed`, `cancelled`; `refused` for an epoch whose creation its target refused, settled as a failed epoch with an `epoch-settled` history entry whose detail is `creation-refused <wake> <code>` (issue #246); and `stranded` for an epoch whose result an older build refused for the root's size, settled as a cancelled epoch charged its whole allocation, with the detail `result-refused <wake> task-state-too-large` (issue #248). |
| `rakka.agent.work_gate.faults` | Counter | `{fault}` | — | — | Work-gate answers that could not be used: an error or an out-of-bound hold code. A decision it would have made is skipped and asked again on the next settle pass; a `CreateUnlessHeld` fails instead. |
| `rakka.agent.goal.lifecycle` | Counter | `{transition}` | `transition` | — | Continuous-goal lifecycle transitions at the admission gate. |
| `rakka.agent.goal.status` | Counter | `{transition}` | `transition` | — | Goal-contract status transitions, by the status arrived at. |
| `rakka.agent.goal.stagnation` | Counter | `{trip}` | `trigger` | — | Stagnation-threshold trips the wake controller detected. |
| `rakka.agent.delegation.results` | Counter | `{result}` | `outcome` | — | Delegated children's terminal results decided at the parent's door. |
| `rakka.agent.handoff.results` | Counter | `{result}` | `outcome` | — | Handoff resolutions decided at the source run's door. |
| `rakka.agent.fan_in.resolutions` | Counter | `{group}` | `outcome` | — | Fan-in groups resolved, by bounded resolution code. |
| `rakka.agent.workflow.results` | Counter | `{result}` | `outcome` | — | Child workflow runs' terminal results accepted at the parent's door. |
| `rakka.agent.team.operations` | Counter | `{operation}` | `operation`, `outcome` | — | Team board and lifecycle operations committed at the team entity. |
| `rakka.agent.moderation.turns` | Counter | `{operation}` | `operation`, `outcome` | — | Moderated-conversation turn and lifecycle operations. |
| `rakka.agent.human.results` | Counter | `{result}` | `outcome` | — | Authenticated human-result submissions decided at the task entity. |
| `rakka.agent.dependency.outcomes` | Counter | `{edge}` | `outcome` | — | Dependency outcomes durably applied at the dependent task. |
| `rakka.agent.exchange.unsettleable` | Counter | `{refusal}` | `operation`, `error_code` | — | Exchange replies a settle pass could not settle, per pass. |
| `rakka.agent.dispatch.write_retries` | Counter | `{write}` | `operation` | — | Dispatcher inbox writes re-applied after a lost compare-and-set. |

Every label *value* comes from a closed `as_label()` vocabulary. Raw
`TenantId`, `AgentId`, `AgentGoalId`, `AgentTaskId`, `AgentRunId`,
coordination, effect, checkpoint, memory, claim, and workflow-run identifiers,
provider response ids, prompts, tool arguments and results, URLs, user values,
and full error messages never label a metric — enforced by
`validate_agent_domain_metric_attributes`, which reuses the substrate's
forbidden-key guard and adds a 96-byte single-line bound on every value.

### Where a duration's endpoints come from

Two rules, and the difference is not stylistic.

- **A duration spanning a durable boundary uses persisted timestamps.**
  `rakka.agent.effect.outstanding.duration` and `rakka.agent.turn.duration`
  measure across a passivation: the run is not resident while its effect is
  outstanding, so there is no live segment to time, and the endpoints are the
  effect's own `created_at` and the transition that resolved it. A run that
  passivated, recovered, or moved shard mid-effect therefore reports the same
  figure a resident one would. `record_agent_domain_duration` is the helper,
  and a backwards clock records nothing rather than a negative sample.
- **A duration inside one process measures itself.**
  `rakka.agent.recovery.duration` is a durable load happening now, with exactly
  one injected timestamp available, so it is measured by its segment's
  monotonic width (`AgentSegmentTimer`) and *anchored* at the injected
  timestamp. Deriving a width from a single injected value would report every
  live operation as instantaneous.

### Rows 17.12 asks for that the substrate already publishes

These are deliberately absent from `rakka.agent.*`. A second name for one
number is two catalogues that drift, which is the failure this slice exists to
correct.

| 17.12 clause | Provided by |
| --- | --- |
| Currently resident entities | `rakka.agent_workflow.run.active` |
| Durable inbox backlog | `rakka.agent_workflow.inbox.pending_commands` |
| Durable outbox backlog | `rakka.agent_workflow.outbox.due_effects` |
| Dispatcher in-flight and dispatch latency | `rakka.agent_workflow.dispatcher.latency_ms` |
| Timer lateness | `rakka.agent_workflow.timers.late_by_ms` |
| Shard ownership distribution | `rakka.agent_workflow.shard.owned`, `rakka.sharding.shards_owned` |
| Mailbox and stream pressure | `rakka.agent_workflow.runtime.mailbox_depth`, `rakka.agent_workflow.stream.pressure`, `rakka.actor.mailbox.depth`, `rakka.stream.pressure` |
| Human checkpoint wait latency and waiting runs | `rakka.agent_workflow.human.wait.latency_ms`, `rakka.agent_workflow.human.waiting_runs` |

Timer lateness carries an `outcome` label: `fired` for a timer the scan
delivered, whether it marked the timer itself or found that another writer
had, and `failed` for one it could not deliver or mark. A timer that keeps failing stays due
and reports a growing lateness under `failed`, so read the two apart.

### The fleet's own series, from the dispatcher

`AgentRunEffectDispatcher::with_metrics` hands its recorder to its fleet
(issue #145), so an application that wires it receives the dispatcher fleet's
series beside the agent domain's. They are declared in
`rakka-agent-workflow`, with the rest of the substrate's instruments.

| Metric | Kind | Unit | Labels | What it counts |
| --- | --- | --- | --- | --- |
| `rakka.agent_workflow.dispatcher.fleet` | Counter | `{dispatch}` | `operation`, `outcome`, `detail` | Fleet operations. `AgentRunEffectDispatcher` records `register`, `claim`, `renew`, `release` and `prune`, and each lost compare-and-set of a `register`, `claim`, `settle`, `release` or `prune` (issue #160): `outcome=reapplied` with `detail` `1`, `2` or `3`, the re-application it led to, or `outcome=revision-conflict` with `detail=none` when it was returned under that code. |
| `rakka.agent_workflow.dispatcher.in_flight` | Gauge | `{effect}` | — | Entries under an active lease. |
| `rakka.agent_workflow.dispatcher.backlog` | Gauge | `{effect}` | — | Entries claimable now. |
| `rakka.agent_workflow.dispatcher.entries` | Gauge | `{entry}` | `status` | Entries the fleet record holds, one sample per dispatch status, a zero included. |

`entries` is the series that shows the record growing: its `completed`,
`exhausted` and `cancelled` samples fall only when something calls
`prune_fleet` or `prune_terminal`. A prune records `operation=prune`,
`outcome=pruned` with the number of entries it removed. A settle that renews
the claims its pass still holds records `operation=renew`, `outcome=renewed`
with the number of entries it renewed, and a failed pass that gives back the
claims it did not start records `operation=release`, `outcome=released` with
the number it released (issue #157). No label carries a run, effect, tenant
or worker id.

The workflow-tier worker, `AgentDispatcherWorker`, records two more
operations on the same counter, which a recorder wired through
`AgentRunEffectDispatcher` never sees: `cancel`, and `dispatch`, whose
samples also carry `effect_kind` and `target_class`. A dispatch that worker
did not make, because the ticket's outbox row was already finished or absent,
records `operation=dispatch`, `outcome=skipped` with
`detail=ticket-row-settled` or `ticket-row-missing`, under the three labels
of the table.

### The `signal` label, and where its values are declared

The four instruments carrying `signal` take their values from two closed
vocabularies, in two places, deliberately. `AGENT_TELEMETRY_SIGNALS` in
`crates/rakka-agent/src/observability.rs` holds what **this crate** writes —
`decision-events` for the durable decision sink's refusal, `spans` for a
bounded segment sink's buffer — and `tests/metric_catalogue.rs` holds it to a
bijection with the call sites. `AGENT_OTLP_EXPORT_SIGNALS` in
`examples/agent-otlp-export-acceptance/src/sdk.rs` holds the application
boundary's — `otlp-traces`, `otlp-metrics`, `otlp-logs` — because the OTLP
exporter lives in the deploying binary
([17.17](plans/rakka-agent/spec.md#1717-otlp-and-collector-boundary)), and
`tests/exporter_failure.rs` holds *those* to a bijection against a real failing
export. A vocabulary a crate lists but never writes is a promise nothing keeps,
which is the same reason `rakka_a2a::agents::A2A_INGRESS_ERROR_TYPE` is not in
`AGENT_SEGMENT_ERROR_TYPES`.

### Owed, and named here so it is not assumed covered

17.12's remaining clauses have no instrument yet, and this is the list rather
than a silence: logically active and waiting goals and runs by bounded status
class; activation/passivation rate and cold-activation latency; durable
trigger and timer backlog with oldest age; wait duration and current age by
wait or checkpoint kind; delegation, workflow-tool, task-operation, wake
admission, epoch, autonomy admission, budget, team, and moderation *durations*
(their counters exist); memory operation and retrieval latency and returned
record count; and context snapshot size and count.

The telemetry export queue and its loss are **no longer on that list**: slice
6.3b added `rakka.agent.telemetry.export.{queue,drops,unmappable}` above,
published by every bounded segment sink. Collector and exporter *health* stays
delegated, because it is the Collector's own — both tiers of
[`plans/rakka-agent/kubernetes-agent-otel-collector-topology.yaml`](plans/rakka-agent/kubernetes-agent-otel-collector-topology.yaml)
now enable `service.telemetry` and publish it, and
[`rakka-agent-telemetry-validation-matrix.md`](rakka-agent-telemetry-validation-matrix.md)
records that nothing here consumes it.

The fleet-scoped gauges among these need enumeration Rakka does not index —
the same constraint slice 6.2 hit with `terminal_at` — so they will arrive as a
bounded, deployment-invoked sweep in the shape of `AgentMemoryRetentionSweep`,
not as something an entity can record about itself.

## Bounded operation segments

`AgentSegmentOperation` is Rakka's own stable vocabulary for the span rows of
[17.6](plans/rakka-agent/spec.md).
[17.20](plans/rakka-agent/spec.md) requires exactly this: the agent domain
keeps an internal vocabulary and the OpenTelemetry GenAI mapping lives behind
the `otel` feature. So the loop, the entities, and the dispatcher close these
unconditionally — a `--no-default-features` build measures the same operations
— and `crates/rakka-agent/src/otel.rs` is the only place they become
`invoke_agent`, `execute_tool`, and the rest.

A segment is *closed*, never open. The runtime never holds a span object across
a durable wait ([17.4](plans/rakka-agent/spec.md)), and the boundaries are
never persisted: stamping them into a durable record would make a telemetry
change a state migration, which [17.20](plans/rakka-agent/spec.md) forbids.
What *is* persisted is the trace context a segment carries, which is what lets
a resume link back to the operation that parked.

| Segment class | 17.6 row |
| --- | --- |
| `a2a-ingress` | A2A ingress |
| `wake-admit` | Continuous wake/epoch admission |
| `autonomy-admit` | Autonomy admission |
| `budget-reserve`, `budget-settle` | Budget operation |
| `invoke-agent` | Active turn/invocation |
| `decide` | General decision |
| `model-inference` | Model inference |
| `effect-schedule` | Effect schedule |
| `effect-dispatch` | Effect dispatch |
| `tool-authorize` | Tool dispatch grant |
| `execute-tool` | Tool execution |
| `delegate-to-peer` | Outbound A2A call |
| `validate-task-result` | Task result validation |
| `handoff` | Handoff |
| `team-operation` | Team operation |
| `moderation-turn` | Moderated turn |
| `workflow-invoke` | Workflow tool invocation |
| `goal-evaluate` | Goal evaluation |
| `memory-operation`, `retrieval` | Memory operation, retrieval |
| `checkpoint-open` | Checkpoint open |
| `checkpoint-resolve` | Checkpoint resolution — the transition an incoming human or service decision commits (17.11's resolution span) |
| `run-resume`, `run-recover` | Run resume/recovery |
| `wait` | A run parked on its children: the commit after which it waits on its fan-in group; or a continuous goal's root task waiting between epochs: the commit after which it holds no epoch and could admit one (17.4's park; no 17.6 row) |
| `wait-resolve` | The transition that ends that wait: for a child wait, a child's result, a workflow result, the deadline, or the run's end; for a wake wait, an epoch's admission or the root's end (17.4's resume; no 17.6 row) |

A `run-resume` segment is closed by a command applied to a run that finds it
on a wait of its phase, and whose pass leaves it ended or with nothing
holding it. A live run is held by a phase that is a wait on an effect or on
its children, by a status that is a wait, by a top-up request, by a turn
that waits for room under the cap of eight on what it holds (issue #257),
and by a wind-down the command found it in. A command that leaves the run on its next
wait closes none, so a run closes fewer of these segments than it discharges
waits: an ordinary run closes one, on the model result whose pass leaves it
on its proposal or, where its task answers within that pass, ended. A
command that finds the run at a phase that is no wait closes none, with one
exception: the answer to a reconciliation park that alone holds the run. A
run parked on an unknown outcome can stand at a phase from which the loop
would take a step, and the command that answers the park (it names the
park's checkpoint and resolves it) and leaves that run ended or held by
nothing closes the segment, with the two links of the table below. A run
parked while it stands on its proposal, one that also asks for a top-up, one
whose turn waits for room under the cap, and one that is winding down are
held by more than the park. A wind-down the
command's own transition began holds the run as well, so an answer that
schedules a compensation closes none. An exchange delivered to the run
closes none. A command whose pass fails with the run still live and a step
of its loop still to take closes none either (issue #297): the run stands
where the pass stopped, and a clean pass may have taken it on to its next
wait. Nor does the command that resumes the pass, which finds the run on no
wait, so where a clean pass would have closed one, none is closed. A pass
that fails with no step left to take is decided on where it left the run: a
run that ended or stands on its proposal closes one, also where the task has
refused that proposal and the write that takes the refusal was the one lost.
A command
the run answers from a record it read again, because its cached one was
behind another writer, is decided on the record it read, not on the cached
one. When a command closes `run-resume` for a run it found parked on
its children, the segment also carries the two links of that wait's
resolution, `parked-wait` and `resume-request`; a request the checkpoint
resolution already linked is not linked twice.

`wait` and `wait-resolve` have no 17.6 row either way: they are 17.4's park
and resume, and `rakka.agent.wait.kind` says whose. A run's wait on its
children (kind `children`, issue #70) maps to `rakka.agent.run.wait` and
`rakka.agent.run.wait.resolve`. A continuous root's wait on its next wake
(kind `wake`, issue #225) maps to `rakka.agent.wake.wait` and
`rakka.agent.wake.wait.resolve`. All four are `INTERNAL`. Model, tool, handoff
and checkpoint waits close neither.

**The wake wait.** A continuous goal's root task is waiting while it holds no
epoch and could still admit one: it has an agent-owned epoch spec, it is not
terminal and carries no cancellation marker, its wake gate is neither retired
nor expired, and its controller lists no active occurrence. A suspended gate
and a `Proposed` or paused goal count as waiting, since the root could admit
later; under a parallel overlap policy a free slot beside a running epoch is
not a wait. Every committed transition of the task compares that state before
and after:

- the commit after which the root is waiting and was not closes `wait`,
  zero-width at the commit: the root's creation, an epoch's release that
  promotes nothing, a hand release;
- the commit after which it is no longer waiting closes `wait-resolve`, timed
  by the call that committed it, with `rakka.agent.wait.resolution`:
  `admitted` when an epoch was admitted (a delivery, a promotion, a controller
  retry, a resume or an activation), `ended` when the root can no longer admit
  one (a retirement, an expiry, a cancellation, a terminal task).

A suspension, a renewal, a delivery coalesced or deferred behind a running
epoch, a release that promotes a parked occurrence in the same transition, a
duplicate, a replay and a refusal close neither. Every committed wake delivery
also closes one `wake-admit` with `rakka.agent.wake.trigger` (the trigger
class) and `rakka.agent.wake.disposition`, the disposition
`rakka.agent.wake.dispositions` counts, including a committed `duplicate`; it
admits nothing and so closes no `wait` or `wait-resolve`. All three are
children of the root's own context, the one its creation recorded, and carry
`rakka.agent.task.id` and `rakka.agent.goal.id`.

So every span of a goal is in the root's creation trace, where its epochs
already are: a goal that runs for months has one long trace of bounded spans.
The task entity takes a sink through `AgentTaskEntityStore::with_segments`,
`AgentTaskEntity::with_segments` and
`AgentTaskEntityShardingSettings::with_segments`, and `rakka-a2a`'s agent
service passes its own to the task stores it builds. A task entity with no
sink closes none of the three, which is degraded telemetry and never an
error.

Two rows of 17.6 are absent because the operations do not exist: `embeddings
{model}` and `plan {agent.name}`. 17.6 asks for the planning span "only when
planning is reliably distinguishable", and it is not.

### Which classes have a production call site today

The vocabulary and the convention mapping are complete over the shipped
milestones; the emission is not, and this is the list rather than a silence.

| Closed by | Classes |
| --- | --- |
| The run entity | `decide`, `invoke-agent`, `effect-schedule`, `checkpoint-open`, `checkpoint-resolve`, `wait`, `wait-resolve`, `run-resume`, `run-recover` |
| The dispatcher | `tool-authorize`, `effect-dispatch`, `model-inference`, `execute-tool` |
| The task entity | `wake-admit`, and the wake wait's `wait` and `wait-resolve` |
| The A2A service | `a2a-ingress` |

The remaining classes — `autonomy-admit`, `budget-reserve`,
`budget-settle`, `validate-task-result`, `handoff`, `team-operation`,
`moderation-turn`, `workflow-invoke`, `goal-evaluate`, `delegate-to-peer`,
`memory-operation`, and `retrieval` — map to spans today but are closed by
nobody. Wiring them means threading the sink
through the team and conversation entities, as the run and task entities
already take it, and closing it at the task entity's other transitions; that
is owed rather than blocked. `delegate-to-peer`,
`workflow-invoke`, and `goal-evaluate` are additionally *covered in interval*
by `effect-dispatch`, whose `effect_kind` label distinguishes an A2A send from
a workflow start from a goal evaluation — what they lack is the convention's
own name and kind, not a measurement.

### What a retention policy can select on

[Specification 17.16](plans/rakka-agent/spec.md) asks a sampling policy to
retain eight classes of trace. A policy can only express a class if a span
carries something to match, so the mapping is recorded here rather than left
for the deployment slice to discover:

| 17.16 retention class | Selectable on |
| --- | --- |
| `ERROR` status or stable failure code | span status, `error.type`, `rakka.error.code` |
| Indeterminate effect or reconciliation | `rakka.agent.effect.status` = `indeterminate`, on the error-status dispatch span the dispatcher closes at the park and on the error-status `rakka.agent.checkpoint.open` span (kind `indeterminate-effect-reconciliation`) the run closes when it records the park |
| Security denial, policy override, revocation | the refusal code on a failed `rakka.agent.tool.authorize` span |
| Checkpoint escalation or timeout | `rakka.agent.checkpoint.kind` on `rakka.agent.checkpoint.open` |
| Recovery failure | error status on `rakka.agent.run.recover` |
| Configured high latency | the span's own duration |
| Excessive retry | `rakka.agent.effect.attempt` |
| Newly deployed version under investigation | `rakka.agent.settings_revision` |

Stale-owner conflict is the one 17.16 case with no dedicated attribute: it
surfaces today as a failed transition's stable error code rather than as a
class of its own.

### Span links and durable span identities

A segment's span id is minted at export — from the record's fields and the
exporter's emission ordinal — unless the segment carries a **durable span
identity** (`AgentTelemetrySegment::span_id`), in which case it exports under
that id verbatim. An identity is derived, never drawn
(`agent_durable_span_identity`): a hash of the trace context a durable record
already holds and the record's own identity, so two components holding the
same record derive the same id without a message between them, and one can
link to a span the other closes — before it closes. Five records carry one:

| Segment | Identity derived from | Stored on |
| --- | --- | --- |
| `effect-dispatch` (one attempt) | the effect's context, effect id, generation, attempt | nothing — re-derived by whoever links to it |
| `checkpoint-open` | the gated effect's context and the checkpoint id | `AgentCheckpoint::telemetry`, at open |
| `checkpoint-resolve` | the gated effect's context and the checkpoint id | nothing — named forward by the park, re-derived at resolution |
| `wait` (a child wait's park) | the run's context, the run, and the fan-in group's turn and timestamp (`AgentFanInCell::parked_span_identity`) | nothing — re-derived by the transition that resolves the group |
| `wait` (a wake wait's park) | the root task's context, its scope (tenant and task), and its wake controller's admission count | nothing — re-derived by the transition that ends the wait; the count moves only on the admission that ends it |

Every span link carries one attribute, `rakka.agent.link.kind`, and its
values are a bounded vocabulary held as data in `AGENT_TELEMETRY_LINK_KINDS`,
checked against the writers in both directions by
`cargo test -p rakka-agent --test telemetry_context`:

| Link kind | Written on | Points at |
| --- | --- | --- |
| `superseded-generation` | a regenerated effect's context | the generation it replaced |
| `parked-checkpoint` | `checkpoint-resolve`, and the `run-resume` the same command discharged | the `checkpoint-open` span that parked |
| `parked-wait` | `wait-resolve`, and the `run-resume` the same command closed | the `wait` span that parked the run on its children, or the root on its next wake |
| `resume-request` | `checkpoint-resolve`, `wait-resolve`, `wake-admit`, and the `run-resume` the same command closed | the span that caused the resume: the incoming request's, from the resolving command's `telemetry`; for a child wait, the child's result envelope, or the `telemetry` of `RecordWorkflowResult` or `FireFanInDeadline` when the relay or the scheduler sets one; for a wake, the `telemetry` an `AdmitWake` carries when the deliverer sets one (`AgentTaskEntityCommand::with_telemetry`) |
| `ambiguous-attempt` | the dispatcher's indeterminate `effect-dispatch` close, and the run's reconciliation `checkpoint-open` | the attempt whose outcome could not be established |
| `reconciliation-decision` | the same two segments | the `checkpoint-resolve` span of the decision the run now waits for — linked forward |

**One trace context is capped at 4 KiB** (`AGENT_TELEMETRY_CONTEXT_MAX_BYTES`, of its serialized form). The `traceparent` and `tracestate` are kept, and the links newest first while they fit, so a regenerated effect can show fewer than eight `superseded-generation` links, the oldest having been dropped.

**A link can point at a span nobody exported.** A `parked-wait` link names
the identity the park derived, and no span was exported under it when the
park was committed by a build from before issue #70, while no segment sink was
wired, or under a run context that a later `Assignment` rewrote on a build
from before issue #224's fix. A wake wait's link does the same for a park
committed by a build from before issue #225 (a goal idle at the upgrade) or
while the task entity had no sink. A tail sampler that drops the park span has the
same effect, routinely. A link to an absent span is valid OpenTelemetry; read
it as a park the backend does not hold, not as an error. Storing the identity
would remove only the rewrite, which a build with that fix no longer makes, so
it is derived.

`error.type` is a bounded vocabulary, held as data in
`AGENT_SEGMENT_ERROR_TYPES` and checked against the call sites in both
directions by `cargo test -p rakka-agent --test metric_catalogue`, because
`AgentTelemetrySegment::failed` takes a `&'static str` and the compiler can
check nothing about it:

| `error.type` | Written by |
| --- | --- |
| `rakka.agent.authority` | the dispatch authority's refusals |
| `rakka.agent.dispatch` | the dispatcher's own attempt failures |
| `rakka.agent.effect` | effect outcomes, including the indeterminate park |
| `rakka.agent.model` | the model adapter call |
| `rakka.agent.outbox` | durable effect acceptance |
| `rakka.agent.recovery` | run recovery |
| `rakka.agent.tool` | tool execution |
| `rakka.a2a.ingress` | the A2A edge (`rakka_a2a::agents::A2A_INGRESS_ERROR_TYPE`) |

The last is the protocol adapter's, not the agent domain's, and is deliberately
outside `AGENT_SEGMENT_ERROR_TYPES`: `rakka-agent` does not write it and could
not keep the entry honest. `rakka.error.code` beside it is the subsystem's own
stable code, bounded at `AGENT_SEGMENT_ERROR_CODE_MAX_LENGTH` — a *code* is a
short stable string, and an unbounded one would be an error message wearing a
code's name.

### Two vocabularies, and why the log one is wider

`AGENT_SPAN_ATTRIBUTE_KEYS` is the closed set a span may carry.
`AGENT_LOG_ATTRIBUTE_KEYS` is a **superset**, adding the substrate's durable
correlation identities — `run_id`, `correlation_id`, `causation_id`,
`audit_event_id`, and the rest. That is not a weaker rule, it is a different
one: [17.13](plans/rakka-agent/spec.md) asks a structured log to carry exactly
the identities [17.12](plans/rakka-agent/spec.md) forbids on a *metric*, so
applying the span list to logs would strip the audit trail while claiming to
redact it. Content, credentials, prompts, completions, tool payloads, and
memory records are on neither list, so nothing Rakka writes puts them on either
surface.

### What the libraries under Rakka log

The two lists hold for what Rakka writes. Two libraries it calls write lines of
their own, with content in them:

- **`rig`** logs prompts and model answers: at `ERROR` an answer from Gemini it
  cannot read, at `DEBUG` every answer from OpenRouter, and at `TRACE`
  everything. `RigModelAdapter` and `RigProviderAdapter` turn rig's lines and
  spans off while a call runs (issue #364), so none of it reaches a `tracing`
  subscriber. The deployment's own HTTP client still logs. Two cases need a
  filter that drops every target that starts with `rig` (`rig=off` in an
  `EnvFilter`): a process that has only a `log` logger and no `tracing`
  subscriber, and an application that calls rig itself.
- **`rmcp`**, the MCP library under `rakka-agent-mcp`, logs what a server sends.
  Rakka takes most of it out before rmcp sees it (issue #367): a page or any
  other answer that is not MCP, which can repeat the credential the server was
  sent, the server's notifications and instructions, and the path and query of
  an address that cannot be reached. What still comes through:
  - at `ERROR`, the value of a `Content-Type` header that is not one of MCP's,
    and the id of a session that could not be ended;
  - at `WARN`, the name of a tool whose `x-mcp-header` annotation is not valid,
    with that annotation, the id of a request the server made and rmcp refused,
    the id of the last event before a stream broke, and the id of a session that
    took too long to end;
  - at `INFO`, the server's name and version, without the credential, and the id
    of a session that has ended;
  - at `DEBUG`, a request the server makes, an error or a notification it sends
    as an event before it answers the handshake, the id of the last event before
    one that is not a message, and a line a child process prints that is not a
    message;
  - at `TRACE`, every other message of a session: its list of tools, a tool's
    arguments and answers, the server's requests, and its MCP errors.

  Only the server's name and version have the credential taken out. A server
  that repeats it in anything else on this list, most likely an MCP error, still
  puts it in the log at that level. To drop all of these, drop the target `rmcp` in the subscriber's filter
  (`rmcp=off` in an `EnvFilter`).

A class with no call site is not a silent gap in the suite:
`tests/telemetry_segments.rs` asserts the classes above against a real run and
a real dispatch pipeline, and `tests/otel_span_mapping.rs` maps every class,
so a row added to the emission is already covered by the mapping proof.

### The model in a span name, and the key it must match

The convention names a chat span `{gen_ai.operation.name} {gen_ai.request.model}`,
so the name embeds a dimension that must exist as an attribute for a query to
group by it. `gen_ai.request.model` carries the deployment's bounded model
profile — Rakka's adapter contract is provider-neutral, so it never sees a
provider's internal model string. `gen_ai.agent.version` carries the agent
definition revision and nothing else.

A deployment that configures no profile is the *default* configuration, not an
error: the span is named `chat`, and no model attribute is written, because
Rakka has nothing to name. It is emphatically not named `chat ` — a class
differing from `chat` by an invisible character, which every backend groups
separately — and `AgentOtelSpanExport::validate` now refuses a name with
surrounding whitespace so no other joined name can reintroduce the same class.

### Why the agent's name is not in the span name

`invoke_agent` carries no name. 17.6 forbids a span name to embed an agent
identifier, and `AgentId` is an identifier however bounded it is — so the
identity rides `AgentSegmentIdentity` and reaches the export as
`gen_ai.agent.id`, an access-controlled attribute
([17.3](plans/rakka-agent/spec.md)), never a name. A deployment that configures
a bounded telemetry or template name can supply it; Rakka does not invent one
from the id it happens to hold.

## Repeatable commands

```sh
cargo test -p rakka-agent --test metric_catalogue
cargo test -p rakka-agent --test agent_metrics
cargo test -p rakka-agent --test telemetry_segments
cargo test -p rakka-core --test observability_exporters
```
