# A continuous goal's wake wait is parked and resolved as spans that link (issue #225)

Design. Branch to be cut from `main` at `68b435ba`.

## 1. Why

Specification 17.4 lists "checkpoint/timer park and later resume" among the
bounded trace segments an agent session is made of. 17.5 says that after a
long wait the runtime SHOULD start a new bounded segment and link it to the
span that parked the wait and to the span of whatever caused the resume. 17.6
requires a `rakka.agent.wake.admit` span for continuous wake/epoch admission,
"linked to timer/event/A2A trigger with bounded outcome class".

Issue #70 asked for wait segments on timer and child waits. #223 (merged as
`ce8532c0`) built the child waits only, by the owner's choice. The timer half
became #225. It is recorded as owed in
`docs/rakka-agent-telemetry-validation-matrix.md` ("A timer wait closes no
park segment").

**What a deployment sees today.** A continuous goal's root task runs one epoch
per admitted wake occurrence. Between epochs it waits. Nothing records that
wait, so the admission that ends it has nothing to link back to. `wake-admit`
is one of the 13 segment classes the matrix lists with no production call
site.

**There is no consumer yet.** The host does not serve the `continuous_goals`
capability family ("no A2 wiring serves" it, `rakka-host-commands`
`task_port.rs`), and it leaves #223's two trigger-context fields empty. This
work closes a specification gap and the matrix's owed line. It is not a host
request.

## 2. What exists (main `68b435ba`)

- **The task entity closes no segments.** `AgentTaskEntityStore` carries a
  metrics recorder and a wake-timer parker but no `AgentSegmentSink`. Neither
  do `AgentTaskEntity` or `AgentTaskEntityShardingSettings`.
  `AgentSegmentIdentity::of_task` has no caller, so `rakka.agent.task.id` and
  `rakka.agent.goal.id` are allowlisted and written by nothing.
- **The task's trace context.** `AgentTask::telemetry` is set once, from the
  creation's context, sanitized (`task.rs`, `create_task`), and never rewritten.
  Every epoch's creation exchange already carries it (`owe_epoch_creation`), so
  a goal's epochs already share the root's trace.
- **How a wake arrives.** Every trigger path delivers an occurrence as
  `AgentTaskEntityCommand::AdmitWake { operation_id, binding }`, built through
  `wake_admission_command`. In this repository only the shared scanner
  (`wake_scanner.rs`) builds one; event, A2A and callback deliveries are
  application-built. The command carries no trace context, and neither does
  the timer entry or the binding.
- **How an epoch starts.** `admit_wake` admits a fresh occurrence or promotes
  the oldest parked one. Promotions also happen in a release (the epoch result
  exchange, or `CompleteWakeOccurrence`), `ResumeContinuousGoal`,
  `ActivateGoal` and `ResumeGoal`. Each admission goes through one function in
  `wake.rs` that pushes the active slot and increments
  `AgentWakeCounters::admitted`, a monotone count.
- **The before/after recipe is already here.** The task measures epoch
  admissions as a difference of `admitted` across a committed transition
  (`wake_admitted_total` before, `record_admitted_epochs` after) in
  `transition` (every command arm) and in `accept`. Lifecycle and goal-status
  transitions are measured the same way, including in some settle-pass steps.
- **What #223 left to build on:** the `wait` and `wait-resolve` classes with
  `rakka.agent.wait.kind`; the `parked-wait` and `resume-request` link kinds;
  a park identity derived at both ends and stored nowhere
  (`AgentFanInCell::parked_span_identity`); the optional
  `#[serde(default)] telemetry` command field set through `with_telemetry`;
  and the measurement recipe in section 9 of
  `docs/superpowers/specs/2026-11-26-child-wait-segments-design.md`.

## 3. The owner's decisions (2026-12-01)

1. **The task closes the park** (option A), not the wake-timer store. The
   store is shared and passive, and an application often schedules many
   occurrences ahead, so "scheduled" is not "the task is waiting".
2. **`wake-admit` is emitted** on every committed `AdmitWake`.
3. **Every trigger counts.** The park belongs to the task, not to the
   trigger, so any door that ends the wait closes its resolution.
4. **The trigger is linked through an optional, unstored `telemetry` field on
   `AdmitWake`** (option 2), #223's pattern. No trace context is stored on the
   timer entry (option 3 was declined for now: nobody would fill it). The
   `AdmitWake` field is the seam a stored timer context would feed later.

## 4. Goals, non-goals, anti-goals

**Goals:**

- A committed transition that leaves a continuous root waiting (section 5.1)
  closes one `wait` segment of kind `wake`, exported under a derived durable
  span identity.
- A committed transition that ends that wait closes one `wait-resolve` of
  kind `wake`, whatever the rest of the call does. It links the park
  (`parked-wait`) and, when the transition was an `AdmitWake` carrying a
  trace context, the trigger (`resume-request`).
- Every committed `AdmitWake` closes one `wake-admit` segment with its trigger
  class and its disposition, linking the trigger when the command carries a
  context.
- The task entity accepts a segment sink on every driver: the facade, the
  actor and the sharding settings.
- `AdmitWake` accepts an optional trace context, wire-compatible both ways.

**Non-goals:**

- A trace context stored on the wake-timer entry or the binding.
- A trace context on `ResumeContinuousGoal`, `ActivateGoal`, `ResumeGoal` or
  `CompleteWakeOccurrence`. A wait those end links the park only.
- A context the scanner sets on the commands it builds.
- The other 12 unemitted classes and the rest of the task entity's
  operations: no `validate-task-result`, `handoff`, `goal-evaluate` or
  `autonomy-admit` here.
- Any change to run segments, or to how many of them any test sees.
- Moving every wait of a long-lived goal out of the root's creation trace.
  The epochs are already in it; the new spans follow (section 5.8).

**Anti-goals:**

- Any durable state, decision or status reading a segment (17.1).
- A new durable field on the task, the controller, the timer entry or the
  binding.
- A segment for a transition that did not happen: a duplicate reply
  (`AgentTaskEntityReply::Duplicate`), a replay or a refusal closes none of
  the three. A committed `AgentWakeDisposition::Duplicate` is a different
  thing: it is a recorded transition, and it closes a `wake-admit` (5.4).
- A `wait` for a root that can never admit: one with no epoch spec, or with
  a human-owned epoch definition an earlier build created (issue #238).

## 5. The design

### 5.1 When a root is waiting

A task is **waiting** when all of these hold:

- it is a continuous root (`goal_mode.continuous()`);
- it has a runnable epoch spec: one exists, and its definition is
  agent-owned (`human_owned_epoch(task)` names none);
- it is not terminal and carries no cancellation marker;
- its wake lifecycle is not terminal (not `Expired` or `Retired`);
- its controller holds no active occurrence (`active()` is empty, or no
  controller exists yet).

This is `continuous_epoch_agent`'s guard plus an empty active list. It
deliberately counts a `Suspended` lifecycle and a `Proposed` or paused goal as
waiting: the root holds no epoch and could admit one later. A suspension or a
pause neither ends nor restarts the wait. Under a `Parallel` overlap policy the
root is waiting only when no epoch at all is active; a free slot beside a
running epoch is not a wait.

The **wait marker** of a task is `Some(admitted)` when it is waiting, where
`admitted` is the controller's `counters().admitted` (0 when no controller
exists), and `None` otherwise.

### 5.2 Where parks and resolutions are found

For every committed transition T of the task, compare the wait marker before
T with the marker after it:

- **Park.** If the marker after T is `Some(n)` and the marker before T is not
  `Some(n)`, T closes `wait`.
- **Resolution.** If the marker before T is `Some(m)` and the marker after T is
  not `Some(m)`, T closes `wait-resolve` for the wait `m`.

A transition can do both (in principle, a marker that moves from `Some(m)` to
`Some(n)`); it then closes both.

**Where it lives.** Wherever a task transition commits. Found by search at
`68b435ba`:

- `transition`, which every command arm uses;
- `accept`, around `self.host.accept`: the epoch result's release;
- the settle-pass commits that call `self.host.initiate` directly:
  `observe_goal_deadline`, `observe_unclaimed_expiry`,
  `request_agent_terminated_cancellation` (the terminated-agent and
  idle-root steps), `settle_requested_cancellation`, `decide_assignment`,
  `park_owed_rewakes`, `flush_history`, and the handoff, team and dependency
  settlements;
- `drive_pending_exchanges` in `settle_side_effects`, which settles replies.
  #223's final review found this one missed.

The builder re-runs the search (`.initiate(`, `self.transition(`,
`host.accept`, `drive_pending_exchanges`) and covers every commit that can
change the marker. A commit shown unable to change it may be skipped, with the
reason in section 9. A wrapper around the host's commit is an acceptable way
to cover them all.

**Which transitions are expected:**

- **Parks:** the creation of a continuous root; the epoch result's release
  when nothing is promoted; `CompleteWakeOccurrence` when nothing is promoted;
  an epoch creation refused in a way that frees its slot, if one exists.
- **Resolutions by admission:** `AdmitWake` (a fresh admission, a promotion,
  or a consumed controller retry that promotes), `ResumeContinuousGoal`,
  `ActivateGoal`, `ResumeGoal`.
- **Resolutions by ending:** a retirement, an expiry observed by any
  transition, a cancellation (which retires the gate), a terminal task, a goal
  decided by its criteria (which retires the gate, #236), and the idle-root
  cancel of a terminated agent (#236).

A release that promotes a parked occurrence in the same transition is never
waiting, so it closes nothing.

**What closes nothing.** A duplicate, a replay and a refusal commit no
transition. A transition that leaves the marker as it was (a coalesced or
deferred delivery while an epoch runs, a suspension of an idle root, a
renewal) closes nothing.

### 5.3 The park's identity

`agent_durable_span_identity(task_context, &["wait", "wake", <task scope
key>, <admitted>])`, where:

- `task_context` is `AgentTask::telemetry`;
- the task scope key is `AgentTaskScope::key()` (tenant and task), so two
  roots created inside one request do not share an id;
- `admitted` is the marker's count, as a decimal string.

**Why it holds at both ends with nothing stored:** the context is never
rewritten after creation, and `admitted` changes only on an admission, which
is a resolution. So whatever reads the marker before the resolving transition
reads the count the park was derived from. A root with no trace context
derives no identity: its `wait` exports under a minted id, and its
`wait-resolve` carries no `parked-wait`.

The derivation lives in one function both ends call, for example a method on
the controller state or a free function in `task.rs`.

### 5.4 The three segments

**`wait`** (`AgentSegmentOperation::Wait { kind: "wake" }`):

- zero-width at the parking commit's injected `now`, as `checkpoint-open` and
  the child `wait` are;
- exported under 5.3's identity;
- attribute `rakka.agent.wait.kind = wake`;
- outcome `Ok`.

**`wait-resolve`** (`AgentSegmentOperation::WaitResolve { kind: "wake" }`):

- measures the call that committed the resolution, as the child
  `wait-resolve` does;
- attribute `rakka.agent.wait.kind = wake`;
- a bounded resolution attribute with two values: `admitted` (the marker
  ended because an epoch became active) and `ended` (the root stopped being
  able to admit);
- links `parked-wait` (5.3's identity, when derivable) and `resume-request`
  (the `AdmitWake` context, when it was the resolving transition and carried
  one);
- outcome `Ok`.

**`wake-admit`** (`AgentSegmentOperation::WakeAdmit`):

- closed by the `AdmitWake` arm once its transition commits with an
  `Applied` reply, before the settle pass, so a later settle failure does not
  lose it;
- measures that call;
- attributes: the trigger class (`AgentWakeTriggerKind::as_label`) and the
  disposition (`AgentWakeDisposition::as_label`), both closed vocabularies;
- links `resume-request` when the command carries a context;
- exported under a minted id: nothing links to it;
- outcome `Ok` for every committed disposition, including `Barred`, `Fenced`
  and `Dropped`. The disposition attribute is the outcome class 17.6 asks for.
- one span per disposition `rakka.agent.wake.dispositions` counts, and no
  other: that metric counts every `Applied` reply's disposition, including a
  committed `duplicate`. The controller answers `Duplicate` inside a committed
  transition for an occurrence redelivered past the task's operation window
  (`wake.rs`, the `recent` ring check) and for a scheduled occurrence at or
  below the watermark (a different wake id, so a different operation id, which
  passes the replay check). Such a delivery closes a `wake-admit` with
  disposition `duplicate`. It admits nothing, so it closes no `wait` or
  `wait-resolve`. An entity-level `Duplicate` reply closes nothing.

**All three** are children of the task's context
(`AgentTask::telemetry`), with the causes as links, the way every run segment
is a child of the run's context. Their identity is `of_task` plus the goal:
`rakka.agent.task.id` and `rakka.agent.goal.id` get their first writer. A
task with no context still closes all three.

**Span names.** The mapping names `Wait { kind: "children" }` and its resolve
`rakka.agent.run.wait` and `rakka.agent.run.wait.resolve` today. A task's wait
is not a run's. The mapping names the `wake` kind `rakka.agent.wake.wait` and
`rakka.agent.wake.wait.resolve`, beside `rakka.agent.wake.admit`, and leaves
the child names unchanged. The class labels stay `wait` and `wait-resolve`.

**Attribute keys.** The new keys (trigger class, disposition, wait resolution)
go into `AGENT_SPAN_ATTRIBUTE_KEYS` *and* the Collector YAML's
`transform/allowlist`, both span and log lists. `collector_allowlist.rs` holds
that bijection, and in #223 only a whole-crate run caught the miss. Reuse an
existing key where one carries the value. No ids, occurrence values or
timestamps (17.6).

### 5.5 `AdmitWake`'s trace context

- **The field.** `AgentTaskEntityCommand::AdmitWake` gains
  `#[serde(default)] telemetry: AgentTelemetryContext`. It is sanitized
  (`sanitize_agent_telemetry_context`) where it is read, not only where it is
  set; #223 deferred that point as minor 9.5, and here it costs nothing. It is
  never persisted.
- **Constructors.** `wake_admission_command(binding)` keeps its signature
  and leaves the context empty. A `with_telemetry` method sets it, the way
  #223's run commands do.
- **Wire.** The command enum has no `deny_unknown_fields`: an older build
  ignores the key, and a command written without it decodes to an empty
  context. A JSON-literal test holds the second.
- **Source.** Adding a field to the variant breaks struct literals and
  exhaustive patterns that name its fields. The host references neither
  (checked at its `9d94c1d`). Tests and examples in this repository are
  updated. The CHANGELOG says so, as #223's did.

### 5.6 The segment sink on the task entity

- `AgentTaskEntityStore::with_segments(Arc<dyn AgentSegmentSink>)`, mirrored
  on `AgentTaskEntity` and `AgentTaskEntityShardingSettings`, following the
  run entity's names and shapes.
- Every driver that commits a task transition carries the same wiring:
  - the facade a caller drives;
  - the sharded actor;
  - `rakka-a2a`'s `A2AAgentService::task_store`
    (`crates/rakka-a2a/src/agents/service.rs`). It commits `Cancel` against a
    task and runs `settle_side_effects`, which can end an idle root's wait
    (the idle-root step, #236). It already holds a segment sink for ingress
    (`with_segments`), and passes that sink to its task stores as it passes
    its metrics recorder;
  - every testkit fixture that builds a task facade (`testkit.rs`) and that
    a test here needs to observe.
  An unwired driver closes nothing; that is degraded telemetry, never an
  error.
- Closing a segment never fails the transition and never reads back into
  durable state.

### 5.7 What a deployment sees

- Per idle stretch of a continuous goal: one `rakka.agent.wake.wait` at the
  park and one `rakka.agent.wake.wait.resolve` at its end.
- Per committed wake delivery: one `rakka.agent.wake.admit`.
- Nothing changes for a deployment that wires no sink on its task entities,
  which is every deployment today.
- No durable field, status, decision kind, error code or metric is added.

### 5.8 Known properties, not changed here

- **Every span of a goal is in the root's creation trace.** That is where its
  epochs already are. A goal that runs for months has one long trace with
  bounded spans in it.
- **A `parked-wait` link can point at a span nobody exported.** That happens
  when the park was committed by a build from before this change (a goal idle
  at the upgrade), while no sink was wired, or when a sampler dropped it. A
  link to an absent span is valid OpenTelemetry. #223's 5.8 says the same.

## 6. Proof

Integration tests go in `crates/rakka-agent/tests/`, one concern per file,
for example `wake_wait_segments.rs`, using the existing continuous-goal
fixtures with an `InMemoryAgentSegmentSink`.

| Case | Asserted |
| --- | --- |
| A continuous root is created | one `wait` (kind `wake`) under the derived identity for count 0 |
| A scheduled occurrence is admitted by the scanner | one `wake-admit` (trigger `durable-timer`, disposition `admitted`); one `wait-resolve` (`admitted`) linking `parked-wait` equal to the park's exported id; no `resume-request` |
| The same through `AdmitWake` carrying a context | `wake-admit` and `wait-resolve` both link `resume-request` to it |
| The epoch's result releases with nothing parked | one `wait` under the identity for count 1 |
| The result releases and promotes a parked occurrence | no `wait`, no `wait-resolve` |
| A delivery while an epoch runs (coalesced or deferred) | one `wake-admit`; no `wait`, no `wait-resolve` |
| A duplicate reply or a replayed `AdmitWake` | nothing |
| A scheduled occurrence at or below the watermark (a committed `duplicate` disposition) | one `wake-admit` with disposition `duplicate`; no `wait`, no `wait-resolve` |
| An idle root cancelled through the A2A service | `wait-resolve` (`ended`), closed through the service's task store |
| A refused `AdmitWake` (goal mismatch, operation mismatch, #238's refusal) | nothing |
| A controller retry delivered through the timer store promotes a backed-off occurrence | `wake-admit` (trigger `controller`) and `wait-resolve` (`admitted`) |
| `ResumeContinuousGoal` promotes a suspended-parked occurrence | `wait-resolve` (`admitted`) with `parked-wait` only |
| `ActivateGoal` promotes on a `Proposed` root | the same |
| An idle root is retired, expires, or is cancelled | `wait-resolve` (`ended`) |
| A suspension of an idle root | nothing |
| Passivated and recovered between park and resolution | the same park identity is linked |
| A root with no trace context | all segments close; `wait-resolve` carries no `parked-wait` |
| A root with no epoch spec, or a human-owned one | no `wait` |
| An admission whose settle pass fails | `wake-admit` and `wait-resolve` closed once; the re-driven call closes none |
| JSON for `AdmitWake` without `telemetry` | decodes to an empty context |
| The mapping | `Wait`/`WaitResolve` of kind `wake` map to the `rakka.agent.wake.wait*` names; kind `children` keeps the run names |

**Measured before anything is written about the change** (#191's lesson):
log every segment the crate's tests close, before and after, with
`--no-fail-fast`. Every existing class's per-test tally must be unchanged. The
CHANGELOG states the measured figures for the three new spans.

**Falsification.** Break each guard, see its proof fail, restore:

- derive the resolution's identity from `admitted + 1`;
- drop the scope key from the identity material (two roots in one request);
- skip the marker comparison in `accept`, in `transition`, and in each
  settle-pass commit that can end a wait;
- close `wait-resolve` without the "waiting before" check;
- close `wait` when the marker is unchanged;
- count a root with no runnable epoch spec as waiting;
- close `wake-admit` on an entity `Duplicate` reply;
- drop the sink from the A2A service's task store;
- `deny_unknown_fields` on the command enum.

## 7. Docs

- **`docs/rakka-agent-observability-catalogue.md`:** the class table's
  `wait`/`wait-resolve` rows gain the `wake` kind and its span names;
  `wake-admit` moves to the production call-site table under the task entity
  (15 of 27 classes); the identity table gains the wake park row ("the task's
  context, the task, and the controller's admission count; stored on
  nothing"); the link table's `parked-wait` and `resume-request` rows gain
  their new writers; the task entity's segment sink is documented with
  5.8's notes.
- **`docs/rakka-agent-telemetry-validation-matrix.md`:** 17.4's count; the
  17.11 row's "a timer wait closes no park segment" and the matching "Owed"
  bullet become met, naming the proofs; the "Owed" bullet on `of_task`
  narrows to what is still unwritten (`rakka.agent.delegation.id`).
- **`CHANGELOG.md`:** an Added entry (5.7, with the measured figures), the
  optional field, the source break on `AdmitWake`'s fields, and the A2A
  service's task stores now carrying its segment sink.
- **`docs/rakka-compatibility.md`:** the optional field, following how #223's
  fields were recorded.

## 8. Left to the builder

- Where the wait predicate, the marker and the identity function live.
- How the comparison reaches every commit (5.2): per site, or a wrapper.
- The attribute key names and the reuse of existing keys, within 5.4.
- How `with_telemetry` is spelled on the command.
- The test file layout, one concern per file, and which fixtures need the
  sink.
- Any exhaustive `AgentSegmentOperation` or GenAI operation list the compiler
  or the mapping tests point to.

## 9. Calls made in the design (the owner's to reverse)

- **What counts as waiting (5.1).** A suspended, proposed or paused root
  with no epoch running is waiting. A suspension does not end the wait. Under
  `Parallel`, only "no epoch at all" is a wait.
- **The park's identity material (5.3):** the task's context, the task scope
  key, and the controller's admission count.
- **Span names (5.4).** The `wake` kind maps to `rakka.agent.wake.wait` and
  `rakka.agent.wake.wait.resolve`; the child names stay as they are.
- **`wake-admit` mirrors the disposition metric (5.4),** including a
  committed `duplicate` disposition. Found by the builder check.
- **The A2A service's task stores carry its sink (5.6).** Found by the
  builder check; it follows the every-driver rule.
- **The identity carries the goal (5.4),** so `rakka.agent.goal.id` gets its
  first writer alongside `rakka.agent.task.id`.
- **The command's context is sanitized where it is read (5.5),** closing for
  `AdmitWake` what #223 deferred as a minor.

## 10. As built

Branch `wake-wait-segments` off main `68b435ba`, executed natively from
`docs/superpowers/plans/2026-12-01-wake-wait-segments.md`.

### 10.1 What was built

- **Vocabulary and mapping** (`observability.rs`, `otel.rs`, the Collector
  YAML): `AGENT_WAIT_KIND_WAKE`, `AGENT_WAIT_RESOLUTION_ADMITTED` /
  `_ENDED`, and the three attribute keys
  (`rakka.agent.wait.resolution`, `rakka.agent.wake.trigger`,
  `rakka.agent.wake.disposition`) in `AGENT_SPAN_ATTRIBUTE_KEYS` and both
  allowlists. `AgentGenAiOperation::WakeWait` and `::WakeWaitResolve` map the
  `wake` kind; the `children` kind is unchanged.
- **The task entity's sink and `wake-admit`** (`task.rs`, `testkit.rs`):
  `with_segments` on the store, the actor and the sharding settings;
  `install_segments` on the test kit's task transport and wake delivery;
  `AdmitWake`'s `telemetry` field, `with_telemetry`, and
  `trigger_telemetry`, which sanitizes at read. `close_wake_admit` runs after
  the command's metrics and before the settle pass.
- **The wait's park and resolution** (`task.rs`): `wake_wait_marker`,
  `wake_wait_span_identity`, a `WakeWaitReading` (marker and admission count)
  taken before a commit and read again after it, and `close_wake_wait`, which
  closes the resolution, then the park. The resolution is `admitted` when the
  admission count moved past the waited count, `ended` otherwise.
- **`rakka-a2a`:** `task_store` passes the service's sink.

### 10.2 The commit points

Re-searched (`.initiate(`, `self.transition(`, `host.accept`,
`drive_pending_exchanges`); none is skipped.

| Commit point | How it is compared |
| --- | --- |
| A command's transition (all 17 `.transition(` calls, every one inside `apply_once`) | once around `apply_once`'s match, on an `Applied` reply, with the command's trigger; `transition` keeps the raw host call, so nothing closes twice |
| `accept` (an epoch's result) | around `self.host.accept`, on success |
| The 12 settle-pass `initiate`s: `settle_handoff_resolution`, `settle_team_claim_resolution`, `settle_team_terminal_notice`, `settle_dependency_registrations`, `settle_dependent_notifications`, `observe_goal_deadline`, `observe_unclaimed_expiry`, `request_agent_terminated_cancellation`, `settle_requested_cancellation`, `park_owed_rewakes`, `decide_assignment`, `flush_history` | one wrapper, `initiate_observing_wait`; some cannot change the marker (a history flush, a parked re-wake), and wrapping them costs one reading each |
| `drive_pending_exchanges` in the settle pass | around the drive, whether or not it errored |

The wrapper and the drive compare even after an error. A failed write leaves
the host's cached record as it was, so the reading after it equals the one
before. A lost compare-and-set drops the record instead, and a dropped record
reads as nothing to compare. A drive that fails part-way still reports the
settlements it committed, unless the failure is a lost compare-and-set: that
drops the record, so a settlement earlier in the same drive that ended the
wait closes no `wait-resolve` (final review M1, accepted as degraded
telemetry).

### 10.3 The plan's review focus

1. **Parallel policy with two epochs:** the root parks only when neither
   runs, under count 2 (`a_parallel_root_parks_only_when_no_epoch_runs`; the
   fixture needs `unbounded_task_definition()`, or its loop budget defers the
   second epoch on `LoopIterations`).
2. **An epoch creation refused by its target:** the target refuses with
   `task-already-created` when a task already lives at the epoch's derived
   scope. The root's participant settles nothing on a `Creation` reply, so the
   root holds the slot: no park follows, and the admission's resolution
   stands (`an_epoch_creation_refused_by_its_target_leaves_the_root_holding_its_slot`).
   The held slot is pre-existing behaviour and not this issue's; it is raised
   with the owner.
3. **Two roots in one request:** the scope key separates them
   (`two_roots_under_one_context_derive_different_identities`).
4. **A suspended idle root resumed with nothing parked:** the wait stays open,
   and the next admission links the count-0 park
   (`resuming_with_nothing_parked_keeps_the_wait_open`).
5. **A crash after the commit, then a re-drive:** a settle pass that fails
   after the resolving commit leaves `wake-admit` and `wait-resolve` closed
   once, and the re-drive's `Duplicate` closes neither
   (`a_resolution_whose_settle_pass_fails_closes_once`). A store that commits
   the resolving write and then reports an error leaves the cache at the old
   record, so that call closes nothing and the re-drive answers `Duplicate`:
   the segments of that one commit are lost. Telemetry never fails a
   transition.

### 10.4 Measured

Every segment the `rakka-agent` and `rakka-a2a` tests close was tallied by
binary, test, class and wait kind, through a temporary hook in
`InMemoryAgentSegmentSink::record`, on main (a worktree at `68b435ba`) and
on the branch (`--tests --no-fail-fast`, both exit 0):

- main closes 2,200 segments, the branch 2,285;
- no (binary, test, class, kind) count that main has changed;
- the new tests close 31 `wait` (kind `wake`) in 28 tests, 26 `wait-resolve`
  in 25, and 27 `wake-admit` in 20, plus one `a2a-ingress`, the new A2A
  test's own cancel. No earlier test wires a sink on a continuous root's
  task entity, so none closes a new span.

### 10.5 Falsification

Each guard was broken, its proofs run (`--lib`, `wake_wait_segments`,
`wake_admit_segment`; the A2A break ran `agents_surface`), and the source
restored (`git status` clean).

| Break | Failing proofs |
| --- | --- |
| the resolution's identity from `admitted + 1` | 9, e.g. `a_scanned_admission_resolves_the_wait_and_links_the_park`, `a_park_survives_passivation` |
| the scope key dropped from the material | 11, including the unit test `two_roots_under_one_context_derive_different_identities` |
| no comparison around `accept` | 3: the release, the controller retry, the parallel root |
| no comparison around a command | 21 |
| no comparison in the settle-pass wrapper | 2: the goal deadline, the terminated agent's idle root |
| `observe_goal_deadline` through the raw host | 1: `a_goal_deadline_observed_on_a_settle_pass_resolves_it_ended` |
| `request_agent_terminated_cancellation` through the raw host | 1: `a_terminated_agents_idle_root_resolves_it_ended_on_its_settle_pass` |
| no comparison around the reply drive | 1: `a_dependency_outcome_settled_from_a_reply_resolves_it_ended` |
| the resolution without the "waiting before" check | 18 |
| `wait` closed when the marker is unchanged | 15, e.g. `suspending_an_idle_root_closes_nothing` |
| the marker ignores a human-owned epoch | 1: `a_root_whose_epoch_is_human_owned_waits_for_nothing` |
| the marker ignores a missing epoch spec | 3, including `a_root_with_no_epoch_spec_parks_nothing` |
| `wake-admit` closed on an entity `Duplicate` (in the replay's early return) | 2: `a_replayed_admission_closes_nothing`, `a_resolution_whose_settle_pass_fails_closes_once` |
| `deny_unknown_fields` on the command enum | 1: `admit_wake_without_a_trace_context_decodes_to_an_empty_one` |
| the A2A `task_store` without the sink | 1: `cancelling_an_idle_continuous_root_closes_its_wake_wait_resolve` |
| the sharded entity factory without the settings' sink | 1: `a_sharded_task_entity_closes_the_wake_segments_through_its_settings_sink` (added by the final review's I1) |

Three breaks first survived, each for a reason now fixed:

- **The settle-pass wrapper, and the drive.** No test ended a wait through a
  settle-pass commit or a reply's settlement. Three tests were added:
  - a goal deadline observed on the settle pass;
  - a terminated agent's idle root (#236);
  - a dependency outcome carried on a registration receipt.
- **`wake-admit` on a `Duplicate`.** The first break widened the close's
  pattern, which an entity `Duplicate` never reaches: `apply_once` answers a
  replay before any close. The break was moved into that early return.
- **`deny_unknown_fields`.** The first attempt put the attribute before the
  derive, a compile error. It now sits on the enum's `serde` attribute.

### 10.6 Calls made while building

- The resolution's label follows the admission count, not "an active epoch
  after": `admit_binding` is the only writer of `active` and always moves the
  count, so the two agree whenever the root was waiting, and the count also
  labels a commit that moves the marker from one count to another.
- The command path is compared around `apply_once`'s match, not inside
  `transition`, where the trigger is not in scope.
- The settle-pass wrapper and the drive compare after an error too (10.2).
- `trigger_telemetry` returns an owned, sanitized context. The test kit's
  transports take `install_segments(&self, ..)` over a shared slot, because
  the fixture installs its sink after the router has cloned them.
- Test names split where one brief name covered several cases, and the A2A
  test lives in `agents_surface.rs`, whose fixture already gives the service
  a sink.
