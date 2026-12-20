# What a run does when its record is full (issue #266)

Status: design, 2026-12-19, revised after the builder check. Branch
`run-record-full`, off `main` at `3a23c0f0`.

## Why

A run keeps everything it is working on in one durable record, held to
208 KiB (`AGENT_RUN_MATERIALIZED_MAX_BYTES`). Today a transition that would
leave the record over that size is refused `run-state-too-large`, and a
refused transition is never written. The next try starts from the same record
and is refused the same way, so the run is stuck for good: it neither works
nor ends, and nothing tells its task.

The code's answer has been a proof: a 128 KiB reserve
(`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`) that is meant to hold everything an
accepted run can still add. Issue #266 lists six places where that proof does
not hold. Patching the proof for each one leaves the next omission as another
stuck run.

The owner's decision is that a run whose record is full must **fail clearly**.

## Goals

- A run never gets stuck because of its record's size, or because text grew
  when it was stored.
- The result of a call the run already sent is always recorded.
- A run that can't start its next piece of work ends `Failed`, with a stable
  code its task and parent can read.
- One trace context has a total size limit.
- A run that has delegated a lot can still write memory and have its goal
  evaluated, in all but extreme cases.
- The reserve's documentation says only what its tests prove.

## Non-goals

- Raising 208 KiB or 128 KiB.
- The room rule of #259 (`check_room`) and what the interception door admits
  (`coordination_door_headroom`). Both stay as they are.
- The size checks of other entities (task, team, conversation).
- Dropping finished effects of other kinds from earlier turns. #259 left them
  on purpose.

## Anti-goals

The change is a failure if any of these can happen:

- A run fails because a session-memory store or a decision sink is down.
- A run whose only step left is to propose its answer is stopped from
  proposing it.
- A result is dropped, or a command is refused, over its telemetry.
- An older build in the same fleet can't read a record this build wrote.

## What the code does today (at `3a23c0f0`)

All in `crates/rakka-agent/src/`.

**The size checks.** After acceptance, `run.rs` calls `check_bounds(0)` in six
places:

| Line | Where | What it guards |
|---|---|---|
| 4542 | `prepare_context` | a new model call |
| 5789 | `evaluate_model_output` | the calls the model asked for |
| 6026 | `record_turn`, only with session memory | closing a turn |
| 6090 | `decide_continuation` | proposing the result |
| 6754, 7026 | `apply_effect_outcome` | recording a result |

The first two start new work. The other four record or finish work that has
already happened.

**A refusal never clears by itself.** `settle_side_effects_inner` calls
`advance_loop` before `flush_session_memory`, and an error from `advance_loop`
ends the pass. So a record that is over the limit only because of session
entries it still owes never reaches the flush that would shrink it.

**A refused result is retried for ever.** `deliver_outcome`
(`dispatch.rs:6526`) treats four codes as converged, and this is not one.

**Measured sizes.** These come from throwaway tests on this commit.

- *The reserve has 263 bytes to spare.* Its fixture's working set grows the
  record by 89,718 bytes, and a full decision outbox adds 41,091. The fixture
  has no trace context. A plain `traceparent` takes the total to 131,339 bytes,
  over the reserve's 131,072.
- *One valid trace context can be very large.* Links and attributes are
  counted, and attribute values are cut at 1 KiB, but attribute keys and the
  total are not limited. Eight links at those limits serialize to 544,700
  bytes. Every effect copies the run's context.
- *Ordinary turns fit.* With UUID-length identifiers, a full eight-call turn at
  its argument and result limits adds 54,984 bytes, and eight gates add 16,520.
- *A ninth parked write can't be recorded.* With eight parked promotions, the
  ninth is accepted and its `Indeterminate` result is refused
  `effect-pending-overflow` on every try. `record_checkpoint`
  (`loop_runtime.rs:1604`) refuses by count.
- *Delegations keep their input for the run's life.* A model-written input is
  at most about 2 KiB, because tool arguments are
  (`AGENT_TOOL_ARGUMENTS_MAX_BYTES`). With 16 settled delegations, a goal
  evaluation needs the following against the 81,920 bytes of room:

| Delegation depth | Run input | Each input | Needs today | Needs with inputs dropped |
|---|---|---|---|---|
| 0 | 500 B | 1,000 B | 78,207 | 62,239 |
| 0 | 500 B | 1,800 B | 91,007, refused | 62,239 |
| 3 | 500 B | 1,000 B | 84,223, refused | 68,255 |
| 3 | 7,900 B | 1,800 B | 104,423, refused | 75,655 |
| 8 | 7,900 B | 1,800 B | 114,103, refused | 85,335, refused |

- *Some valid turns can't be closed.* This is not in the issue; the builder
  check found it. With session memory on, the turn's text is copied into an
  entry held to 8 KiB *serialized*, while the turn allows 4 KiB of raw text.
  Text of 4,096 quotes, or 4 KiB with 850 control characters in it, passes the
  turn's checks and then fails `memory-encoding-failed` on every try. Terminal
  colour codes are control characters.

**One correction to the issue.** It says an evaluation is refused "for the rest
of the run's life, live or ended". An ended run never accepts `EvaluateGoal`,
so for evaluations this concerns live runs only.

## Approaches

| | What it does | Trade-off |
|---|---|---|
| **A. Fail clearly** (picked) | Results are always recorded. A run that can't start new work fails with a code. | The record can pass 208 KiB by what it already owes. |
| B. Raise the limits | A larger reserve, and a wider proof. | Each thing the proof misses is still a stuck run. Every record may grow. |
| C. Refuse the calls back to the model | Too-large tool calls come back as failed tool results. | The model can't shrink the record, so it would spend its budget and then fail with a misleading reason. |

The owner picked A on 2026-12-19, with the per-item proposals below. C was
dropped before the question was put.

## The design

### 1. Results are always recorded (items 2, 3 and 5)

Remove the four checks that guard finished work: 6026, 6090, 6754 and 7026.

Each part those transitions add has its own limit, so the record stays finite.
What changes is that 208 KiB stops being the largest record. It becomes the
largest record from which a run starts new work.

This answers three items at once, because nothing they add can be refused for
size any more:

- escaped characters (item 2);
- checkpoints, grants and escalations of gated calls (item 3);
- a compensation on a parked write, and its own reconciliation (item 5).

### 2. A run that can't start new work fails (items 2, 3 and 5)

The checks at 4542 and 5789 stay, with three changes.

**When they apply.** Only to a step that commits an effect. The step at 5789
can commit none: every call was refused at a door, or the turn only awaits its
children. Such a step records answers for the model and starts nothing, so it
is never refused. The turn closes, which shrinks the record, and the next
model call is checked instead. Failing there would cancel a coordinator's live
children for nothing.

**What they measure.** The record *less* the decision events and the session
entries it still owes. Both leave by themselves once their store answers, so an
outage must not fail a run. `room_measure` already does this for decision
events; the session outbox needs the same treatment. `room_measure` itself, and
so #259's rule, does not change.

**What they do.** When the record is over the limit, the run ends instead of
returning an error:

- Nothing of the refused step is kept: no effect, no charge to the budget, no
  checkpoint, no delegation cell.
- The run winds down exactly as it does when an effect fails. It cancels what
  it never sent, closes the gates of those calls, waits for calls already out,
  and cancels its children.
- The terminal reason is the existing `EffectFailed`, with the code
  `run-state-too-large`. `effect_id` is the id of the first effect the step
  would have committed, and there always is one. `reason`, `attempts` and
  `max_attempts` are `None`.
- The failure is not repeatable (`clear_repeatable`), so a task with opt-in
  retries (#254) does not start another run. The run's earlier calls have
  already taken effect, and the same work tends to fill the same record.

Its task then ends as it does for any failed run, with
`cause: run-state-too-large`.

A model can ask for calls and propose its result in the same turn. Today the
calls run first and the proposal follows. If those calls don't fit, the run
fails: proposing without them would report a result whose work was never done.

A run that is stuck today recovers on its first pass under this build: its
waiting result is recorded, or it fails with the code.

### 3. One trace context is limited to 4 KiB (item 1)

`sanitize_agent_telemetry_context` (`observability.rs`) gains a limit on the
serialized context, 4,096 bytes, as a public constant.

- The run's own `traceparent` and `tracestate` are kept; they always fit.
- Links are taken from newest to oldest. A link that doesn't fit is skipped, so
  one oversized link can't push out the rest.
- The links kept stay in their original order.
- The function still never fails and never refuses a command.

Eight links as Rakka writes them serialize to 1,393 bytes, or 2,275 with a
100-byte `tracestate` each. With the longest `tracestate` (512 bytes) eight
links are 5,983 bytes, so the oldest ones are dropped.

The sanitizer is the one gate every durable context passes, so checkpoints,
effects, tasks and exchanges are covered by the same change. A context already
stored by an older build is not rewritten.

Acceptance does not change. A run's context is recorded after the size check
on purpose (`run.rs:3098`, issue #224), so that a trace never decides whether a
run is accepted. With the limit, what lands after the check is at most 4 KiB.

### 4. An unknown outcome always gets its checkpoint (item 4)

Opening a *reconciliation* checkpoint for a parked effect is never refused by
count. Each parked effect has at most one, and the room rule already limits how
many writes a run can hold.

Opening an approval or authorization gate keeps its limit of eight.
Reconciliation checkpoints don't use up that limit: only gates still waiting
for an answer count toward it.

### 5. Sent inputs leave the record (item 6)

When a turn is closed (`clear_turn`), every delegation cell and workflow cell
whose send effect is no longer on the record has its stored `input` replaced by
an inline `null`.

- Nothing in Rakka reads a cell's input after the send. The A2A send reads the
  effect's own copy, and so does a re-send after an unknown outcome, which is
  why the effect must be gone first.
- The goal view doesn't show it. The child task keeps the input it was given.
- Doing it in `clear_turn` also shrinks records that older builds wrote.
- A workflow cancel carries a copy of the cell's record, so after this change it
  carries a `null` input. It is identified by its other fields.
- Handoff cells are not touched.

As the table shows, this makes room for an evaluation in every measured case
except delegation depth 8 with an input near its limit, which stays about
3.4 KB short. That run still works and still ends normally; its memory writes
and evaluations are refused `run-state-no-room`. This is accepted.

### 6. A turn can always be closed (found by the builder check)

`record_session_turn` (`loop_runtime.rs:2402`) cuts the text it copies into
session memory so that the entry fits its 8 KiB, and marks an entry it cut with
a `text_truncated` field. `bounded_escaped` (`run.rs:2699`) already cuts a
string by its serialized size. Text that fits is stored exactly as today.

The issue doesn't list this. It belongs here because the cause is item 2's,
characters that grow when stored, and the result is the same: a run stuck for
good, in a step this design changes.

### 7. The reserve says what it proves (items 2 and 3)

The docs of both constants, and the proof tests, are rewritten to the real
claim:

- The reserve exists so an ordinary turn fits, not so that nothing can be
  refused.
- It covers a full turn at its argument and result limits, with ordinary
  (UUID-length) identifiers, a `traceparent`, eight gates, and a full decision
  outbox.
- It does not cover eight copies of a 4 KiB trace context on top of that.
- Beyond that, a run fails clearly rather than getting stuck.

The existing maximal-identifier test stays as a measurement, so growth in the
record is still noticed. Its doc comment stops claiming to be a superset of
everything reachable.

## Constraints

- **Records.** No new field, no new enum variant, no schema version change.
  Older builds in a mixed fleet must read everything this build writes. A
  `null` input is an ordinary inline value to them.
- **Older build, large record.** An older build that loads a record over
  208 KiB refuses its next size-checked step, as it does today. It recovers when
  this build picks the run up.
- **Codes.** `run-state-too-large` and `effect-pending-overflow` keep their
  spelling.
- **Secrets.** Nothing new is persisted.
- **Public repository.** No application, customer or personal names in code,
  tests, docs or commits.

## What must be proved by tests

Each test is written first, and each new guard is shown to fail when removed.

1. A result that takes the record over 208 KiB is recorded: a model turn, a tool
   result and an unknown outcome.
2. A run over the limit at `PreparingContext`, and one at
   `EvaluatingModelOutput`, ends `Failed` with `run-state-too-large`. Its task
   ends with that cause and starts no retry.
3. The same two with a call still out, and with a live child: the run waits and
   cancels as any failed run does.
4. A run over the limit only because of owed session entries, and one only
   because of owed decision events, carries on. With the store down and then
   back, it does not fail.
5. A run over the limit can still close its turn and propose its result. It can
   also take a turn whose calls were all refused at a door, and one that only
   awaits its children.
6. Nine parked writes: all nine outcomes are recorded and each can be answered.
   A ninth waiting gate is still refused.
7. A context over 4 KiB keeps its newest links that fit. One oversized link
   does not remove the others.
8. After the turn closes, a settled delegation and workflow cell hold no input.
   While the send effect is still held, they do, and a re-send delivers the
   original input.
9. A coordinator with 16 delegations of 1,800 bytes is granted a goal
   evaluation.
10. The reserve's stated claim, measured.
11. A turn over the limit that carries calls and a proposal fails and proposes
    nothing.
12. An assignment is accepted or refused the same way whatever trace context it
    carries.
13. Turns of all quotes and of 4 KiB with 850 control characters close with
    session memory on, and their entries are marked as cut. An ordinary turn's
    entry is unchanged.

## Documentation

- `docs/rakka-agents.md`, `docs/rakka-compatibility.md` and `CHANGELOG.md`.
- `docs/rakka-agent-memory-writes-upgrade.md`, where it describes the limits.
- The compatibility entry covers the new meaning of 208 KiB, the new failure,
  the 4 KiB trace limit, the `null` input a reader of a cell or of a workflow
  cancel now sees, and `text_truncated`.

## My calls

The owner did not decide these. They are the choices to check when reading.

1. Reusing `EffectFailed` rather than adding a terminal reason. A new variant
   could not be read by an older build. The cost is an `effect_id` that names an
   effect the record never held.
2. The failure is not retried automatically.
3. 4 KiB for one trace context, skipping links that don't fit.
4. The dropped input leaves nothing behind, not even a digest. A new field would
   break code that builds these records, and the child task has the input.
5. Accepting the remaining case in part 5 instead of having the interception
   door hold room back for an evaluation, which would let such runs delegate
   less.
6. A turn with both calls and a proposal fails when its calls don't fit, rather
   than proposing without them.
7. Adding part 6, which the issue doesn't list.

## Left to the builder

- How the failing transition is committed. One way: `advance_loop` sees
  `MaterializedStateTooLarge` from `advance_once`, whose transition was
  discarded, and commits a second one that fails the run.
- Names, module placement, and how the work is split into commits.
- Which existing tests assert the old refusals, and how they change.
- The largest record the new rule allows, measured and stated in the constant's
  docs.

## As built

The text above is the approved design. Four things in it changed when the
branch was built and measured. The code is right where it and this text
disagree.

- **Two figures.** An ordinary full turn (eight gated calls, UUID-length
  identifiers, a `traceparent`, a full decision outbox) measures 115,339 bytes
  of the reserve's 131,072. With a trace context at 4 KiB the same turn grows
  the record by 159,241 bytes, which the reserve does not cover; a test holds
  that. The largest run record the tests reach is 1,729,211 bytes. That is the
  run's materialized record. The operation window, the decision ledger and the
  exchange journal stored beside it have limits of their own and are not in
  that figure.
- **"The record stays finite" has one exception.** A compensation whose
  outcome is unknown can itself be compensated, about 9,500 bytes each time,
  and each one takes a person's decision.
- **Two parts have no limit of their own:** a workflow child's `result_ref`,
  which the host reports, and a person's identity strings. The tests count
  them at 2,048 bytes and 256.
- **An older build's limits are wider than the Constraints paragraph says.**
  An older build also refuses any new checkpoint once a run holds eight,
  whatever their kind or state (`record_checkpoint` on `main`). This build
  writes more than eight in ordinary use (nine parked writes, or eight gates
  plus one parked write), below 208 KiB. On an older replica such a run is
  refused an unknown outcome's checkpoint, a turn's gated calls and the gate a
  re-send opens, until a replica of this build picks it up. After a downgrade
  that never happens, so a record past 208 KiB or past eight checkpoints stays
  stuck. The compatibility doc and the CHANGELOG say so and tell an operator
  to upgrade every replica first and not to roll back while such runs exist.
- **The failure's effect id uses up its slot.** Otherwise the next call the
  run committed in the same turn took the same id, and a run with a live
  workflow named its own cancel.

Also: "only a step that starts new work" means the loop's next model call or
tool calls. A compensation, a workflow cancel and a re-send after "it never
ran" start calls without the size check. An escalation on a memory write's or
a goal evaluation's checkpoint is refused `run-state-no-room` on a full
record, so "a person's decision is recorded whatever the size" holds for gates,
compensations and unknown outcomes only.
