# Upgrading applications: memory writes need room in a run's record

Issue #259 changed how a run records memory promotions, claim appends and goal
evaluations. This note is for applications that send those commands, or that
read a run's finished write records. The full rules are in the
[agents guide](rakka-agents.md#memory), and the compatibility entry for issue
#259 is in [Compatibility and version skew](rakka-compatibility.md).

## What changed

A run's record has a limit. Memory promotions, claim appends and goal
evaluations used to be recorded without a check of it, and finished writes and
promotion receipts stayed in the record. A live run could fill up until its
next tool result was refused `run-state-too-large`, and from then on it could
record nothing. That is no longer how a full record ends (see the last
section).

Now:

- each of the three commands is checked for room before it is recorded;
- finished writes leave a live run's record when it records a turn;
- the bounds that make a write's growth finite are enforced where a request
  arrives or a result is built.

No durable field, schema version or record shape is added, and records written
before the change decode unchanged.

## If you re-send memory writes by reading a run's records

- **On a live run, a finished write leaves the record at the next recorded
  turn.** A finished promotion or claim append leaves when the run records its
  next turn, whatever turn it was sent in, and the snapshot's `claim_appends`
  stops listing it then. Two things are no longer safe on a live run:
  - counting a window's `Exhausted` records;
  - taking a `Succeeded` record as proof that a re-send landed.

  Keep your own account of what you sent and what came back. Since issue #294
  the snapshot's `failed_promotion` still shows the last promotion to fail, and
  `failed_evaluation` the last evaluation to, until the run commits the next of
  that kind. A failed claim append still leaves with its record.
- **An ended run keeps its records.** Nothing changes there.
- **A write still owed anything stays** until it is answered: one that is
  outstanding, `Indeterminate`, or gated behind an open checkpoint.
- **Fewer old receipts are kept.** The promotion receipt list is also held to
  `AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES` (16 KiB), oldest dropped first. A
  receipt is provenance only; the private store is the source of truth.

## The new code to classify: `run-state-no-room`

The command was not recorded, because the run has no room for it.

**For `PromoteMemory`, `AppendClaim` and `EvaluateGoal`:**
- The command can be sent again under the same operation id, but room may
  never return.
- Room comes back in two ways:
  - a live run regains it as its finished writes leave at its recorded turns;
  - any run regains it as its unfinished writes finish.
- **What never leaves:** delegation and workflow-tool cells (their stored
  input does leave, once it was sent and its turn closed), the run's
  definition and input, and finished effects of other kinds from earlier
  turns. The last failed evaluation and the last failed promotion (issue #294)
  stay until the next of their kind is recorded.
- A run whose record rests above the room refuses these commands for the rest
  of its life, live or ended.
- A goal evaluation counts about 21.8 KB at ordinary identifiers, so on a
  heavy run it is refused well before the record reaches the room.
- Bound your retries, and treat a lasting refusal as final.
- A run whose record is too full for its next call now fails with
  `run-state-too-large` instead of being stuck. See the last section.

**For an escalation on a parked write's checkpoint:**
- The checkpoint stays open.
- The operator confirms or abandons the write, or, on a live run, compensates
  it.

**Keep principals within 256 bytes.** Principal strings have no length bound,
and each kind is counted differently:
- `requested_by` is counted exactly as sent. An over-long one is inside the
  check, so it may be refused `run-state-no-room` for good.
- A grant's resolver, not known yet when the write is accepted, is counted at
  256 characters. A longer one falls outside what the check guarantees.
- `evaluated_by` is inside the evaluation's record. A longer one makes the
  record fail to build, with `evaluation-record-invalid`.

## Other new refusals

| What | Bound | How it is refused |
|---|---|---|
| A claim's evidence reference | `AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES` (2,048 bytes) of its JSON | `run-claim-append-invalid` |
| A goal evaluation's evidence artifact reference | `AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES` (2,048 bytes) | at the request, `run-goal-evaluation-invalid` (cause `evaluation-evidence-artifact-too-large`); at the built result, `evaluation-record-invalid` |
| A goal evaluation's result | `AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` (16 KiB) | cause `evaluation-record-too-large`, seen as `run-goal-evaluation-invalid` or `evaluation-record-invalid`; an operator's confirmation carrying one is refused |
| A checkpoint decision's operation id | `AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES` (1,024 bytes) | `run-checkpoint-operation-id-too-long`, on every checkpoint |

- **Claim evidence references:** before the change, a claim with a longer
  reference was stored, and then never returned by any read.
- **Over-budget evaluation results:** the final status depends on where the
  result arrives, so classify on the code, not the status.

## Sizes, for planning

The room is 80 KiB (`AGENT_RUN_MATERIALIZED_MAX_BYTES` less
`AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`). It holds the whole record together
with what every unfinished write and evaluation can still add.

**At ordinary identifiers:**
- a default claim append counts about 4.8 KB of future growth;
- a default goal evaluation counts about 21.8 KB;
- while any write is unfinished, a run-level term of about 3.5 KB is counted
  once;
- while any promotion is unfinished, so is the receipt list's free room, up
  to 16 KiB.

**A large claim:** a claim carrying sixteen 2,048-byte evidence references
takes about one turn's room. Measured in a single turn, one such claim (about
37 KiB) was accepted, and the second was refused `run-state-no-room`.

## Mixed builds

An older build accepts commands this one refuses, and keeps the finished writes
and receipts this one drops. The record's shape is the same on both.

## A full record no longer refuses results (issue #266)

A run's record can pass `AGENT_RUN_MATERIALIZED_MAX_BYTES` (208 KiB). The
result of a call, an unknown outcome, a turn's record and a proposal are
recorded whatever the size. Only the loop's next model call, or the tool calls
the model asked for, are held to the bound. A run that is over it when it
reaches one ends `Failed` with `run-state-too-large`, and its task ends with
that cause. It is not retried. A session store or a decision sink being down
never fails a run.

`run-state-no-room` is unchanged: it is still how a memory write or a goal
evaluation is refused when the room is gone. The compatibility entry for issue
#266 in [Compatibility and version skew](rakka-compatibility.md) has the
figures and the mixed-build rules.
