# A workflow's model cost is charged to the run that called it (issue #308)

Date: 2026-12-29. Owner: "go with A, record only". Branch `workflow-cost-308`
off main `9528b159`. No plan document, as with #296.

## The problem

A run's token and cost totals grow in one place, when a model turn is recorded
(`record_turn`). A workflow the run calls can make model calls too. The host
knows what they cost and has nowhere to say so, so a run capped at one dollar
can spend more through a workflow, and nothing the run reports shows it.

Studio's releases declare no workflow tools today, so no release reaches this
yet.

## Goals

- The host can send a workflow's model usage with its outcome.
- The usage counts against the calling run's token and cost limits, and reaches
  the task's ledger with the run's settlement.
- It is charged once, however often the outcome is sent.

**Not goals:** stopping a workflow part-way when the run's limit is reached,
refusing to start one, and adding up the usage. The host counts the workflow and
everything it ran in turn. One expensive workflow can still take a run past its
limit, as one model turn can.

## Approaches

The one open question was a usage that arrives after the run has ended. A run
can end with a workflow still working: its result is accepted without waiting,
or it ends out of budget once the workflow's cancel is answered. It has then
reported its spend to its task, which takes one report for each run.

- **A. Record it and charge nothing (the owner's pick).** The usage is on the
  workflow's record, marked as not charged. The task's total misses it.
- **B. Send it on to the task.** The totals stay complete, which matters most to
  a continuous goal. It needs a new exchange, and a change to the task's record
  that an older build cannot read.
- **C. Hold the run's end until its workflows report.** Nothing is missed, but
  finished work waits on workflows nobody needs. An accepted result leaves its
  children working on purpose (issue #337).

## The design

**The command.** `AgentRunEntityCommand::RecordWorkflowResult` gains
`usage: Option<AgentModelUsage>`, set with `with_usage`. It is left out of the
encoding when unset, so a command without one keeps its bytes.

**The record.** `AgentWorkflowChildResult` gains `usage`, what the command
carried, and `usage_charged`, whether the run was charged for it. Both are left
out when unset. The goal view already shows this record.

**The charge.** The transition that records the outcome charges the usage with
`AgentRunBudget::record_usage`, as a model turn's is: tokens and cost, never a
model call. Whether the run has ended is read before the transition settles where
it stands, so a run that this outcome ends is charged, and reports the usage with
the rest of its spend.

- **Any outcome charges:** completed, failed or cancelled. The provider billed
  it either way.
- **A run that is winding down is charged.** It has not reported its spend.
- **An ended run is not.** The usage is recorded with `usage_charged` false.
- **A refused report charges and records nothing.** A workflow can run although
  its start settled failed, its reply lost on every attempt. The run already
  refuses a report under that call (`workflow-result-not-owned`), and that stays.
- **Past the limit,** the next model call is refused, as after a costly turn: the
  run asks its task for more, and ends `budget-exhausted` if there is none.

**Once only.** The first recorded outcome charges. A re-send is answered from the
operation log, or finds the outcome recorded, and charges nothing. That holds for
a re-send that carries a usage when the first carried none.

**Records and the roll.** No version stamp. The charge goes into totals every
build reads and keeps. An older build that rewrites the run's record drops the two
new fields and keeps the charge. An older build that takes the command records the
outcome and ignores the usage, and no re-send can then charge it. So a host sends a
usage only once every replica runs this build.

**No metric.** The host's own model calls already count their tokens, and cost is
never a metric label or value.

## My calls

- `usage_charged` is a field of its own. The time of the record against the run's
  end does not settle it: the two can fall in the same millisecond, or be read from
  two pods' clocks.
- The usage is not in the fan-in table the model reads.

## Proofs

1. An awaited workflow's usage is in the run's totals and in the task's ledger.
2. A usage past the run's cost limit refuses the next model call, and the run ends
   `budget-exhausted` on cost.
3. A replayed outcome charges nothing, from the operation log and past it, and a
   re-send with a usage after a first without one charges nothing.
4. An outcome after the run ended is recorded, marked not charged, and changes
   neither the run's totals nor the task's ledger.
5. A run that is winding down is charged, and its settlement carries it.
6. A command and a record from an earlier build decode, and one with no usage
   keeps its bytes.
7. A usage past the limit is granted for when the task has more to give.
8. A report after a failed start is refused and charges nothing. One that came
   before it keeps its charge.
