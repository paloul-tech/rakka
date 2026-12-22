# A handoff on a decided goal is refused, and a stranded one is released (issue #274)

Status: approved by the owner on 2026-12-22, who picked approach C. Revised the
same day after the plan's review: a third way into the state, the order of the
refusal, and what an upgrade does. The approach is unchanged.

## Why

A goal can be decided on its criteria while its root task's run is still at work.
What the task then comes to depends on what that run does next:

- it proposes its result: the task ends `Completed` and the result is kept;
- it hands the task off: a one-off task ends `Cancelled` and its result is lost.
  A continuous task stays open for good, with its budget held and its run
  waiting for an answer that cannot come.

A decided goal permits no assignment, so the handoff's target can never be given
the task. Recording the handoff takes the task away from the one agent that could
still finish it.

There is a second way into the same state, which the issue does not name. A
handoff that is recorded before the decision can wait for its target to be
offered the task: while a continuous goal is suspended, while a goal is parked for
budget, or behind a dependency declared after the run began. If the goal is
decided during that wait, the handoff is stranded too, and refusing new handoffs
would not help it.

These were measured on 2026-12-22 on `main` (abcfdfe3) with throwaway probes, and
so was the approach picked here. The wait on a goal parked for budget was only
read.

## Goals

1. A task whose goal is decided refuses a handoff, and its run carries on.
2. A handoff that a later decision strands is released: it resolves refused, and
   the task goes back to the agent that handed it off.
3. A task an earlier build left in that state is repaired the next time the task
   is processed.

## Non-goals

- What a handoff waits for while its goal is undecided. It still goes ahead when
  the goal resumes or the dependency is met.
- A decision that ends the task itself: a goal cancelled, retired or expired. It
  still cancels the task, and the cancellation resolves the handoff as today.
- A handoff whose target was already offered the task. The target's own answer
  settles it.
- A claim from a team board. It cannot be stranded this way: no earlier run holds
  the task's budget, so the rules of issues #254 (one-off) and #273 (continuous)
  end the task and free the claim.

## Anti-goals

- No stored field, enum variant or schema version changes.
- The agent that carries on gets no budget it did not have.

## Approaches

- **A. Keep today's behaviour.** Continuous tasks can still get stuck.
- **B. Refuse the handoff.** What the issue proposes. It fixes the first way in
  and not the second.
- **C. Refuse the handoff, and release a stranded one (picked).** One rule covers
  both ways in and repairs what is stored. It adds one small settle step to B.
- **D. End the task in every case.** Nothing gets stuck, but the result of a run
  that could have finished is always lost.

## Design

**The refusal.** `record_handoff` refuses with `handoff-goal-decided` when the
task has a goal contract and the goal is terminal. It comes after the echo that
answers a repeat of a handoff already on record, and after the checks that the
task is agent-owned and that the source still holds it, so a stale source is told
that instead. Like every refusal there, it writes nothing. It does not use up
one of the task's handoffs. The source run gets it as the handoff call's error,
and its model carries on.

**The release.** A handoff is stranded when it is unresolved, its target was never
offered the task, and the goal is decided for a reason that does not end the task
itself. The settle step that already acts on a decided goal
(`settle_requested_cancellation`) resolves it through `resolve_handoff_refusal`,
under the same code. That puts the source's assignment back and owes the source
run its answer in the same write. The step runs on every settle pass and on every
delivery, so any way of deciding the goal reaches it.

**Order.** The release comes before `goal_decision_ending_root` in that step.
Otherwise the ending rule would still cancel a one-off task whose handoff is
stranded, because the task holds no assignment until the release restores it. The
part of that rule's comment that describes a run handing its task off goes.

## What a deployment sees

| Story | Before | After |
|---|---|---|
| One-off goal decided, then a handoff | `Cancelled`, `goal-<code>` | the run carries on, and the task ends with it |
| Continuous goal decided, then a handoff | open for good, budget held | the run carries on, and the task ends with it |
| Handoff waiting on a suspended goal, then decided | open for good, budget held | the handoff is refused, and the run carries on |
| Handoff waiting behind a dependency, one-off goal, then decided | `Cancelled`, `goal-<code>` | the handoff is refused, and the run carries on |
| The run cannot finish without the handoff | one-off: `Cancelled`; continuous: open for good | one-off: `Failed`, `run-failed`; continuous: `Cancelled`, `goal-<code>` |

- **The agent keeps spending** until it finishes or its budget runs out. A decided
  goal already allows that to a run that never hands off.
- **A new code**, `handoff-goal-decided`, in the `handoff-*` family.
- **Mixed builds.** A replica of an earlier build still records such a handoff and
  still cancels a one-off task for it. No rollout order is needed.
- **An upgrade wakes stuck tasks up.** What an earlier build leaves stuck is a
  continuous root. Nothing prompts its next pass: a host's settle or a command
  does. That pass releases the handoff, and an agent that may have been idle for
  weeks starts spending again. If its run is past a time limit, it ends at its next
  turn, the task ends by the last row above, and dependents under the default
  policy are cancelled with it. To avoid all of that, cancel the task before
  upgrading.

## Tests

Each fails without its part of the change.

1. One-off and continuous: the goal is decided, the run hands off, then proposes.
   The handoff is refused with the code, nothing is recorded, and the task ends
   `Completed` with its budget returned. These replace the two tests that record
   today's behaviour in `handoff_cancellation.rs`.
2. A continuous task suspended, and a one-off task blocked by a late dependency:
   handed off, then decided. The handoff resolves refused with the code, the source
   is told, and the task ends `Completed`.
3. The run has no result to give after the refusal: a one-off task ends `Failed`,
   a continuous one `Cancelled` for its goal.
4. Guards: a suspended goal that resumes still hands off. A goal cancelled or
   retired while a handoff waits still cancels the task. A repeat of a recorded
   handoff is still answered as recorded after the goal is decided. A target
   already offered the task is left alone.
5. The record an earlier build leaves, a decided continuous root with its handoff
   waiting, is released by one settle pass.
6. A crash between the release and the source's answer still delivers the answer.
7. While the handoff waits, the source's agent is terminated, or its run is
   cancelled: the released task still ends.

## Docs

- `docs/rakka-agents.md`: the two passages that say what happens to a task handed
  off after its goal was decided.
- `docs/rakka-compatibility.md`: a #274 entry, the new code in the list of
  `handoff-*` codes, and the two earlier entries (#254, #273) that describe
  today's behaviour.
- `CHANGELOG.md`: a behaviour-change line.
