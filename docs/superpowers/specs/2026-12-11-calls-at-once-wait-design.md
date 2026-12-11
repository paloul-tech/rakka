# A turn over the limit on calls at once waits (issue #257, part 1)

Issue #257 asks five things. The owner approved doing them as four pull
requests, in this order (2026-12-11): calls at once (asks 1 and 2, this
document), attempts (ask 4), time (ask 3), and the agent's budgets bound to
its tasks (ask 5).

## 1. Why

An agent's envelope must state a limit on calls at once before the agent may
work unattended, and the host now holds every run to it. Two things then end a
run that did nothing wrong:
- **A memory write that is still out.** A run limited to one call at once
  ended `BudgetExhausted { ConcurrentEffects, limit: 1, consumed: 3 }`. The
  three were one memory promotion and two claim appends, which the host
  commanded and the run never waits for.
- **A turn that asks for one call too many.** Three calls under a limit of two
  end the run with none of them sent. The limit is a level, and it would have
  fallen as soon as a call came back.

Since #254 the task ends with its run, so the work is lost.

Success: no run with a limit of one or more ends because of this limit, and no
turn's call is sent past it.

## 2. What exists (main `7fedfc11`)

References are to `crates/rakka-agent/src/` and may shift by a few lines.

- **The check.** `prepare_context` (`run.rs:3491`) and `evaluate_model_output`
  (`run.rs:4586`) pass `outstanding_effects().count()` to
  `AgentRunBudget::reserve_model_turn` and `reserve_tool_turn`
  (`budget.rs:1300`, `:1334`). The count takes in every kind, and every effect
  that is `Pending` or `Ready`.
- **The end.** Calls at once is not a conserved dimension, so
  `park_or_terminate` (`run.rs:1963`) ends the run through `end_when_settled`.
- **The send.** `dispatch_effects` (`run.rs:10675`) marks every dispatchable
  `Pending` effect `Ready` in one transition, then hands every `Ready` one to
  the sink. It runs in every settle pass and after every accepted exchange, so
  each transition that can bring a call back is followed by a send step.
- **`Pending` means never sent.** An end or a cancel fences a `Pending` effect
  in place, settles the delegation or workflow cell it belongs to, and releases
  its attempts (`fence_unsent_effects`, `loop_runtime.rs:1191`).
- **The turn waits for `Pending` calls already.** `turn_rest` and
  `has_unsettled_turn_effect` count them, because a call behind a gate is one.
- **Which kinds a turn commits:** model call, tool call, A2A send (a
  delegation or a handoff) and workflow start
  (`AgentRunEffectKind::committed_by_a_turn`). The other five are committed by
  a command, a wind-down or the settle pass.

## 3. Goals

1. A memory promotion and a claim append never count as calls at once.
2. A turn over the limit commits all its calls, sends as many as fit, and
   sends the rest in order as slots free up. A model call waits the same way.
3. A call that had to wait is not sent past the run's deadline.
4. A run with no limit on calls at once behaves exactly as it does today.

**Not goals:** firing a deadline on a run that is only waiting, or stopping the
clock while a person decides (part 3); the limit on attempts (part 2); binding
an agent's budgets to its tasks (part 4); telling the model about the limit;
the cap of eight unsettled effects a run may hold.

**Must not happen:** a call sent twice; a call sent past the limit because two
places count differently; a run that holds a waiting call which nothing will
ever send.

## 4. Approaches

**A. Waiting calls stay `Pending` in the run, and the send step fills free
slots (picked).** `Pending` already means "committed, never sent", and cancels,
ends, gates and recovery already handle it. Nothing new is stored.

**B. Refuse the calls over the limit as failed tool results.** Smaller, and the
model sees why. It costs a model call each time, and a model call that meets a
full level has nothing to refuse.

**C. Send them all and let the dispatcher hold them.** It would mark calls
`Ready` that have not been sent, so a cancel could no longer fence them in the
run, and it needs a per-run count across the fleet.

The issue prefers A over B, and the owner was shown A with that comparison.

## 5. The design

### 5.1 What holds a slot

A call holds a slot from the moment it is made `Ready` until its outcome is
known. Every kind holds one except the two kinds outside the turn
(`outside_the_turn`: memory promotion and claim append).

| Effect | Holds a slot |
|---|---|
| `Pending`: behind its gate, or waiting for a slot | No |
| `Ready` | Yes |
| `Indeterminate`: its outcome is unknown | Yes, until it is answered |
| Settled any other way | No |
| A memory promotion or a claim append, in any status | No |

- **An unknown call keeps its slot.** This is my call: the issue says "counted
  over `Ready` alone". An unknown call may still be running, so sending another
  in its place could exceed the limit. It can't strand the run, because the run
  is already parked until somebody answers.
- **A delegation or a workflow start holds its slot only while it is being
  handed over,** not while the child works. Limits on children are separate.

### 5.2 What waits

Only the four kinds a turn commits wait for a slot. That includes one sent
again after "never executed", which takes its old place in the order.

A compensation, a workflow cancel and a goal evaluation go out at once, as
today, and hold a slot while they are out. So the number out can exceed the
limit by these, and the turn's calls then wait until it is below the limit
again. A workflow cancel that waited behind the work it is meant to stop would
be worse.

### 5.3 The send step

The transition in `dispatch_effects` decides from the state it commits:
1. Every dispatchable `Pending` effect that doesn't wait (5.2) is made
   `Ready`, as today. On a run that is winding down or has ended, only the
   kinds exempt from the fence are, also as today, and the step stops here.
2. The free slots are the limit less the effects that hold one, counting those
   step 1 just sent. With no limit, every slot is free.
3. The dispatchable `Pending` effects that wait are taken in the order the run
   recorded them, up to the free slots, and made `Ready`.

A call still behind its gate is skipped, so it holds nobody up. Once approved,
it takes its place in that order. Nothing is written when nothing can be sent.

The second half of the step is unchanged: it hands every `Ready` effect to the
sink again, which deduplicates. So a crash between the two halves sends nothing
twice and frees no slot.

### 5.4 The reservation

- `reserve_model_turn` and `reserve_tool_turn` no longer compare a level. Each
  still checks the deadline and then reserves the conserved dimensions for the
  whole turn, all or nothing. A turn that can't afford them parks and sends
  nothing, as today.
- **A limit of zero still ends the run,** at its first model call, as
  `BudgetExhausted { ConcurrentEffects, limit: 0, consumed: 0 }`. A slot would
  never free up. The check keeps its place in the order, after the deadline.
- Both methods are public and lose their `outstanding` parameter, which would
  otherwise be ignored. That is source-breaking. The host calls neither.

### 5.5 The deadline

A turn checks the deadline when it commits its calls, and today they are sent
at once. A call that waits could go out long after, against the rule #253 set.

So, in a run with a limit on calls at once, the send step checks the deadline
before step 3 makes a call `Ready`. If the deadline has passed, the step sends
none of the calls it took. The run ends `BudgetExhausted { WallClock }` through
`end_when_settled`, in that same transition, with the exchanges that end owes:
- the unsent calls are cancelled in place, and any gate of theirs closes;
- calls already out are waited for, then the run ends;
- its children are treated as at any other budget end.

**A call that has a gate is not checked.** Approved after the deadline, it is
sent today, and that stays until part 3 decides how a person's time counts. If
a gated and an ungated call are taken in the same step and the deadline has
passed, the ungated one ends the run and neither is sent.

**One effect on runs that never wait.** A run with a limit that commits a call,
crashes before sending it, and recovers after its deadline now ends instead of
sending the call. A run without a limit still sends it.

### 5.6 What a reader sees

- **Status.** The run rests as it does for any call: `WaitingForEffect`, or the
  approval wait if a gate is open.
- **The call.** `AgentPendingEffectView` already says enough. On a live run, a
  `pending` effect that needs no grant, or holds one, is waiting for a slot.
  `dispatched_at` is set when it goes out.
- **No new** durable field, status, error code, decision kind or metric.

## 6. Cases to hold to

- **A call fails and that ends the run:** the calls still waiting are never
  sent. Today they would already be out.
- **The run is cancelled:** the same, and their attempts are released.
- **A waiting delegation or workflow start is cancelled:** its cell settles
  failed, as for any unsent one.
- **A group resolves, or its wait times out, while a member still waits for a
  slot:** the member is sent in its turn and then chased as a straggler, as a
  slow one is today. Left as it is.
- **Retries (#254):** committing a call that isn't safe to repeat still marks
  the run so, even if the call is never sent. That errs on the safe side. Left
  as it is.

## 7. Upgrade, mixed builds and rollback

- **Upgrade.** Nothing to migrate. A run that ended on this limit stays ended.
  A live run that already has more calls out than its limit sends no more until
  it is below it.
- **Mixed builds.** The stored shape is the same. An older replica that settles
  a run sends all its waiting calls at once, and ends a run whose next turn is
  over the limit, as it does today. No call is lost or sent twice.
- **Rollback.** The same: the older build sends what was waiting.

## 8. Tests

Each is seen to fail first, or is checked by breaking the rule it holds. Where
a limit is the point, the test counts the calls out at every step, not only at
the end.

1. The host's case: a promotion and two claim appends out, a limit of one, and
   the run takes its next turn and completes.
2. Three tool calls under a limit of one, and under a limit of two: sent in
   order, never more out than the limit, every result in the turn, and the run
   completes.
3. A turn that can't afford its tool calls parks with nothing sent.
4. A model call waits while a goal evaluation is out, then goes.
5. A goal evaluation and a workflow cancel go out with the level full, and a
   turn's call waits for them.
6. A call behind a gate neither holds a slot nor holds others up. Approved, it
   takes its place in the order, and waits if the level is full.
7. A call with an unknown outcome keeps its slot. Answered "executed", the next
   call goes. Answered "never executed", that call goes again first.
8. A cancel, and a failed call, each with calls waiting: none reaches the sink,
   and nothing stays reserved. Once with a delegation waiting.
9. The deadline passes while a call waits: nothing more is sent, and the run
   ends on time, at once or after a call still out. A gated call approved late
   is still sent. A run without a limit still sends after a late recovery.
10. A limit of zero ends the run as today.
11. A crash after a result is stored but before the next call is made `Ready`,
    and one between `Ready` and the sink: recovery sends each call once and
    stays within the limit.

`a_run_out_of_budget_waits_for_the_evaluation_it_sent`
(`tests/run_end_waits.rs:1041`) uses this limit to end a run. It moves to the
deadline, so it still proves that a budget's end waits. The unit test of the
level in `budget.rs` is replaced.

`scripts/validate.sh` passes before the work is called done.

## 9. Documents

- `docs/rakka-agents.md`: what counts as a call at once, what waits, and a
  limit of zero, under Budgets. Its line on top-ups says a run over this limit
  "ends its root"; that is now true only of a limit of zero.
- `docs/rakka-compatibility.md`: an entry for this change, with section 7 and
  the two method signatures.
- `docs/plans/rakka-agent/spec.md` 9.7: a limit on a level makes the call wait,
  not the run end. `implementation-plan.md:785` says such a run ends.
- `CHANGELOG.md`, and the doc comments that describe the old rule, among them
  `max_concurrent_effects`, `park_or_terminate`, the two reservations,
  `dispatch_effects` and `AgentRunEffectStatus::Pending`.

## 10. Left to the builder

Names, where the slot count lives, and how the tests are split. One rule: the
slot count is written once, and the send step and the tests' checks of it read
that one place.
