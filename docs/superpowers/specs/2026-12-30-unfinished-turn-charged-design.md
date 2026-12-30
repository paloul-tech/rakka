# A run that ends in the middle of a turn is charged for it (issue #357)

Date: 2026-12-30. Owner: yes to charging at the run's end, and to filing the
refused-answer gap (#358). Branch `turn-usage-357` off main `45223e4e`. No plan
document, as with #308.

## The problem

A model turn's tokens and cost are charged in one place, `record_turn`. A run
that ends before its turn is recorded is never charged for it, and its
settlement tells its task nothing. Measured on main:

- Cancelled, a failed tool call, out of tool calls, out of time: 1 model call
  counted, 0 tokens, cost 0.
- A handoff the target accepted: the same, though nothing went wrong.
- A task limited to a cost of 5, with retries: four runs spent 12, and the
  ledger held 0.

## Goals

- A turn is charged once, to the run and to its task's ledger, whether it is
  recorded or the run ends in it.
- No change to stored records, and no order for an upgrade.

**Not goals:** showing a turn's spend while the run is still on it, correcting
runs that have already ended, and charging for an answer Rakka refused (#358).

## Approaches

- **Charge at the run's end (the owner's pick).** Every end goes through
  `terminate`, and the settlement is built from the record that write leaves.
  Only the run's own end learns something new.
- **Charge when the model's answer lands**, as the issue suggested. A run in
  progress would show its spend at once. The record would need a mark for a
  charged turn, which an older replica would ignore and drop, and it would
  charge the turn again. Preventing that takes a new record version and a
  two-step rollout.

## The design

`AgentLoopState::uncharged_turn_usage` answers what the held turn billed while
it has not been charged, and `charge_held_turn` charges it. `record_turn` and
`terminate` both call it.

The phase tells a charged turn from an uncharged one. `record_turn` charges and
moves the run to `DecidingContinuation` in one write, and the turn is cleared
before the run leaves that phase. A run cancelled in between holds a charged
turn at `DecidingContinuation`, so it is not charged again. `terminate` charges
before it moves the phase to `Complete`.

A record from before issue #189 can break that rule, with a call of an earlier
turn still out. Its result can land at `DecidingContinuation`, rest the turn
again and have it charged twice. That is older than this change and stays.

The charge comes at the end of the run and not when the end is decided, because
a run cancelled with its model call out still takes that answer, unless the
worker making the call is lost.

## Proofs

1. Each end above charges the turn once, to the run and its task's ledger.
2. The owner is lost at every write of a two-turn run, on both sides of the
   write, and the run is cancelled there. It is charged for each answer it took,
   once. The sweep includes a cancel between a turn's charge and its clearing.
3. The owner is lost at every write of a run whose tool call fails. The turn is
   charged once.
4. A run whose record is too full for its turn's calls is charged for the turn.
5. A task limited to a cost of 5 gives its second run 2, and starts no third.
