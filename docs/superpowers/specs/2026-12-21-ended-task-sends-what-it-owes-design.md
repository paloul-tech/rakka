# The pass that ends a task sends what the end owes (issue #281)

A short design: a small change. Scope picked by the owner on 2026-12-21.

## Why

A task's settle pass (`AgentTaskEntityStore::settle_side_effects`,
`crates/rakka-agent/src/task.rs`) sends the exchanges the task owes once, in its
reply drive. Three later points can still end the task: a reply the drive
settles, `settle_owed_epoch_ends`, and `act_on_ended_run`. What that end owes
is then not sent: its dependents' outcomes, a delegating run's or an epoch's
result, a team's board notice, a handoff's or a claim's result. The next pass
would send it, but the documented host loop stops settling a task once it has
ended, and nothing else sends for it.

Measured on `main` at `89f7b1bf`, with a dependent registered on the task:

| | What ended the task | After that pass or delivery | After one more pass |
|---|---|---|---|
| A | A pass: its run had failed (`act_on_ended_run`) | dependent `Blocked`, `outstanding: 1` | `Cancelled` |
| B | A pass: a reply in its own drive | dependent `Blocked`, one owed | `Cancelled` |
| D | A pass: a goal's exhaustion policy, in `settle_owed_epoch_ends` | dependent `Blocked`, **`outstanding: 0`** | `Cancelled` |
| C | A delivery: its run's accepted result (the ordinary success) | dependent `Blocked`, one owed | `WaitingForInput` |
| E | A delivery: an epoch's result, under the same policy | dependent `Blocked`, one owed | `Cancelled` |

D matters for the design. That end does not record the dependents' outcomes as
owed; the pass's own earlier steps work them out from the record. So sending
the outbox again is not enough, and a host that watches `outstanding` sees
nothing left to do.

## Goals

- The pass that ends a task sends what the end owes, once, before it returns.
- The host guidance is true for ends that arrive in a delivery (C and E).
- A pass whose later steps commit nothing drives nothing extra and writes
  nothing.

## Non-goals

- **Open tasks.** What a later step comes to owe while the task stays open
  goes out on its next pass, as today. The guidance already has hosts settle
  an open task again.
- **Deliveries.** A delivery still makes local progress only and sends nothing.
  That is what keeps two entities from waiting on each other.
- **A lost delivery** is not retried in the same pass.
- `rakka.host` is not changed here.

## Anti-goals

- No durable change: no new field, enum variant, reply shape, error code or
  schema version. `AgentTaskProgress` keeps its fields.
- No exchange is sent twice in one pass.

## Approaches

1. **When the task has ended, owe and send once more (picked).** Small, and it
   touches ended tasks only. An ended task cannot end again, so one more round
   is enough.
2. **Send anything newly owed, on open tasks too.** Handoff results, claim
   results and the next epoch's creation would go out one pass sooner. But each
   reply can owe more, so it needs a bounded loop, and it changes the timing of
   every open task. Hosts already settle open tasks again, so little is gained.
3. **Docs only.** Tell hosts to settle until nothing is owed. Every host has to
   implement it, and D reports nothing owed.

For ends that arrive in a delivery, the owner picked correcting the guidance
over having the task actor run a pass after it answers. `rakka.host` already
settles the tasks of runs that ended recently, which covers C.

## The design

At the end of the pass, after its last `flush_history`, if the task has ended:

1. **Owe.** Run again the four steps the pass runs before its drive that work
   out what an ended task owes: the handoff's result, the claim's result, the
   team's notice and the dependents' outcomes. Each reads the record and
   commits only if something is missing.
2. **Send.** Drive the owed exchanges this pass has not tried yet: what the
   journal holds, less the operation ids the first drive was given. If there
   are none, the pass is done.
3. **Publish** whatever rows those settlements recorded.

- The existing publish stays where it is, so the end's history is published
  even if the extra send fails (issue #272).
- The report counts both drives. `outstanding` is read last, so it is zero once
  everything was delivered.
- `drive_pending_exchanges` keeps its signature and behaviour. Its loop moves
  into a crate-private function that takes the exchanges to send.
- The extra send counts its metrics as the first one does.

**The host rule becomes:** settle a task until a pass returns with the task
ended and `outstanding: 0`. The pass that ends the task counts. A task that a
delivery ended needs one pass after it. A lost delivery keeps `outstanding`
above zero, and so does an exchange no retry can settle, which `unsettleable`
counts, so the loop needs a bound or a slow schedule.

## Tests

Each of the first three fails before the change.

- **A**: a dependent reads `Cancelled` after the pass that ends its upstream
  for its failed run, and that pass reports `outstanding: 0`.
- **B**: the same when a reply in the pass's own drive ends the task.
- **D**: the same when `settle_owed_epoch_ends` ends it.
- **The documented loop**: C and E, driven by the host rule above, move the
  dependent.
- **A lost first send is not repeated**: an exchange the first drive failed to
  deliver is tried once in that pass, and stays owed.
- **A lost extra send**: the pass succeeds, reports the failure and one
  outstanding, has published the end's rows, and the next pass delivers it.
- **Nothing extra**: a pass over a settled ended task, and one over an open
  task whose later steps commit nothing, send nothing more and leave the
  stored revision unchanged.
- **An open task's newly owed exchange waits for the next pass**: pins the
  scope the owner picked.

## Docs

- `docs/rakka-agents.md`: the "hears on the pass after that" line, "Keep
  settling a task until it has ended", and the #273 paragraph on ends in a
  delivery.
- `docs/rakka-compatibility.md`: a #281 entry (before, now, the host rule,
  mixed builds, upgrading), and the lines it makes false in the #254, #273 and
  #277 entries.
- `CHANGELOG.md`: an entry under `rakka-agent`.
- The doc comments on `settle_side_effects`, `AgentTaskProgress` and `Settle`,
  and the two comments in `failed_run_waiters.rs`.

**Mixed builds.** A replica of an earlier build still leaves the end's
exchanges for another pass, and in D reports `outstanding: 0` while it does. So
during a rollout a host settles an ended task once more. **Upgrading.** A task
that ended on an earlier build and still owes a report sends it on its next
pass. A host settles such tasks once.

## Left to the builder

- Names, and which test files the new tests go in.
- Whether the two drives share one helper for their metrics.
- Keeping the pass's future no larger than it is now (issue #162).

## After the plan review

The plan review (Fable 5.2 at Extra High effort, 2026-12-21) built the change in
the plan's shape and measured it. It found nothing wrong with the change, and
one hole in the host rule above.

- **The rule needs a closed ledger too.** An epoch and a delegated task report
  what they spent, so they owe that report only once their run's budget is
  home. When a run is interrupted between its result and its budget return, its
  task has ended, a pass reports `outstanding: 0`, and the report comes to be
  owed later. Measured: the goal's slot stayed taken until one more pass. The
  rule becomes: settle a task until a pass returns with the task ended,
  `outstanding: 0`, and no budget out on its ledger (`outstanding_escrow` 0 in
  its snapshot). The code does not change for this: the report comes to be owed
  in a delivery, which the owner chose to cover by guidance.
- **A board entry is covered by a test too.** A goal root can be governed by a
  team's board, and its end by the goal's policy does not record the board's
  notice either.
