# A decided continuous goal ends a root that has no run (issue #273)

## Intent

An agent-owned continuous root can have a run of its own. When that run fails,
#254 keeps the root open so it goes on admitting epochs. If the goal is then
decided on its criteria, the decision retires the wake gate, so no epoch can be
admitted again. Nothing ends the root: it stays `InProgress` for good, bound to
a dead run, and its dependents stay `Blocked`. Only a `Cancel`, or terminating
the root's own agent, ends it.

Measured both ways round on `main` (98bf4bff): the run fails, then
`RecordGoalDecision { CriteriaSatisfied }` applies; and the decision applies
while the run is live, then the run fails. After four rounds of settle passes
the root is still `InProgress`, its goal `Satisfied`, its budget ledger empty.

## Why

Two #254 rules each leave continuous roots out, for reasons that hold only
while the gate is open:

- the failed-run rule (`ended_run`, `crates/rakka-agent/src/task/ended_run.rs`),
  because ending the root would stop its epochs;
- the decided-goal rule (`goal_decision_ending_root`, `crates/rakka-agent/src/task.rs`),
  because a continuous root "works through its epochs".

Once a decision has retired the gate there are no epochs to protect, and the
root's own run was the only other way to end it.

## Goals

- An agent-owned continuous root whose goal is decided ends once nothing in its
  budget ledger is still out: its own run has ended (or it never had a live
  one) and no epoch is running. It ends `Cancelled`, reason `goal-<code>`,
  whatever the decision was (`goal-criteria-satisfied`, `goal-criteria-not-met`,
  and for an operator's other decisions, such as `ExecutionFailed`,
  `goal-execution-failed`). Its goal keeps its own decision.
- It ends on the first pass or delivery that finds that true: the decision
  command's own settle pass when the ledger is already empty, or the delivery
  that takes the last budget home (the run's end, or the last epoch's result).
  A settle pass whose own later steps empty the ledger (a refused offer, a
  refused epoch creation) ends it on the next pass.

## Non-goals

- A human-owned continuous root is unchanged. A person can still submit its
  result (`a_decided_goal_is_left_to_its_coordinator` pins it).
- A continuous root whose goal is not decided is unchanged: its own failed run
  does not end it, and it goes on admitting epochs.
- A decided root whose own run is live is left to that run, as today.
- A continuous root handed off after its goal was decided stays open, as
  today. Its live run hands it to a target a decided goal can never assign, so
  the run waits for a handoff result that cannot come and keeps its budget out.
  The finite twin ends (#254), because the finite case asks "no assignment".
  The owner left this to #274, which asks whether such a handoff should be
  refused (2026-12-20, after the plan review). A test pins today's behaviour.
- No durable change: no new field, enum variant, schema version, error code or
  reason code.

## Anti-goals

- Ending the root while an epoch still runs. A satisfied or unsatisfied
  decision never asked to stop work, and today an epoch already running when
  the gate closes runs to its end.
- Ending the root `Failed` for a run failure the goal had tolerated.

## Approaches

**How the root ends.**

1. **Cancel it for the goal** (picked by the owner). Ends `Cancelled`,
   `goal-<code>`, through the path a decided goal already takes to end a finite
   root with no run (#254), and that a cancel or expiry decision takes for any
   root. One condition added to the decided-goal rule.
2. End it the way its run did. Stop skipping continuous roots in the failed-run
   rule once the gate is closed: the root asks its dead run and ends `Failed`
   with the run's reason, as a finite root does. Rejected: the goal would read
   `Satisfied` while the task reads `Failed`, over a failure the goal had
   tolerated, perhaps long before.

**When, if an epoch still runs at the decision.**

1. **After the epoch** (picked by the owner). Wait until the ledger holds
   nothing. The epoch's result is recorded, and its arrival ends the root.
2. At once, cancelling the epoch. Rejected: it cuts short work the decision
   never asked to stop.

## The how, as decided

- `goal_decision_ending_root` gains a second case for "nothing else ends it": an
  agent-owned continuous root whose escrow ledger has no outstanding child. That
  is the proof `ended_run` already relies on: a run holds its budget from the
  transition that assigns it and returns it only once terminal, and every epoch
  holds a child of the same ledger. An offered assignment holds a child too, so
  an offer in flight also waits.
- Everything after that is the existing cancellation path in
  `settle_requested_cancellation`: the marker with reason `goal-<code>`, the
  run-cancel an accepted generation is owed (an ended run only answers it), and
  finalization, which a closed ledger permits at once.
- A spike of exactly this condition ended the root in both orders:
  `Cancelled`, `goal-criteria-satisfied`. Run first: in the decision command's
  own settle pass. Decision first: when the failed run's budget came home,
  before any separate task pass.

## Consequences a person meets

- Dependents hear the root's end. Under the default `CancelDependents` policy
  they are cancelled, as for a finite root ended by its decided goal. Today
  they stay `Blocked` for good. `ContinueWithEvidence` dependents proceed. No
  root this change ends has a delegating parent: a delegated creation cannot
  carry a goal spec.
- An end that lands in a delivery records the root `Cancelled` at once. What it
  owes for that (the run-cancel, the dependents' outcomes) goes out on its next
  settle pass, since a delivery makes local progress only.
- Mixed builds: an older replica leaves such a root open; a newer one ends it on
  its next pass. A root already stuck when the new build is deployed ends on its
  first settle pass after the upgrade, which a host's sweep of open tasks
  reaches. The end is one-way: a `Satisfied` goal's root reads `Cancelled`, and
  its default-policy dependents are cancelled with it.

## Tests

- A real failing own run and a criteria decision, in both orders: the root ends
  `Cancelled`, `goal-criteria-satisfied`, its goal `Satisfied`.
- A criteria-not-met decision: `goal-criteria-not-met`.
- An epoch running when the decision lands, with the own run already ended:
  the root stays open until the epoch's result is accepted, then ends.
- A decided root whose own run is live stays open until that run ends.
- Kept green as they are: `a_continuous_root_whose_own_run_failed_keeps_admitting_epochs`
  (gate open) and `a_decided_goal_is_left_to_its_coordinator` (human-owned).

## Docs

- `docs/rakka-agents.md`: the "A decided goal ends a root that has no run"
  paragraph, the continuous-root exception after it, and "A goal its criteria
  decided retires the gate and is left to its coordinator's completion".
- `docs/rakka-compatibility.md`: an entry for #273, and the #254 table's row
  "A continuous goal's root whose own run failed | Unchanged", which no longer
  holds once its goal is decided.
- `CHANGELOG.md`: a behaviour-change line under Fixed.

## Left to the builder

- Where in the decided-goal rule the new case sits, and its doc comment.
- The test fixture for an agent-owned continuous root with an activated goal
  contract (the spike built one inline).
- Whether a run-cancel is in fact sent to the dead run, and what the docs say
  about it, measured rather than assumed.
