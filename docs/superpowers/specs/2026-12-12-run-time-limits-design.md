# A run's two time limits (issue #257, part 3)

Issue #257 asks five things. The owner approved doing them as four pull
requests, in this order (2026-12-11):

1. Calls at once (asks 1 and 2), merged as PR #260.
2. Attempts (ask 4), merged as PR #261.
3. Time (ask 3), this document.
4. The agent's budgets bound to its tasks (ask 5).

## 1. Why

A run has one time limit, `max_wall_clock_millis`, and it fails people in two
ways.

**Nothing fires it.**
- The deadline is checked only when the run next charges a turn, sends a
  waiting call (part 1) or sends a call again after "not executed" (#253).
- A run parked on an approval passes its deadline and stays
  `WaitingForApproval`. With no checkpoint expiry set, which is how the host
  runs, it ends only after somebody answers. The person's approval is taken,
  its call is made, and the next turn ends the run.

**It counts the wait.** The deadline is `started_at` plus the limit. So an
agent given ten minutes to work spends them while a person is at lunch.

Spec 9.7 already lists "active execution time" and "elapsed deadline" as two
dimensions. `AgentBudgetCeilings` has one. The host leaves
`max_wall_clock_millis` unbound until this lands. Part 4 would bind the
agent's time limits to its tasks, so it needs this first.

**The owner's rulings (2026-12-12):**
- **Two separate limits,** not one clock that stops while a person decides.
- **The active clock stops whenever the run's status is a wait for a
  person** (option A, "simple is better here"). That is `WaitingForApproval`,
  `WaitingForAuthorization` or `WaitingForReconciliation`, and it applies
  even while the run's other calls are still running.
- **The clock is counted at every write of the run's record** (approach 1,
  section 4).

## 2. What exists (main `ee47f7b3`)

All paths are under `crates/rakka-agent/src/`.

**The limit and the deadline.**
- `max_wall_clock_millis: Option<u64>` lives in two places:
  - `AgentBudgetCeilings` (`definition.rs:442`), the definition's envelope.
    It is narrowed by `narrowing_violations`, and admission's
    `BoundedBudgets` requirement needs it set (`admission.rs:542`).
  - `AgentBudgetLimits` (`budget.rs:507`), the non-conserved half of a grant.
    It is narrowed down the hierarchy by `narrowed_to`. A continuous goal's
    epoch narrows it further to the epoch's own deadline (`task.rs:8877`).
- `AgentRunBudget::allocate` (`budget.rs:1199`) fixes
  `deadline = started_at + limit` at the moment the run accepts its
  assignment.
- `check_deadline(now)` (`budget.rs:1685`) reports
  `AgentBudgetExhaustion { WallClock, limit, elapsed }`.

**Who checks it.**
- Every turn charge: `charge_iteration`, `charge_model_call`,
  `charge_tool_call`, `reserve_model_turn` and `reserve_tool_turn`.
- The recovery check, `exhaustion(now)`.
- The send step, `AgentLoopState::send_plan` (`loop_runtime.rs:1004`). It
  checks only in a run with a limit on calls at once. A call whose grant was
  issued at or after the deadline is exempt "until part 3".
- The re-send after "not executed" (`run.rs:6599`), refused
  `run-redispatch-past-deadline`.

**How a run ends on it.**
- `park_or_terminate` (`run.rs:2088`) sends a non-conserved dimension to
  `end_when_settled` (`run.rs:1992`).
- That function records the reason, cancels what the run never sent, closes
  its gates, waits for calls already out, and ends the run when the last one
  is known.
- The send step's end (`send_step`, `run.rs:2036`) goes the same way.

**Timers.**
- Nothing in Rakka fires a run's timers. The host delivers
  `AgentRunEntityCommand::FireCheckpointTimers` at the operational snapshot's
  `next_wake` (`query.rs:822`).
- `next_wake` is the earliest checkpoint deadline the sweep acts on. The fire
  (`fire_checkpoint_timers`, `run.rs:7864`) and `next_wake` read one
  predicate, `timer_sweep_acts_on`, so the snapshot never reports a wake the
  fire skips (issue #127).
- The fire goes through `unchanged_by` (`run.rs:10976`). It runs the fire on
  a copy of the record, and when nothing but `updated_at` would change it
  answers `Unchanged` and writes nothing.

**Statuses and writes.**
- The run's status is set in about 54 places in `run.rs`.
- A turn with one call behind an approval gate shows `WaitingForApproval`
  while its other calls run (`live_status`, `checkpoint_wait_status`).
- Nothing in this crate sets `Suspended` outside tests.
- Every write of the run's record goes through the exchange host's one
  `persist` (`choreography.rs:2461`). That covers the six `initiate` sites in
  `run.rs`, `accept`, and the courier's bookkeeping.

**Records.**
- The run record is at schema version 2. Under the N/N+1 policy a build
  fails closed on a newer version.
- The escrow ledger is at version 1 and the task state at version 2.
- The run snapshot carries the whole `AgentRunBudget` (`run.rs:1692`), and
  the goal view's run nodes carry it too (`query.rs:1605`).
- The task records the dimension a run ended on, in `exhausted:
  Option<AgentBudgetDimension>` (`task.rs:3698`).

## 3. Goals

- **G1. Two limits.** `max_wall_clock_millis` keeps its meaning: time since
  the run accepted its assignment, everything counted. A new limit,
  `max_active_millis`, counts the run's time less the time it rests on a
  wait for a person.
- **G2. Both fire.** A live run's `next_wake` includes the instant a time
  limit ends it, and `FireCheckpointTimers` ends a run past either limit:
  `BudgetExhausted { wall-clock }` or `BudgetExhausted { active-time }`.
- **G3. No call leaves past either limit.** Part 1's exemption for a grant
  issued at or after the deadline goes.
- **G4. The run read reports the instant a time limit will end the run.**
  The host's Studio shows it to the person being asked.
- **G5. Nothing changes for a run without `max_active_millis`,** except that
  the elapsed deadline now fires (G2) and is checked at every send (G3).

**Non-goals.**
- The conversation entity's own `max_wall_clock_millis`.
- Checkpoint SLA and expiry timers, and an approval grant's own expiry. A
  grant that runs out is still refused at dispatch and ends the run, as
  today.
- A continuous goal's epoch deadline, which still narrows the elapsed limit
  only.
- Binding the agent's limits to its tasks, which is part 4.
- Any timer driver in Rakka. The host still delivers the fire.

**Anti-goals.**
- An existing limit that gets looser.
- A finished run, waiting for its task to accept its result, that fails on
  its time limit. Since #254 its task would fail with it.
- A build that drops a run's active limit or clock and carries on as if the
  run had none.

## 4. Approaches

How the active clock is kept:

1. **Count at every write (chosen by the owner).**
   - Each time the run's record is saved, the time since the last count is
     added to the active total, unless the run rested on a wait for a person
     over that stretch.
   - A status changes only at a write, so the count is exact.
   - One place, the host's `persist`, covers every write, including any
     status site added later.
2. **Count where a person-wait opens and closes.**
   - The clock stops and starts at checkpoint open and close, and at
     reconciliation park and release.
   - Fewer writes touch the clock. But about 54 status sites and many
     park and release paths make a missed one likely, and a missed one leaves
     the clock stopped, or running, for the rest of the run.

There was one sensible way to fire it: widen the existing
`FireCheckpointTimers` and `next_wake`, as the issue asks, so the host needs
no new wiring. A single clock that moves the deadline was ruled out by the
owner's two-limits ruling.

## 5. The design

### 5.1 The new limit

- **The field.** `max_active_millis: Option<u64>` goes on
  `AgentBudgetCeilings` and `AgentBudgetLimits`, written only when set
  (`#[serde(default, skip_serializing_if = "Option::is_none")]`). Every
  definition, grant, task, goal and escrow record that doesn't set it encodes
  as before.
- **Narrowing.** It is narrowed like `max_wall_clock_millis`:
  - `from_ceilings` copies it;
  - `narrowed_to` takes the smaller;
  - `narrowing_violations` refuses a narrowed envelope that widens it or
    leaves it unbounded.
- **Admission (my call).** `BoundedBudgets` does not require it. The elapsed
  limit already bounds every unattended run's time. Requiring the new field
  would refuse every unattended agent until its envelope names it.
- **The epoch deadline** narrows `max_wall_clock_millis` only, as today.
- **The dimension.** `AgentBudgetDimension::ActiveTime`, labelled
  `active-time`. It is not conserved, so it is neither escrowed nor topped
  up, and `park_or_terminate` ends the run on it. It joins every bounded label
  set that lists the dimensions (the telemetry catalogue).
- **The meaning of the existing dimension.** `WallClock` keeps its meaning.
  Its doc says "elapsed since the run accepted its assignment".

### 5.2 The active clock on the run's ledger

`AgentRunBudget` gains three values. They are written only while the run has
an active limit, so a run without one encodes byte for byte as before. Names
are the builder's to settle:

- `active_used_millis: u64`: active time counted so far.
- `active_counted_at: AgentTimestampMillis`: when it was last counted.
- `active_clock_stopped: bool`: whether the run rested on a wait for a
  person since then.

**At acceptance.** `allocate` starts the clock: used 0, counted at
`started_at`, not stopped.

**The count, at every write of the run's record:**
- If the clock was not stopped, add `now − active_counted_at` to the used
  total. Saturate at zero, so a clock that reads earlier on another pod adds
  nothing.
- If the clock was running before the count, or restarts at it, set
  `active_counted_at` to the later of itself and `now`. It never moves back,
  so a write from a pod with a slower clock can't let the next count add the
  difference twice. A count that finds the clock stopped and leaves it
  stopped moves nothing, so a run parked after crossing its limit keeps
  reporting the instant it crossed (as built, a controller's ruling during
  execution).
- Set `active_clock_stopped` from the status the write leaves: true for
  `WaitingForApproval`, `WaitingForAuthorization` or
  `WaitingForReconciliation`, and false otherwise.
- A run that has ended, or is winding down (it has an end recorded, or is
  `Cancelling`), counts nothing more. Its clock is frozen where it was.

**Where the count runs.** It belongs in one place that every write passes
through: the exchange host's `persist`, through a hook on the state trait,
with `now` threaded to it. A builder who finds a write that bypasses
`persist` adds the count there too. A test drives each kind of write and
shows that each one counts.

**Active time at `now`, without a write.** It is the used total, plus
`now − active_counted_at` unless the clock is stopped. Every check in this
document reads that figure and changes nothing.

**Trap.** The fire's `unchanged_by` compares a copy of the record. So the
fire must read the clock and never count it. Otherwise every fire would
write.

**The active end** is the instant active time reaches the limit: `counted_at
+ (limit − used)` while the clock runs. While it is stopped there is no end
instant, only time left, with one exception (my call, from the builder
check):
- A run can be stopped and already over. An unknown outcome parks the run
  with no time check, and a write that lands after the active end but before
  a late fire counts the used total to the limit or past it.
- Such a run's active end is the instant it crossed the limit,
  `counted_at − (used − limit)`, which is already due. The fire ends it, and
  `next_wake` and `time_limit_at` report that instant.
- If such a run's clock restarts before the run ends, the figure becomes the
  restart less the time over. That is also due, and the next check ends the
  run: the send step if that pass takes a call, otherwise the next turn's
  charge, a later send step or the fire (as built).
- That keeps issue #127's rule that the snapshot reports every wake the fire
  acts on.

### 5.3 The checks

- **One check for both limits.** `check_deadline(now)` becomes one check of
  both, the elapsed deadline first and then active time. Every caller listed
  in section 2 uses it: the turn charges, the recovery check, the send step
  and the re-send after "not executed".
- **What a crossed limit reports:**
  - The elapsed limit reports `WallClock { limit, elapsed }` as today.
  - The active limit reports `ActiveTime { limit, active time at now }`.
- **The re-send.** It keeps its code `run-redispatch-past-deadline` for both
  limits (my call). The exhaustion's dimension says which limit was crossed.

**At the send step (G3):**
- `send_plan` checks both limits in every run, not only in a run with a
  limit on calls at once. Part 1 checked only there because only there do
  calls wait. Now a time limit ends the run wherever it is.
- A call whose grant was issued at or after the deadline is no longer exempt.
- The check covers the kinds a turn commits, as today. The four kinds that
  are not the agent's work, and a goal evaluation, go out as before.
- A run with no limit on calls at once that crashed after committing a call,
  and recovers past a time limit, now ends instead of sending it.

### 5.4 The fire (G2)

**When the fire ends a run.** `FireCheckpointTimers` keeps its name and
widens: after the checkpoint sweep, it ends a run past either limit, through
`end_when_settled` with `BudgetExhausted`. It does this only when the run:
- is live: not ended, with no end recorded, and not `Cancelling`;
- **is not resting on its result proposal** (anti-goal 2, my call). The run's
  work is done, and the time the task takes to decide is not its time. If
  the task sends it back to work, its next turn charge checks both limits as
  today and ends it there. (As built: the active clock still runs while it
  rests; only the fire holds back.)
- **is not awaiting the answer to a handoff whose send has left it** (added
  by the final review, a controller's ruling during execution, and narrowed
  by the owner before the push). The send has left when the task recorded
  the transfer (`Sent`), or when the cell is `Pending` and its send is no
  longer `Pending`: out, in flight or of unknown outcome. A handoff whose
  send is still `Pending`, behind its approval or authorization or waiting
  for room, is not exempt: the fire ends the run like any run with an
  unsent call, and the fence cancels the send and settles the handoff
  `Failed`. Ending a run whose send has left would leave the
  task's end report racing the target's acceptance, and an acceptance
  landing on the ended run would record `handed-off` on a failed run. The
  target's answer decides: accepted, the run ends `HandedOff`; refused, it
  resumes and its next turn charge ends it if it is over. A handoff whose
  target never answers is not ended by the fire, and neither is one whose
  send is parked on reconciliation past the deadline (there the re-send is
  refused, as before part 3).

**What happens when it ends.** `end_when_settled` does what it does on any
end:
- Unsent calls are cancelled and their gates closed.
- The run's open approvals and authorizations close (issue #133).
- Calls already out are waited for.
- A run holding a call of unknown outcome waits, `WaitingForReconciliation`,
  until a person answers. A reconciliation checkpoint still never expires.

**Children.** A run waiting on its children (`AwaitingChildren`) or on a
top-up is ended like any live run. Both limits are its own, and its children
have limits of their own.

**One predicate.** The fire and `next_wake` read the same predicate for
whether a time limit can end this run, as the checkpoint sweep and
`next_wake` already do (issue #127).

**A repeated fire.** It is clock-fenced and idempotent. A fire before the
limit changes nothing and answers `Unchanged`. A fire after the run ended
finds it ended.

### 5.5 What a reader sees (G4)

**`next_wake`.** The operational snapshot's `next_wake` becomes the earliest
of:
- the checkpoint deadlines it reports today;
- the elapsed deadline;
- the active end, while that clock runs.

It includes a time limit only where the fire would act on it (section 5.4).
Its doc grows to say so.

**`time_limit_at`.** A new field on the operational snapshot (the name is the
builder's). It is the instant a time limit will end the run if nothing
changes, or `None`:
- While the active clock runs, it is the earlier of the elapsed deadline and
  the active end.
- While the clock is stopped, it is the elapsed deadline, unless the run
  already crossed its active limit (5.2); then it is that crossing instant,
  which is already due.

A run waiting for a person therefore shows the instant its elapsed limit
ends it, which is what Studio shows the person being asked.

**The run snapshot's `budget`** carries the active limit, the time used and
whether the clock is stopped, as the record does. `deadline()` keeps meaning
the elapsed deadline. A new accessor gives active time at `now`.

### 5.6 The record and older builds

- **The run record moves to schema version 3, stamped only on a run whose
  grant carries `max_active_millis`.** That stamp is made at acceptance. A
  run without the limit stays at version 2 and writes nothing new. A version
  2 build fails closed on a version 3 record. It would otherwise drop the
  limit and the clock, and the run would carry on with no active limit (anti
  goal 3). The precedent is graph state version 3, stamped only by the one
  write that needs it.
- **The run state's default read window becomes versions 1 to 3** (my call,
  from the builder check).
  - Under the plain N/N+1 window, version 3 would close version 1, the first
    time a window closed on a version that records still carry.
  - Version 1 run records come only from untagged builds between 2026-07-13
    and 2026-08-25. They are runs created before the version 2 bump that never
    ended, and ended ones never repaired by the opt-in
    `AgentRunTerminalStampBackfill`.
  - The backfill checks the same policy, so under N/N+1 it could no longer
    read the records it exists to repair.
  - Version 3 changes nothing about how a version 1 record decodes, so
    reading it stays safe. Graph state already reads versions 1 to 3.
  - Only the run state's default window changes. Every other kind keeps
    N/N+1.
- **The escrow ledger moves to version 2, stamped only when its limits carry
  `max_active_millis`** (my call, from the builder check). An older build then
  refuses the task or goal holding that ledger, rather than rewriting it
  without the limit and granting the next run none. Version 1 stays inside
  the N/N+1 window. The task state is not stamped: most tasks are at version
  1, and a task version 3 would put them outside the window.
- **What else can carry the new field.**
  - **Definitions.** An older build reads one and ignores the field. It never
    rewrites a published definition. Two copies were exceptions (found while
    documenting, a controller's ruling during execution); the owner then had
    the first stamped:
    - The agent's own record holds its definition and its admitted envelope.
      It moves to version 2 (`agent-entity-state`), stamped by the write that
      gives either envelope `max_active_millis` and never lowered, with
      `INITIAL_AGENT_ENTITY_STATE_SCHEMA_VERSION` 1 for an agent without it.
      An older build refuses it on load instead of rewriting it without the
      field.
    - A task's copy of its definition can carry the field while its escrow
      does not (an epoch's limits come from its root's escrow). An older build
      that rewrites such a task drops the field from the copy, which no grant
      reads.
  - **Grants in exchange payloads,** such as the assignment a run accepts. An
    older replica that takes one drops the field and creates a run with no
    active limit.
  - **The run-ended report's `exhausted` dimension,** which travels in an
    exchange payload. The task record never stores it. An older task replica
    that cannot read a report naming `active-time` treats it as "ended,
    unreported" (`task/ended_run.rs:170`). The task still ends, under the code
    `unreported`.
- **The rollout rule.** Deploy this build to every replica before any
  definition, task or goal sets `max_active_millis`. Below this build, a
  rollback finds every run that carries the limit refused, from the moment it
  accepted its assignment, and so is every task or goal whose escrow carries
  it, and every agent whose record carries it. That is the run state's
  version 2 rule again: refuse, never drop.
- **The elapsed deadline needs no new record field.** That it now fires
  changes no stored byte.

### 5.7 The held figure behind one method

Part 2's final review asked for this before part 3 touches the reservation
sites, and it was deferred to this part. Today four call sites read
`attempts_held_uncounted()` and pass it in. Instead, one `AgentLoopState`
method will read the held figure and reserve, so a stale or wrong figure
can't be passed. This is a refactor and changes no behaviour.

## 6. Cases to hold to

Times are in milliseconds from acceptance at 0.

1. **Elapsed fires on a parked run.** Elapsed limit 1,000. The run parks on an
   approval at 100. A fire at 1,000 ends it `BudgetExhausted { wall-clock,
   limit 1000 }`, and the approval closes. `next_wake` from 100 onwards is
   1,000, or the checkpoint's earlier deadline if it has one.
2. **Active stops while a person decides.** Active limit 1,000. The run works
   0 to 400, waits for approval 400 to 10,400, and works again from 10,400.
   It ends at 11,000, active time 1,000. A fire at 5,000 changes nothing.
   While it waits, `next_wake` holds no time limit, and `time_limit_at` is
   `None`.
3. **Status, not activity (option A).** A turn with three calls, one behind an
   approval gate. The run shows `WaitingForApproval` while the other two run,
   and its active clock is stopped over that stretch.
4. **Reconciliation stops it too.** A run parked `WaitingForReconciliation`
   adds no active time until the answer.
5. **A late approval.** Elapsed limit 1,000, and the approval is given at
   1,200 before any fire. The call is not sent. The run ends `wall-clock`.
   This is the end of part 1's exemption.
6. **A finished run is left alone.** A run resting on its result proposal past
   both limits is not ended by the fire, and `next_wake` reports no time limit
   for it. If the task sends it back, its next turn charge ends it.
7. **A call out at the end.** A tool call is out when the fire ends the run.
   The run waits `Cancelling` and ends when the result lands, under
   `wall-clock` or `active-time`.
8. **No limit on calls at once.** A run with an active limit and no limit on
   calls at once, past its active limit with a committed unsent call, does not
   send it and ends `active-time`.
9. **Without the new limit nothing new is written.** A run whose grant has no
   `max_active_millis` encodes byte for byte as before after every write, and
   stays at schema version 2. Pin the bytes against main `ee47f7b3`.
10. **A version 2 build refuses a version 3 run,** and a version 1 escrow
    reader refuses a version 2 ledger. Use the schema gate test pattern. The
    default policy still reads a version 1 run record, and the terminal stamp
    backfill still repairs one.
11. **Each kind of write counts.** A command transition, a settle pass write,
    an accepted exchange and the courier's bookkeeping each add the stretch
    since the last count.
12. **A clock that steps back** across pods adds nothing and never goes
    negative.
13. **Narrowing.** An envelope narrowed to unbound or widen
    `max_active_millis` is refused. A grant takes the smaller of the task's
    and the definition's.
14. **The fire is idempotent.** Two fires after the limit end the run once,
    and the second answers `Unchanged`.
15. **Stopped and already over.** A run whose clock stops after its active end
    and before any fire is ended by the next fire. `next_wake` reports the
    instant it crossed the limit.

## 7. Upgrade, mixed builds and rollback

- **Runs without `max_active_millis`.**
  - Their records are unchanged.
  - The only behaviour changes are that the elapsed deadline now fires, and
    that the send step now checks time in every run.
  - An older replica that handles such a run checks the deadline as it did
    before, at turn charges. It never fires it.
- **Runs with it.** Their records are stamped version 3, and version 2 builds
  refuse them, live or ended. Escrow ledgers that carry the limit are stamped
  version 2, and older builds refuse the tasks and goals that hold them.
- **Version 1 run records** stay readable by default (section 5.6).
- **Deploy before setting** the new limit, as section 5.6 says.

## 8. Tests

- **Unit tests in `budget.rs`:**
  - the count's arithmetic, stop and start;
  - the saturating clock;
  - the active end;
  - the order in which the two checks run;
  - both serialization cases (absent when unset; present when set).
- **A new integration test file** holds cases 1 to 15, through the run
  entity and the real fire command.
- **Changed tests:**
  - Tests that pinned part 1's exemption for a late grant now assert that the
    call is not sent.
  - Tests that pinned "no check without a limit on calls at once" now assert
    the end.
- **Kept:**
  - the growth reserve measurement, with the three new values at their
    widest;
  - stack margin;
  - the telemetry catalogue tests.

## 9. Documents

- `docs/rakka-agents.md`, Budgets:
  - the two limits;
  - what stops the active clock;
  - the fire and `next_wake`;
  - `time_limit_at`;
  - the proposal exception.
  It also drops part 1's "until part 3" wording.
- `docs/rakka-compatibility.md`:
  - a new entry for #257 part 3, covering the schema, the rollout rule and
    the behaviour changes for runs without the new limit;
  - amendments to part 1's and #253's entries that this makes untrue.
- `docs/plans/rakka-agent/spec.md` 9.7: both time dimensions, and that the
  runtime fires them.
- `CHANGELOG.md`.

## 10. Left to the builder

- The names of the three ledger values and of the snapshot field.
- How `now` reaches the `persist` hook.
- Where exactly the fire's predicate lives, provided the fire and `next_wake`
  share it.
- Whether "resting on its result proposal" is read from
  `AgentLoopState::proposal()` or from something stricter.
