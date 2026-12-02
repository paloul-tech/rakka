# A refused epoch creation ends the epoch it would have started (issue #246)

## 1. Why

A continuous goal's root task admits a wake, then owes the epoch's creation to
the epoch's own task scope. If the target refuses that creation, the root
learns nothing it acts on. It keeps the occurrence active and keeps the epoch's
budget reserved, and waits for an epoch result that can never come. Under the
default overlap policy every later occurrence parks behind it. A hand release
(`CompleteWakeOccurrence`) frees the slot but not the budget, so on a tight
ledger the goal stays stuck (#246's probe).

The failure is silent. No error, metric or history entry names it, and the goal
still looks active with one epoch running. The fix makes a refusal end the
epoch it would have started: the slot and the budget come back, the refusal
is recorded and counted, and the goal moves on.

## 2. What exists (main `d8177947`)

- **Admission.** `admit_wake` makes the occurrence active and moves the
  admission count. `owe_epoch_creation` (`crates/rakka-agent/src/task.rs`)
  debits the epoch's budget from the root's ledger up front, as an escrow child
  keyed by the epoch's derived run (`open_child`). It owes one
  `AgentExchangeKind::Creation`, under the operation id
  `epoch_admission_operation_id(tenant, goal, wake)` (`wake.rs:349`),
  addressed to `epoch_task_id_for_wake(wake)`. In production this is the only
  sender of a creation exchange.
- **The target.** `apply_creation_exchange` refuses whatever `create_task`
  refuses:
  - a payload that doesn't decode (`exchange-payload-decoding`,
    `exchange-payload-type-mismatch`);
  - a definition or input that fails validation;
  - a task already at the scope (`task-already-created`).

  `create_task`'s own comment says a replay "that has aged out of [the
  deduplication window] is still refused". So a creation re-driven after the
  target's journal no longer holds the first delivery is refused for the
  root's own epoch.
- **The reply.** `AgentTaskParticipant::check_settle` has no `Creation` arm, so
  every refusal is definitive. The receiver memoizes it, and the initiator
  settles it. `AgentTaskParticipant::settle` has no `Creation` arm either, so
  the root's state doesn't change. The settled reply stays in the root's
  `settled` log, which holds its last 64 settled exchanges
  (`AGENT_EXCHANGE_LOG_CAPACITY`).
- **An epoch's end.** `apply_epoch_result` already does what a refusal needs,
  on a scratch clone committed whole:
  - it settles and returns the escrow child;
  - it counts the outcome (`record_epoch_outcome`: the failure streak, backoff
    and escalation into suspension);
  - it observes the lifecycle;
  - it releases the occurrence under the ledger gate and promotes the next
    one, owing its creation;
  - it writes `epoch-settled` history and settles the ledger gate.

  It handles an ended goal (`release_ended`, no promotion), a cancelling root
  (`close_admission_on_cancellation`), and a wake already released by hand
  (`NotActive`: the outcome still counts, and the returned budget retries a
  parked occurrence).
- **The settle pass.** `settle_side_effects` runs its observation and
  settlement steps, each an `initiate` through `initiate_observing_wait`
  (#225), then `drive_pending_exchanges` last. The drive is the only place a
  reply settles.
- **Metrics.** `rakka.agent.epochs` counts `admitted` / `completed` / `failed`
  / `cancelled`. Its result outcomes are emitted only on the epoch-result
  accept path (`record_epoch_settlement`).

## 3. The owner's decisions (2026-12-01)

1. **Option (a) of #246:**
   - The root settles a refused epoch creation: it releases the occurrence,
     returns the epoch's escrow, records history, counts it toward the
     failure streak, and lets the next parked occurrence follow (after the
     backoff, decision 3).
   - `task-already-created` for the root's own epoch is answered as accepted
     (create-or-adopt).
2. **Goals already stuck when this ships are repaired on the settle pass:** for
   each active occurrence, the root looks up its creation's settled result in
   its own log and settles a refusal the same way.
3. **A refusal is a failed epoch, backoff included:** the next parked
   occurrence waits out the backoff, as after a failed epoch today.
4. **A third repair source:** an open epoch escrow child with no active
   occurrence. Its wake is read back from the child's id, and it is settled
   when the root's log holds a refusal for that wake's creation. This repairs
   #246's own probe.

## 4. Goals, non-goals, anti-goals

**Goals**

- A refused epoch creation frees its slot and returns its budget in the same
  settle pass that settles the reply, whatever the code.
- It is recorded (`epoch-settled` history naming the code), counted
  (`rakka.agent.epochs{outcome="refused"}`), logged at `warn`, and accounted
  as a failed epoch (streak, backoff, escalation).
- A re-driven creation of the root's own, existing epoch is accepted, not
  refused.
- A goal stuck before this ships recovers on its next settle pass, while its
  refusal is still among the root's last 64 settled exchanges. That includes
  one whose occurrence an operator has since released by hand.

**Non-goals**

- Retrying a refused creation. Each occurrence has its own derived scope, so
  the goal recovers on its next occurrence (5.1).
- Finding the target's reasons. The root records the code it was given.
- Recovering a stuck goal whose refusal has aged out of the root's log
  (5.6).
- Letting the next occurrence skip the backoff a refusal engages.
- Any change to the delegation, assignment or other exchange kinds.

**Anti-goals**

- **Releasing a slot whose epoch exists and runs.** The adopt check (5.2) is
  what prevents this, and it must not accept a task that isn't this root's
  epoch for this wake.
- **Settling twice.** A refusal is settled once: afterwards its occurrence
  is inactive and its escrow child is gone, and the step skips such a
  candidate.
- **A write on every settle pass.** A pass with nothing to settle writes
  nothing.

## 5. The design

### 5.1 Every refusal of an epoch creation is final

`check_settle` keeps no `Creation` arm. Every refusal is definitive at both
ends, as today.

The repo's classifier rule treats an undecodable payload as "not yet". I
considered that here, and rejected it for two reasons:

- **Existing receivers memoize the refusal.** An epoch scope that refused
  once already holds the refusal in its journal, and gets no other traffic to
  push it out. A root that kept the exchange outstanding would be answered
  from that memo forever, after every upgrade.
- **Nothing waits on a refused occurrence.** Its scope is derived from its
  wake. The next occurrence gets a new scope and a new creation, so the goal
  makes progress without the retry.

The cost: mid-upgrade, an occurrence whose creation an older target can't
decode is counted as one failed epoch, and the goal moves on.

### 5.2 The target adopts its own epoch

`apply_creation_exchange`, before `create_task`, answers accepted when all of
these hold:
- a task already exists at the scope;
- the creation carries a wake (`creation.wake.is_some()`);
- the existing task's `parent`, `goal` and `wake` equal the creation's.

The accepted payload is the task's current `AgentTaskOutcome`. The root
settles nothing on an accepted creation, so only its being accepted matters.

Anything else at the scope is still refused `task-already-created`. That
includes a task with no wake, another parent, or another goal.

The epoch scope is derived from the wake id, so a task at that scope with
this parent, goal and wake can only be this root's epoch for this
occurrence. The check reads only fields the epoch's creation itself wrote.

### 5.3 Where the root settles a refusal: one settle-pass step after the drive

A new step, `settle_refused_epoch_creations`, runs in `settle_side_effects`
right after `drive_pending_exchanges` (and after #225's wait comparison
around the drive). It is an `initiate` through `initiate_observing_wait`.

**The candidates.** The step gathers wakes from three sources, read-only:
- **Refused by this drive.** Before the drive, the store lists its
  outstanding `Creation` exchanges (`host.outstanding()`) and decodes each
  payload's `wake`. After the drive, each one whose operation id now has a
  refused `settled_result(op, AgentExchangeKind::Creation)` is a candidate,
  whether or not its occurrence is still active. This covers an occurrence an
  operator released by hand while its creation was still outstanding.
- **Refused earlier, still active.** Each active occurrence of a continuous
  root, whose creation's operation id (`epoch_admission_operation_id`) has a
  refused settled result. This covers a crash between the drive and the step,
  and a refusal an older build settled (5.6).
- **Refused earlier, released by hand.** Each open escrow child of the root
  whose id has the epoch run's form, `epoch-<digest>-gen-1`, and whose wake,
  `wake-<digest>`, is not active.
  - The wake is read back by stripping the `-gen-1` suffix and the `epoch-`
    prefix.
  - A child id that doesn't round-trip (`epoch_task_id_for_wake` of the read
    wake, then `run_id_for_assignment` at generation 1, gives back the child
    id) is skipped.
  - The candidate needs the same proof as the others: a refused settled
    result for `epoch_admission_operation_id` of that wake. An open child with
    no active occurrence is also what a running epoch released by hand looks
    like, but that epoch's creation settled accepted, so it is never a
    candidate.
  - This covers #246's probe: an older build settled the refusal, and an
    operator then released the occurrence by hand.

With no candidates, the step does nothing and writes nothing.

**The transition.** It re-reads the record. It settles a candidate (5.4)
only while the candidate's occurrence is active or its escrow child is still
open. When both are gone, the candidate was already settled, by this step or
a concurrent writer, and is skipped, so a refusal is never counted twice. It
commits every candidate it settles in one write.

**One mechanism for both cases.** The same step settles a refusal the drive
just settled, and a refusal an older build settled before this one shipped
(5.6).

**Considered: the reply-settle hook.** I had told the owner the release would
happen in `AgentTaskParticipant::settle`, in the same write as the reply. A
refused assignment's escrow release is the precedent. I moved it to the
settle pass for four reasons:
- **Failures retry.** The hook may not fail, and the settlement can: the
  escrow settlement, or the record's bounds check. A failed hook would leave the
  goal stuck silently until the repair ran. A failed step is an error, and
  the next pass retries it.
- **One path.** New refusals and pre-upgrade ones go through the same code.
- **It can report.** The store can count the metric and log; the participant
  has neither.
- **It changes nothing outside the store.** The participant's `settle` stays
  as it is.

The cost: two writes instead of one (the reply's settle, then the release). A
crash between them leaves today's stuck state, which the next pass repairs.
The release also lands before any caller sees the pass end.

**What still waits: the backoff.** The failed outcome engages backoff in
the same transition. Its delay is never zero (`validate` refuses an
`initial_millis` of 0), so the step never promotes a parked occurrence.
- **The step schedules the retry.** The shared settlement records the owed
  backoff re-wake (`ensure_rewakes`). `park_owed_rewakes` has already run
  earlier in the pass, so after the step's write commits, the store runs
  `park_owed_rewakes` again, and the re-wake is scheduled in this same pass.
- **The next occurrence follows when that re-wake fires.** Its admission then
  owes its creation, which that later pass's drive delivers.
- **The step owes no creation.** The one exchange it can owe is an ended,
  delegated root's report to its parent run, when the returned budget closes
  that root's ledger. The next drive delivers it.

### 5.4 What settling does: a failed epoch that consumed nothing

Extract the body of `apply_epoch_result`'s scratch closure into one
function, shared by both callers. It takes:
- the wake;
- the outcome class;
- the consumption (zero here);
- the digest (none here);
- the history detail;
- the operation id;
- `now`.

It returns the release and the owed exchanges.

`apply_epoch_result` keeps its forgery checks and calls the shared function.
The refusal step calls it with `AgentEpochOutcomeClass::Failed`, a zero
consumption and no digest. So everything an epoch's end does, a refusal does
too, in every branch (section 2's list). In particular:

- **The escrow child** is settled at zero and returned. A child already gone
  (`AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN`) is skipped, as for a result.
- **The outcome counts as failed:** the streak grows, backoff engages, and an
  escalation threshold, when set, suspends the goal.
- **The occurrence is released.** The backoff the failed outcome engaged
  holds any parked occurrence until the re-wake (5.3).
- **An ended goal** releases without promotion. **A cancelling root** admits
  nothing. **A wake already released by hand** still has its budget returned
  and its outcome counted, and the parked occurrence follows after the
  backoff, as after a failed result for a hand-released wake today.

The refusal's operation id is the creation's own. The history entry and any
lifecycle-flip entry use it.

### 5.5 What it records and reports

- **History.** One `epoch-settled` entry. Its detail is
  `creation-refused <wake> <code>`, where the code is the reply's
  `rejection_code()`. The refusal message is not persisted. A digest is not
  written. No new history kind is added, so no schema changes.
- **Metric.** `rakka.agent.epochs` gains the bounded outcome `refused`,
  counted once per settled refusal by the step after its write commits.
- **Log.** One `tracing::warn!` per settled refusal, carrying the refusal
  code and no tenant, task, goal or wake id. The crate keeps application
  identity out of logs (`task.rs:14140-14142`, and the matching promise in
  `docs/rakka-agents.md`). The history entry names the wake.
- **Wait spans (#225).** The step goes through `initiate_observing_wait`, so
  a root that is waiting again after the release closes its `wait` park.

### 5.6 Goals stuck before this ships

Such a goal has a settled refusal in its log. Its occurrence is either still
active (the second source) or was released by hand, with its escrow child
still open (the third source). Its next settle pass finds and settles it. The
pass comes from a command to the root, a wake delivery, or a host's sweep.

The repair holds while the refusal is among the root's last 64 settled
exchanges. A stuck goal does little else, so in practice it stays there.

**One case stays stuck, as a documented limit: the refusal aged out of the
log.** The root no longer has the answer, and an open child or an active
occurrence alone doesn't prove a refusal. The operator's tools are what they
are today: a hand release frees the slot, and the budget stays reserved.

### 5.7 Mixed builds and rollback

- **A newer target, an older root.** The adopt answer is `accepted`, which an
  older root settles as it would any accepted creation: nothing changes.
- **A newer root, an older target.** The target refuses as before. The newer
  root releases on any refusal. A re-drive past the older target's journal
  window, for the root's own running epoch, is refused `task-already-created`
  there, and the newer root releases a slot whose epoch runs. Then:
  - the epoch's result later counts again (the `NotActive` path);
  - its escrow child is already gone;
  - an overlapping epoch can be admitted in between.

  This needs a lost reply and 64 later exchanges applied at the epoch, during
  the rollout window. It is documented, not guarded.
- **An older root and an older target, then the upgrade.** The same re-drive
  can happen before this build ships. The older root settles the
  `task-already-created` refusal and changes nothing, while its epoch runs. If
  the upgrade lands while that epoch still runs, the second source settles
  the refusal, with the same three consequences. The repair can't tell this
  apart from a squatter, and excluding `task-already-created` would stop
  squatter-stuck goals from recovering. It is documented, not guarded.
- **Rollback** to an older build. The goal behaves as before the fix. Records
  carry no new field, history kind, error code or schema version. The
  `refused` metric label stops being emitted.

### 5.8 Known properties, not changed here

- A refusal counts as a failed epoch. The next occurrence waits out the
  backoff. A target that refuses every creation (for example, an epoch spec it
  always rejects) fails each occurrence once, backing off further each time,
  and suspends the goal only if an escalation threshold is set.
- The adopt check makes a re-delivered creation for an existing epoch
  accepted with the task's current outcome, not its original one.

## 6. Approaches considered

1. **The settle-pass step (chosen, 5.3).** One mechanism for new and old
   refusals. It is fallible and retried, and it can report.
2. **The reply-settle hook, plus the repair step.** The release would land in
   the same write as the reply, and the repair would cover the rest. That is
   two paths to the same settlement, and the hook can't fail, count or log.
3. **Classify undecodable refusals as "not yet" (5.1).** Rejected: existing
   receivers memoize them, and nothing needs the retry.

## 7. Proof

Integration tests, in a new `crates/rakka-agent/tests/refused_epoch_creation.rs`
unless noted. Each failing first, then passing:

- **Squatter refusal**, the #225 recipe: a task created at the epoch's
  derived scope before the admission. After the settle pass:
  - no active occurrence;
  - the escrow child is gone, and the root's available budget is restored;
  - `consecutive_failures` is 1;
  - one `epoch-settled` entry, `creation-refused <wake> task-already-created`;
  - `rakka.agent.epochs{outcome="refused"}` is 1;
  - a park closes (#225).
- **The parked occurrence follows after the backoff:**
  - a second wake parks behind the refused one;
  - after the settle pass, the backoff re-wake is in the wake-timer store and
    the second wake is still parked;
  - with the clock past the backoff, the scanner fires the re-wake, the second
    wake is admitted, and its creation is owed.
- **Hand release before the refusal:** the occurrence is released by hand
  while its creation is outstanding, and the target then refuses. The step
  returns the escrow and counts the failure, and the parked occurrence follows
  after the backoff.
- **#246's probe, repaired (the third source):**
  - a crash at the step's write builds the stuck state an older build leaves;
  - `CompleteWakeOccurrence` releases the occurrence;
  - the next settle pass returns the escrow child's budget and counts the
    failure, and the parked occurrence follows after the backoff.
- **The third source skips what it must:**
  - a running epoch released by hand (its creation settled accepted) keeps
    its child;
  - a root whose own run's child id has the `epoch-…-gen-1` form, with no
    refusal in the log, keeps it too.
- **No double count:** a candidate whose occurrence is inactive and whose
  escrow child is gone is skipped, so a second pass over the same settled
  refusal writes nothing.
- **An ended goal** (retired before the refusal is settled): the escrow is
  returned and nothing is promoted.
- **A cancelling root:** the escrow is returned and nothing is admitted.
- **Escalation:** with `escalate_after_failures` of 2 and a squatter at both
  epoch scopes:
  - the first occurrence is refused;
  - the backoff re-wake admits the second, which is refused too;
  - the goal is suspended.
- **`Parallel`:** two epochs run and one is refused. Only its slot is freed.
- **Pre-upgrade repair:** a crash at the step's write (`CrashingStateStore`)
  leaves the refusal settled and the slot held, which is the durable state an
  older build leaves. The next settle pass repairs it.
- **No write when there's nothing to do:** a settle pass on a healthy idle
  root and on one with a running epoch leaves the revision unchanged.
- **An accepted creation is never settled as refused.**
- **Adopt** (target side):
  - The target's journal entry for the first delivery has aged out (64 later
    applied exchanges at the epoch, or a store edit in the test). The same
    creation re-delivered is answered accepted, and the root's slot stays held.
  - A task at the scope with another parent, or no wake, is still refused.
- **The pinned #225 test**
  `an_epoch_creation_refused_by_its_target_leaves_the_root_holding_its_slot`
  is rewritten. It now asserts the release and a second park.
- **The sharded actor:** one test drives the refusal through
  `AgentTaskEntityShardingSettings`, to prove the step runs in the actor's
  settle pass.

Falsification, recorded in section 10:
- drop the step;
- drop each adopt field comparison;
- settle an accepted result;
- skip the escrow return;
- drop the first source (refused by this drive);
- drop the third source (an open child, released by hand);
- drop the round-trip check on the child id;
- skip the second `park_owed_rewakes`;
- drop the "active or child open" guard;
- count the outcome as `Cancelled`;
- skip the pre-check.

## 8. Docs

- **`docs/rakka-agents.md`:** the continuous-goal section gains "A refused
  epoch creation", covering what ends it, what it counts as, the adopt
  answer, and the repair and its limits.
- **`docs/rakka-agent-observability-catalogue.md`:** `rakka.agent.epochs`
  gains `refused`, and the `epoch-settled` detail is documented.
- **`docs/rakka-compatibility.md`:** an #246 entry: what is new, what a
  deployment sees (stuck goals recover), mixed builds (5.7), rollback.
- **`CHANGELOG.md`:** under Unreleased.

## 9. Left to the builder

- The step's exact name and its placement relative to #225's drive
  comparison: it must see the drive's committed state.
- How the pre-drive list of outstanding creations reaches the step (a value
  the store reads before the drive and passes on).
- How to age the target's journal entry out in the adopt test.
- The shape of the shared settlement function's parameters.

## 10. Calls made in the design (the owner's to reverse)

- **The release runs in a settle-pass step after the drive, not in the
  reply-settle hook (5.3).** This changes what I said before the owner's
  pick. Cost if wrong: two writes instead of one per refusal.
- **Every refusal is final, including an undecodable payload (5.1).** This
  also changes what I said. Cost if wrong: one occurrence lost and counted
  failed per undecodable creation during a rolling upgrade.
- **A refusal is accounted as `Failed`, not a new outcome class** (the
  backoff is the owner's decision 3). The metric has its own `refused` label.
  Cost if wrong: dashboards that sum `failed` don't see refusals.
- **The warning carries the code only (5.5).** Cost if wrong: an operator
  finds the goal through the history entry or the metric, not the log line.
- **The repair doesn't exclude `task-already-created` (5.7).** Cost if wrong:
  in the doubly rare case, a running epoch's slot is released, its consumption
  goes uncharged, and an overlapping epoch can run.
- **History reuses `epoch-settled` with a `creation-refused` detail.** No
  schema change. Cost if wrong: a reader that parses the detail's first word
  as an outcome class sees `creation-refused`.
- **The adopt check compares `parent`, `goal` and `wake`, and answers with the
  current outcome.**

## 11. As built

Branch `refused-epoch-creation`, off main `d8177947`. Plan:
`docs/superpowers/plans/2026-12-01-refused-epoch-creation.md`, executed
inline.

### 11.1 What was built

- **The adopt answer (5.2)**, in `apply_creation_exchange`. When the scope
  already holds a task and the creation carries a wake, a task with the same
  `parent`, `goal` and `wake` is answered `accepted` with its current outcome
  before `create_task` runs.
- **The shared settlement (5.4).** `settle_epoch_end` is the former body of
  `apply_epoch_result`'s transition. It takes an `EpochEnd`: wake, outcome
  class, consumption, digest, history detail, operation id.
  `apply_epoch_result` keeps its decode and forgery checks and calls it with
  the detail `<outcome> <wake>`.
- **The step (5.3)**, `settle_refused_epoch_creations`, runs in
  `settle_side_effects` after the drive and after
  `record_unsettleable_exchanges`. Its candidates have **one source**, not
  three (11.2, first call): each open escrow child that
  `epoch_wake_for_escrow_child` maps back to a wake, whose creation the
  settled log holds as refused. With none, it returns without writing.
  Otherwise one `initiate_observing_wait` settles each candidate on its own
  scratch clone, with `Failed`, zero consumption, no digest and the detail
  `creation-refused <wake> <code>`. After the write, one
  `rakka.agent.epochs{outcome="refused"}` and one code-only warning are
  emitted per settlement, then `park_owed_rewakes` runs again when anything
  settled. The second park is counted in the pass's `rewakes_parked`.
- **The parser** `epoch_wake_for_escrow_child` strips `-gen-1` and `epoch-`,
  refuses an empty digest, and keeps the round trip through
  `epoch_escrow_child`.

### 11.2 Calls made while building

- **One candidate source instead of three, and no "active or child open"
  guard.** Falsification at `5ec7506f` showed that sources 1 and 2 and the
  guard, in the pre-check and in the transition, survive deletion: no test
  fails. They are implied:
  - an admission opens its epoch's escrow child in the same transition that
    owes the creation;
  - only `settle_epoch_end` returns an epoch's child. The other
    `return_child` callers take a run's own settlement and a refused
    generation of the task's own assignment;
  - so the open epoch children are exactly the epoch ends still owed.
  The guard could never fire either: `initiate` runs the transition once
  (`FnOnce`) on the record the pre-check read and persists with a revision
  check. A conflict fails the write, and the next pass re-derives from a
  fresh load. The step lost the pre-drive read, `outstanding_epoch_creations`
  and `epoch_end_owed`, and its behaviour is unchanged. Every check left is
  caught (11.3, round 2).
  Cost if wrong: a refused epoch whose child some other path closed while its
  occurrence stays active would not be found. No such path exists today.
- **The round trip stays, uncaught.** Under today's id formats it always
  holds once the strip succeeds, so no test can fail without it. It keeps a
  later change to either format from settling an epoch through a child that
  isn't its own, as 5.3 asked. Cost if wrong: one redundant comparison per
  open child per settle pass.
- **Per-candidate isolation and a history cap** (Task 2):
  - each refusal settles on its own scratch clone;
  - a failing one is skipped with a code-only warning;
  - the transition fails only when nothing settled;
  - the step stops before a settlement that would take the transition past
    `AGENT_TASK_MAX_HISTORY_PER_TRANSITION` (35), and the next pass settles
    the rest.
  Cost if wrong: a refusal whose settlement errors forever fails every settle
  pass of that root, visibly, as other steps' errors do.
- **The codes, not a count**: the transition returns the codes it settled,
  and the step returns `(settled, re-wakes parked)`.
- **The crash test is an exhaustive sweep** over every write of the pass
  (`AfterWrite`, `BeforeWrite`, `ConflictBeforeWrite`). An `AfterWrite` at
  the step's own write loses its metric count, the commit-then-error loss
  #225 accepted. Cost if wrong: the `refused` counter undercounts by one per
  such store failure.
- **Test-shape calls:**
  - the adopt negatives are created by command, since the state's task field
    is private;
  - the Parallel worlds bound each epoch to one loop iteration, because an
    epoch budget's unbounded dimension takes all the root has left;
  - the probe world delivers the second wake before the crashed pass;
  - the one-write check is relative to a one-refusal world.
- **Two tests the plan didn't name**, each pinning a branch no planned test
  reached:
  - `more_refusals_than_one_write_may_record_settle_across_passes`: 40
    refusals, held open by hand releases since the controller keeps at most
    eight active, settle across passes, within the history cap.
  - `an_ended_root_takes_a_refusal_as_a_settlement_alone`: a root a person
    ended while its creation was undelivered.
- **The design's "ended goal" test is a retiring root.** A retired goal
  requests the root's cancellation, which waits for the ledger to close, so
  the root is not yet terminal when the refusal settles, and the streak is
  counted as an epoch result's would be. The ended branch, with no streak,
  is the person-submitted root above.
- **Section 7's "root's own run with an epoch-form child" has no dedicated
  test.**
  Such a child is skipped by the presence check on the creation's settled
  result. Break 13 below shows that check is pinned by eight tests.

### 11.3 Falsification

Each break was applied to `src/task.rs` and run against
`--test refused_epoch_creation --test wake_wait_segments --lib`, then
restored. Round 1 ran on `5ec7506f`, round 2 on the final code.

| Break | Round 1 | Round 2 |
|---|---|---|
| 1 drop the step | 14 | 15 |
| 2a/2b/2c drop one adopt comparison | 1 each | 1 each |
| 3 settle an accepted result | 12 | 12 |
| 4 skip the escrow return | 13 | 14 |
| 5 drop source 1 (refused by this drive) | **0** | removed |
| 5b drop source 2 (refused earlier, still active) | **0** | removed |
| 5 drop the escrow-child source (source 3) | 1 | 15 |
| 7 drop the child-id round trip | **0** | **0** (kept, 11.2) |
| 8 drop the guard, both layers | **0** | removed |
| 8b drop the guard in the transition | **0** | removed |
| 9 skip the second `park_owed_rewakes` | 3 | 3 |
| 10 count `Cancelled` | 10 | 10 |
| 11 skip the pre-check | 2 | 2 |
| 12 drop the history cap | — | 1 |
| 13 count an unsettled creation as refused | — | 8 |
| 14 skip a terminal root | — | 1 |

### 11.4 Tests that passed on arrival

They guard Task 2's code, and each was falsified:
- `a_running_epoch_released_by_hand_keeps_its_budget`;
- `an_ended_goal_returns_the_budget_and_promotes_nothing`;
- `a_cancelling_root_admits_nothing_and_then_finalizes`;
- `two_refusals_settle_in_one_write`;
- `refusals_escalate_into_suspension`;
- `a_refusal_that_escalates_at_once_parks_no_rewake`;
- `the_sharded_actor_settles_a_refused_creation`;
- `an_ended_root_takes_a_refusal_as_a_settlement_alone` (break 14).

The healthy-root and accepted-creation tests passed before Task 2, as the
plan expected.

### 11.5 Final review

A fresh reviewer read the whole branch (`d8177947..23ca9a6d`). Verdict: with
fixes. No critical findings, one important finding, five minor.

- **Fixed: the step didn't count the goal transitions its write commits.** An
  escalation into suspension went uncounted on `rakka.agent.goal.lifecycle`,
  and so did a governed contract's `admission-suspended` park on
  `rakka.agent.goal.status`. The epoch-result path counts both. The step now
  reads both statuses before its write and records them after it commits.
  - Tests: `a_refusal_that_suspends_the_goal_counts_the_suspension` and
    `a_refusal_that_suspends_a_governed_goal_counts_its_status_change`.
  - A failed outcome never trips stagnation, and its backoff never promotes,
    so the other two counts on that path don't apply.
- **Deferred minors:**
  - Work the step makes possible waits for the next pass. That covers
    flushing the entry, finalizing a cancelling root, and an expiry's
    cancellation marker.
  - The 35-entry cap ignores history already pending. The 64-entry soft
    capacity can be passed mid-pass.
  - The adopt check requires only the wake to be bound, not the goal.
  - Three rustdoc comments don't mention `refused`.
  - Three section 7 tests are missing:
    - Parallel with one epoch running and one refused (a probe showed it
      behaves correctly);
    - the backoff after a hand release;
    - the root unchanged after an adopt, checked end to end.
