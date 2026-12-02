# A settlement that shrinks the root is checked against the full bound (issue #248)

## 1. Why

A continuous goal's root settles each epoch's result with a bounds check that
keeps 6 KiB of growth headroom in reserve. A goal decision is allowed to spend
that reserve. A decision that takes the root's record past the reserve line
while an epoch is out strands that epoch:
- its genuine result is refused `task-state-too-large`, and the refusal is
  final;
- the goal's slot and the epoch's budget stay held for good;
- a hand release is refused for the same reason, and a cancel never finishes,
  because it waits for the escrow to close.

Issue #248 has the probe: a `CriteriaSatisfied` decision with a 21,000-byte
evidence `uri` on the fixture's governed root.

The reserve exists so that growth after admission is never refused. Here the
transition that would *shrink* the record is the one refused.

## 2. What exists (main `8675314e`)

All references are to `crates/rakka-agent/src/task.rs` unless named.

- **Two bounds.** `AGENT_TASK_MATERIALIZED_MAX_BYTES` is 32 KiB.
  `AGENT_TASK_STATE_GROWTH_RESERVE_BYTES` is 6 KiB. Its doc says creation and
  dependency declarations enforce the bound minus the reserve, so that "a
  task the entity admits can never later be refused" for the growth that
  follows. `check_bounds(reserve)` (`:4305`) measures the task record
  (`materialized_size_bytes`), not the journal or pending history.
- **Who checks what.**
  - With the reserve: `create_task`, `declare_dependency`, `admit_wake`
    (`:8727`), `complete_wake_occurrence` (`:8805`),
    `update_continuous_schedule`, `resume_continuous_goal`, `activate_goal`,
    `revise_goal_criteria`, `resume_goal`, `apply_dependency_registration`,
    and the non-ended half of `settle_epoch_end` (`:8035`).
  - With the full bound (`0`): the ended half of `settle_epoch_end`
    (`:7901`), `apply_goal_decision` (`:9691`), `decide_assignment`,
    `accept_result_core`, `record_handoff`, `record_team_claim`.
  - With a variable reserve: `apply_conversation_terminal` (`:11583`), outside
    the wake path.
- **`settle_epoch_end`** (`:7852`) is the body that settles an epoch's end. An
  epoch's result (`apply_epoch_result`, `:8223`) and a refused creation
  (#246's step, `settle_refused_epoch_creations`, `:14629`) both run through
  it. On a root that hasn't ended, it:
  - settles and returns the epoch's escrow child;
  - accounts the outcome (streak, backoff, escalation, stagnation);
  - releases the wake, promoting a parked occurrence when the gate and the
    ledger allow (`release_within`, `:8012`; or `promote_admittable_within`,
    `:8026`, when the wake was already released by hand), and owes the
    promoted epoch's creation (`:8033`);
  - checks the reserve (`:8035`);
  - then projects a lifecycle flip onto the goal (`project_gate_onto_goal`,
    `:8040`) and applies a stagnation action (`apply_goal_stagnation`,
    `:8047`). Both can still add to the goal state, after the check.
- **`complete_wake_occurrence`** (`:8760`), the hand release, releases the
  wake (promoting through `release_within`, or `release_ended` when the epoch
  definition is human-owned), owes the promoted creation, then checks the
  reserve. It frees the place, not the budget.
- **`admit_wake`** (`:8637`) promotes the oldest admittable parked occurrence,
  dispositions the fresh delivery, owes a creation for each admission, then
  checks the reserve whatever was admitted. After the check it still runs
  `project_gate_onto_goal` and `settle_epoch_ledger_gate`.
  - **Parking grows the record.** A coalesced, deferred, backed-off or
    suspended disposition pushes a binding onto the controller's pending
    list (`park_binding`, `wake.rs:3167`).
  - **A delivery that adds nothing still fails on a root over the line.** A
    delivery to a retired gate adds nothing, and is still refused there. The
    wake scanner reports it `Rejected`, keeps the entry pending, and holds
    back the task's later entries (`wake_scanner.rs`, `AgentWakeScanOutcome`).
- **`release_ended`** (`wake.rs:3047`) releases an active occurrence and
  promotes nothing. Ended goals use it, and so do live goals whose epoch
  definition is human-owned (#238).
- **A refused epoch result is final and remembered.**
  - `AgentTaskParticipant::check_settle` (`:11960`) has no `EpochResult` arm,
    so the epoch never re-sends.
  - The root records the refusal in its journal's `applied` log
    (`choreography.rs`, `accept_unboxed`), so a re-delivery is answered from
    the journal without a transition.
  - The `applied` log keeps the last `AGENT_EXCHANGE_LOG_CAPACITY` (64)
    entries. It keeps the result (status and code), not the payload, so the
    root does not know what a refused epoch spent.
  - Only exchanges the root receives move that log (`record_applied` has one
    caller, `choreography.rs:2261`). Commands, wake deliveries among them,
    are deduplicated separately, in `applied_operations`.
  - `applied_result(op, kind)` (`choreography.rs:1676`) reads it, and
    `epoch_result_operation_id(tenant, goal, wake)` (`wake.rs:365`) derives an
    epoch result's operation id.
- **#246's step** finds open epoch escrow children
  (`epoch_wake_for_escrow_child`, `:8077`). It settles each one whose creation
  the settled log holds as refused through `settle_epoch_end`. The rest is its
  shape:
  - one write for all;
  - each candidate on its own scratch copy;
  - at most 35 history entries per write;
  - metric and warning after the commit;
  - lifecycle and goal-status counts;
  - a second `park_owed_rewakes`.

## 3. The owner's decisions (2026-12-01)

1. **Option (a) of #248.** A settlement that doesn't grow the record checks
   the full bound. The reserve stays only for a promotion. A promotion that
   doesn't fit is dropped, the settlement goes through, and the occurrence
   stays parked.
2. **Option 1 for roots stranded before the fix.** A settle-pass repair,
   assuming the worst:
   - it finds an open epoch escrow child whose result the root's journal
     holds as refused `task-state-too-large`;
   - it settles it as cancelled, so nothing counts toward the failure
     streak;
   - it charges the child's whole allocation as spent.

## 4. Goals, non-goals, anti-goals

**Goals:**
- An epoch's result, a refused creation's settlement and a hand release are
  never refused for size on a root whose record is within the full bound.
- A promotion that doesn't fit under the reserve doesn't block the settlement
  that frees the place.
- A wake delivery that adds no occurrence is not refused for size on a root
  within the full bound.
- Roots stranded before the fix recover on a settle pass, while the refusal
  is among the last 64 exchanges the root received.

**Non-goals:**
- **Admission and parking keep the reserve.** An admission, promotion or
  park that doesn't fit is still refused, as today. That includes a fresh
  delivery whose admission or park doesn't fit: it is `Rejected` and retried
  by the scanner.
- **Decisions are not narrowed.** `apply_goal_decision` keeps checking the
  full bound, and the decision door is not changed (#248's option c).
- **The other zero-reserve transitions** (`decide_assignment`,
  `accept_result_core`, `record_handoff`, `record_team_claim`) are not
  traced or changed.
- **Exact accounting for stranded roots.** The root doesn't know what the
  epoch spent. Option 2 of the owner's choice (the epoch re-sends) is not
  built.

**Anti-goals:**
- **A record past 32 KiB.** Every changed site still checks the full bound,
  after all growth.
- **Admitting an epoch into the reserve.** Every admission and promotion
  still checks the reserve.
- **A repair that settles an epoch that ran and reported normally.** Only a
  refusal with the exact code `task-state-too-large` qualifies.
- **A settle pass that fails every time on a root it can't repair** (the cost
  #246's review noted). See 5.5.

## 5. The design

### 5.1 The rule

The reserve guards the growth of the wake controller, and nothing else in
the wake path. A transition in the wake path checks:
- the reserve, when it added an occurrence to the controller, whether by
  admitting, promoting or parking one;
- the full bound otherwise.

The check runs after everything the transition adds to the task record.

What "added" means at each site:
- `settle_epoch_end` and `complete_wake_occurrence`: the release promoted,
  `admitted_next.is_some()`;
- `admit_wake`: anything was admitted (`admitted_wakes` is not empty), or the
  controller holds more occurrences than before the transition (a park). A
  coalesce that replaces a parked binding adds none.

### 5.2 `settle_epoch_end`

- **The check moves to the end of the non-ended branch,** after
  `project_gate_onto_goal`, `apply_goal_stagnation` and
  `settle_epoch_ledger_gate`, so that it sees everything the settlement adds.
- **It checks the reserve when an occurrence was promoted, and the full bound
  otherwise.**
- **A promotion that doesn't fit is dropped.** The settlement starts again
  from the record it was given, with promotion off: `release_ended` in place
  of `release_within`, and no `promote_admittable_within`. It then checks the
  full bound. The rest of the settlement doesn't change: the escrow, the
  outcome, the stagnation action and the history entry.
  - It restarts from a copy rather than undoing the promotion, because
    `promote_admittable_within` also charges the goal's window
    (`wake.rs:3014`).
- **The parked occurrence stays parked.** It is retried at the next release,
  re-wake or delivery, as an occurrence the ledger couldn't fund is today
  (#179).
- **The ended branch is unchanged.** It already checks the full bound.
- **A refused creation's settlement (#246) gets the same treatment,** because
  it runs through this body.

### 5.3 `complete_wake_occurrence`

The same rule:
- the reserve when it promoted, the full bound otherwise;
- a promotion that doesn't fit is dropped, and the hand release goes through
  with `release_ended`;
- the check moves after `project_gate_onto_goal`.

### 5.4 `admit_wake`

- **The reserve applies when the transition added an occurrence:** a
  promoted parked occurrence, the fresh delivery admitted, or the fresh
  delivery parked (coalesced into a new pending slot, deferred, backed off,
  or parked behind a suspension).
- **A delivery that adds nothing** (skipped, a duplicate, fenced, a coalesce
  that replaces a parked binding, or barred by a retired or cancelling gate)
  checks the full bound. It is recorded on a root within the full bound, and
  the scanner marks its entry terminal.
- **Parking keeps the reserve,** as today. If parking used the full bound,
  parked bindings could fill the reserve on a live root. Every later
  delivery would then be refused, because its pre-admission promotion
  wouldn't fit. An operator's resume would be refused too
  (`resume_continuous_goal` promotes and keeps the reserve), and nothing in
  the wake path would free the space.
- **An admission or park that doesn't fit is still refused,** as today
  (non-goal). The design doesn't drop the admission and park the delivery
  instead, because that changes a door's answer. Only a settlement falls
  back.
- **The check moves after `project_gate_onto_goal` and
  `settle_epoch_ledger_gate`** (5.1).
- **A delivery that adds no occurrence still grows the record a little,**
  and that is why it is safe to check it against the full bound:
  - it records its wake id in the controller's recent-delivery list
    (`note_seen`, `wake.rs:3243`), and a scheduled delivery may set the
    due-time watermark once;
  - that list holds at most `AGENT_WAKE_RECENT_CAPACITY` (16) ids and drops
    the oldest. Every delivery the controller consumes fills it, admissions
    included, so it reaches its full size within a goal's first 16
    deliveries, whatever they are;
  - so a delivery that adds no occurrence can't take the record past the size
    admissions take it to anyway. The counters grow by digits only.
  - Parked bindings are different: they stay until promoted, and promoting
    needs the reserve.

### 5.5 The repair: a stranded epoch result

A second kind of candidate in #246's settle-pass step. The step becomes "the
epochs whose end a refusal left owed".

**The candidate.**
- An open epoch escrow child, mapped to its wake by
  `epoch_wake_for_escrow_child`.
- The root's journal holds an `applied` `EpochResult` for
  `epoch_result_operation_id(tenant, goal, wake)` that was refused with the
  code `task-state-too-large`.
- Any other code, an accepted result, or no record at all: not a candidate.
- A wake can't be both kinds: a refused creation means no epoch ran.
  Creation is checked first.

**The settlement.** `settle_epoch_end` with:
- outcome `Cancelled`, which neither resets nor grows the streak;
- consumption equal to the child's whole allocation: each bounded dimension
  at its allocated amount, an unbounded dimension at 0 (my call; an
  unbounded grant has no amount to charge);
- no digest;
- the history detail `result-refused <wake> task-state-too-large`, under
  `epoch-settled`.

As with every settlement:
- the place is released if it's still active;
- the escrow child is settled and returned;
- a cancelling root admits nothing;
- an ended root takes the settlement alone.

**Under the fixed check it fits.** The settlement takes an occurrence and an
escrow child off the record and adds no digest, and a promotion that doesn't
fit is dropped. So a root within the full bound can always take it.

A candidate whose settlement fails for another reason follows #246's
isolation:
- it is skipped with a warning carrying the code only;
- the transition fails only when nothing settled.

A root that can't settle its only candidate therefore fails its settle passes
until the next pass that can. That is the same cost #246 accepted.

**Reports.**
- One `rakka.agent.epochs{outcome="stranded"}` per settlement (my call for
  the label), counted after the write commits.
- A warning with the code only.
- The lifecycle and goal-status transitions the write makes are counted, as
  for #246's refusals.

**The window.** The repair holds while the refusal is among the last 64
exchanges the root received. Commands and wake deliveries don't move that
window; later epoch results, goal evaluations and other received exchanges
do. A decided root receives few. A refusal older than that stays stranded.
Under the fixed check, a hand release then frees the place, and the budget
stays reserved.

**On a live goal, the worst-case charge can run the goal's exhaustion
policy.** If the charge leaves the ledger short with an occurrence waiting,
`settle_epoch_ledger_gate` (`:9279`) applies the policy (park, escalate or
terminate) in the same settlement, as it would had the epoch spent its whole
allocation. On a decided goal, which is #248's case, it doesn't: exhaustion
is asked only of an Active or Waiting goal.

**After the fix,** a new `task-state-too-large` refusal of an epoch result can
only come from a record already past the full bound, which no checked
transition leaves. The repair then settles it on the next pass.

### 5.6 What a deployment sees

- **A root a decision took over the line,** with an epoch out:
  - the epoch's result is accepted;
  - the place frees and the budget comes back;
  - a cancel finishes;
  - wake deliveries are answered, and the scanner marks their entries.
- **A root stranded before the fix** is repaired on its next settle pass:
  - the epoch is settled as cancelled, with its whole allocation charged;
  - an `epoch-settled` entry records `result-refused <wake> task-state-too-large`;
  - `rakka.agent.epochs{outcome="stranded"}` counts it.
- **A delegated root's upward report** after a repair overstates its
  consumption by at most that epoch's allocation. This is the "assume the
  worst" cost the owner chose.
- **A live goal repaired this way** may be parked, escalated or terminated by
  its exhaustion policy, if the charge leaves its ledger short (5.5).

### 5.7 Mixed builds and rollback

- **No durable field, status, history kind, error code, decision kind or
  schema version is added.** `rakka.agent.epochs` gains the outcome
  `stranded`.
- **A newer root accepts results an older root refused.** Nothing in the
  exchange changes.
- **A newer root and an older root at one scope** (a rolling upgrade): an
  older build refuses where a newer one accepts. A refusal the older build
  records is repaired by the newer one later, with the worst-case charge.
- **Rollback:** the records carry nothing new. An older build refuses a
  shrinking settlement on a root over the line again, and stops emitting
  `stranded`.

### 5.8 Known properties, not changed here

- A goal decision can still take a root over the line. The root then admits
  nothing: its gate is retired by the decision anyway.
- An admission or park that doesn't fit is a scanner `Rejected`, retried
  every pass and holding back the task's later entries, as today.

## 6. Approaches considered

From #248:
- **(a) Settlements that don't grow check the full bound** (chosen). It
  matches the ended branch and the reserve's stated purpose.
- **(b) Refuse growth, not size.** It is more general. But a settlement
  that grows a little (a digest, a goal park) on a record over the line would
  still be refused.
- **(c) Keep the decision inside the reserve while an epoch is out.** It is
  narrower. It moves the failure to the decision, and roots over the line
  for other reasons stay stuck.

For stranded roots:
- **1. Repair, assuming the worst** (chosen).
- **2. The epoch re-sends** under a new operation id. The accounting is exact,
  but it needs a repair on the epoch side and a second id the root accepts.
- **3. No repair.**

## 7. Proof

Integration tests, in a new `crates/rakka-agent/tests/stranded_epoch_result.rs`
unless noted. Each fails first, then passes. The world is #248's probe:
- the governed continuous root;
- an admitted wake;
- a `CriteriaSatisfied` decision whose evidence `uri` takes the record past
  26,624 bytes and stays under 32 KiB.

- **The result is accepted over the line.** The epoch's completed result is
  accepted. The place frees, the escrow child is gone, and the root's
  consumption counts what the epoch reported.
- **A cancel finishes.** Cancel, then deliver the result, then settle: the
  root ends `Cancelled`.
- **A hand release over the line applies.**
- **A refused creation over the line settles** (#246's step): no settle-pass
  error, and the child is returned.
- **A wake delivery over the line is answered.** A delivery to the decided
  root is dispositioned without error, and the scanner marks its entry
  terminal.
- **A promotion that doesn't fit is dropped, on a hand release.**
  - A promoting hand release keeps the released epoch's escrow child and
    opens the promoted one's, so it grows by about an escrow child less a
    binding.
  - A live root padded into that window (the builder searches the padding,
    as #248's probe did) releases by hand with an occurrence parked.
  - The place frees, the occurrence stays parked, and no creation is owed.
- **A promotion that doesn't fit is dropped, on an epoch result.**
  - A settlement that promotes after releasing the active occurrence shrinks
    the record. So on a root the wake path keeps within the line, it can't
    fail to fit.
  - It can fail after a hand release (the result then returns the old child
    and promotes into the free place), or on a record over the line for
    another reason.
  - The builder reaches it through the hand-release route if a window
    exists there. Otherwise the test edits the stored record to put a live
    root over the line, following the record-editing precedent of
    `forget_operations` (`tests/common/mod.rs:4036`).
  - Either way: the place frees, the occurrence stays parked, no creation is
    owed, and the settlement is recorded.
- **A promotion that fits still promotes** (an existing behaviour, pinned
  here).
- **An admission still keeps the reserve.** A delivery whose admission would
  take the record past the reserve line is refused, as today.
- **A park still keeps the reserve.** A delivery that would park a new
  binding past the reserve line is refused, as today.
- **The repair:**
  - the stranded state can only be built by writing the journal: the fixed
    build never records that refusal, so a crash sweep or the older-build
    recipe can't produce it.
    - Load the root's record, call
      `exchange_journal_mut().record_applied(op, EpochResult,
      AgentExchangeResult::rejected("task-state-too-large", …))`, then
      `compare_and_set`.
    - The precedent is `forget_operations` (`tests/common/mod.rs:4036`).
      The trait method and the constructor are public;
  - on the next settle pass the child is returned, charged its whole
    allocation;
  - the place is released and the streak is unchanged;
  - one `result-refused` history entry and one `stranded` count;
  - a further pass writes nothing.
- **The repair skips what it must:**
  - **a result refused with another code:** a forged envelope under the
    derived operation id is refused `task-epoch-forged` and stored, for
    real;
  - **an accepted result with the child still open:** reached only by
    writing the journal, since an accepted result always returns the child;
  - **an open child with no applied result:** an ordinary running epoch.
- **The repair on an ended root** takes the settlement alone: a person
  submits the root's result, as in #246's ended-root test, plus the journal
  write.
- **The repair on a live goal whose ledger the charge leaves short** applies
  the exhaustion policy, if the builder finds a reachable world for it.
  Otherwise the property is documented and recorded in section 10 as
  untested.
- **No write on a healthy root:** the settle pass leaves the revision
  unchanged.
- **The sharded actor** settles a stranded result, so the step runs in the
  actor's settle pass.

Falsification, recorded in section 10:
- keep the reserve in each changed site (settlement, hand release, wake
  delivery);
- use the full bound for a park;
- move the check back before the goal projections. This may survive: when a
  settlement promotes, nothing after today's check adds bytes, except
  `settle_epoch_ledger_gate` under `Parallel` overlap with a permanent ledger
  shortfall. When it doesn't promote, the release frees more than any
  projection adds. If no test reaches that window, the survival is recorded
  with this reasoning;
- drop the promotion fallback, in each of the two sites;
- drop the repair kind;
- accept any refusal code;
- charge zero instead of the allocation;
- count the outcome as `Failed`.

## 8. Docs

- **`docs/rakka-agents.md`:** the continuous-goal section states the bound
  rule, and the refused-creation passage gains the stranded-result repair
  and its window.
- **`docs/rakka-agent-observability-catalogue.md`:** `rakka.agent.epochs`
  gains `stranded`, and the `result-refused` detail is documented. Align the
  `METRIC_AGENT_EPOCHS` rustdoc and the catalogue-as-data description with
  it. This also closes #247's deferred minor about `refused`.
- **`docs/rakka-compatibility.md`:** an #248 entry covering what is new, what
  a deployment sees, mixed builds and rollback.
- **`CHANGELOG.md`:** under Unreleased, Fixed.
- **The reserve's own doc** (`AGENT_TASK_STATE_GROWTH_RESERVE_BYTES`) says
  that it guards admissions, and that settlements check the full bound.

## 9. Left to the builder

- How the promotion fallback restarts. Two clones of the record, or a
  `promotes` flag threaded through, as long as nothing half-applied commits.
- Whether the repair shares #246's candidate type and transition (an enum of
  kinds) or runs beside it in the same step. Either way it is one write per
  pass for all candidates, with the history cap and per-candidate isolation
  kept.
- How to compute the allocation-as-consumption.
- How `admit_wake` tells a park from a delivery that adds nothing, within
  the meaning in 5.1.

## 10. Calls made in the design (the owner's to reverse)

- **Wake deliveries that add nothing check the full bound (5.4).** I raised
  it with the owner before the choice. The builder check narrowed it: a
  delivery that parks keeps the reserve, because parked bindings could
  otherwise fill the reserve and wedge a live root. Cost if wrong: a decided
  root over the line keeps rejecting deliveries.
- **An admission or park that doesn't fit is still refused, not dropped
  (5.4).** Cost if wrong: a live root near the line retries a rejected
  delivery each scan, as today.
- **The check moves after the goal projections (5.2, 5.3, 5.4).** Cost if
  wrong: none found. It makes the check see the whole transition, though no
  reachable test may tell the two places apart.
- **The worst-case charge may run a live goal's exhaustion policy (5.5).**
  It follows from "assume the worst". Cost if wrong: a live goal repaired
  this way is parked, escalated or terminated where the epoch had in fact
  spent less.
- **An unbounded dimension is charged 0 by the repair (5.5).** Cost if wrong:
  a delegated root's report understates that dimension for a repaired epoch.
- **The metric label is `stranded`, and the history detail is
  `result-refused <wake> task-state-too-large` (5.5).** Cost if wrong:
  dashboards key on a name the owner would have spelled differently.
- **The repair matches the exact code `task-state-too-large` only (5.5).**
  Cost if wrong: an epoch stranded by another refusal stays stranded.

## 11. As built

Built natively from the plan (`docs/superpowers/plans/2026-12-01-stranded-epoch-result.md`),
five tasks. The tests are in `crates/rakka-agent/tests/stranded_epoch_result.rs`
(22 tests); #246's `refused_epoch_creation.rs` (24 tests) passes unchanged
against the renamed step.

**The shape.**
- `settle_epoch_end` keeps its signature. An ended root takes the settlement
  alone, checked against the full bound as before. A live root runs
  `settle_live_epoch_end` through `apply_with_promotion_fallback`: the
  settlement is applied to a clone with promotion allowed, and checked against
  the bound less the reserve when it promoted, the full bound otherwise. When a
  promotion does not fit, the settlement is applied again to the record with
  promotion off and checked against the full bound. Nothing half-applied
  commits (9, first point: two applications, not a threaded flag).
- `complete_wake_occurrence` wraps `release_wake_occurrence` the same way.
- `admit_wake` measures the controller's pending list around
  `admit_within`: the reserve applies when anything was admitted or the list
  grew (a park). After the final review (below), that reserve check stays
  where it was, right after the controller step and before the goal
  projections, and a full-bound check after `settle_epoch_ledger_gate`
  covers the whole delivery.
- The repair shares #246's step (9, second point): `RefusedEpochCreation`
  became `OwedEpochEnd` with an `OwedEpochEndCause` of `CreationRefused` or
  `ResultRefused { charge }`, found by `owed_epoch_ends` and settled by
  `settle_owed_epoch_ends_in`. One write per pass for both kinds, with #246's
  history cap and per-candidate isolation. The code literal is the new
  private `TASK_STATE_TOO_LARGE_CODE`, which `AgentTaskError::code` uses too.
- `allocation_as_charge` charges each conserved dimension its allocated
  amount and an unbounded one 0 (9, third point).

**Measured deltas.** The promotion-drop tests pad the root so the promoting
transition lands 64 bytes past the reserve line, using the size change
measured across the same transition in a twin fixture:
- an epoch's result that promotes, on the plain root: −194 bytes. The
  settlement shrinks the record even as it promotes, and is still held to the
  reserve, because it added an occurrence;
- a hand release that promotes, on the unbounded human-owned root: +102
  bytes. A hand release frees the place but keeps the epoch's escrow child,
  so the promoted epoch's child is added on top.

**Falsifications.** Each was applied alone, the file run, and the source
restored.
- Task 1: the reserve for every settlement fails
  `an_epoch_result_over_the_line_is_accepted`,
  `a_cancel_of_the_decided_root_finishes_once_the_result_is_taken` and
  `a_refused_creation_over_the_line_settles`. Dropping the fallback (the
  promoting attempt's error returned) fails
  `an_epoch_result_whose_promotion_does_not_fit_frees_the_place`.
- Task 2: the reserve check restored in the hand release fails
  `a_hand_release_over_the_line_applies` and
  `a_hand_release_whose_promotion_does_not_fit_frees_the_place`. A wrapper that
  always keeps the promotion fails the second.
- Task 3: the full bound for a park fails
  `a_park_past_the_reserve_line_is_still_refused`. The reserve whatever was
  added fails `a_wake_delivery_to_the_decided_root_is_marked_terminal` and
  `a_coalesce_that_replaces_a_parked_occurrence_over_the_line_is_answered`.
- Task 4: dropping the `ResultRefused` source fails the seven repair tests.
  Accepting any rejection code fails
  `a_result_refused_for_another_reason_is_not_repaired`. Charging zero, and
  settling as `Failed`, each fail
  `a_stranded_result_is_settled_as_cancelled_with_its_allocation_charged` and
  `a_live_goal_whose_ledger_the_charge_spends_applies_its_exhaustion_policy`.
- **Two mutations survive, as recorded.**
  - Checking `ResultRefused` before `CreationRefused` (22/22 pass). On a root
    this build wrote, the two refusals cannot both hold for one wake: a
    refused creation means no epoch ran. The final review found a cross-build
    case where they can (deferred minor M2, below).
  - The check's position (Task 5): moving the check back before the goal
    projections, in both the settlement and the hand release, with the
    fallback triggered by that earlier error. The file (22), #246's suite
    (24), the wake-gate suite (16) and the whole crate (2,247 passed, 0
    failed) all pass. As 10 predicted, no reachable test tells the two places
    apart: what runs after the old place (a lifecycle history entry with its
    goal projection, a stagnation action, the ledger gate's exhaustion) adds
    a few bounded bytes, and no fixture lands a record within those bytes of
    its bound at that point. The check stays at the end of the settlement
    and the hand release, so that it sees the whole transition. This
    falsification never moved `admit_wake`'s check, and the final review
    found that its position matters there (I1, below). A first attempt that moved only the settlement's check
    failed `a_hand_release_whose_promotion_does_not_fit_frees_the_place`, but
    only because the changed wrapper also removed the hand release's one
    check; it was not a verdict on the position.

**Rulings made while building** (each in the execution ledger).
- The plan's "the decided root ends once the result is taken" assumed a
  decided root ends by itself. It stays `WaitingForInput`: a goal decision
  retires the gate but does not end the root. The test follows 7 instead: a
  cancel, then the result, then a settle pass end it `Cancelled`. It fails
  without the fix.
- The default root's ledger funds one epoch while another holds its budget
  (#179), and a hand-released epoch keeps its budget, so a hand release there
  never promotes. The hand-release promotion tests use the unbounded
  human-owned root of the #198 tests.
- A command's own settle pass delivers the creation it owes, so
  `owes_a_creation` is false after any command. The command-path tests prove
  a promotion by the promoted epoch's open escrow child, and its absence by no
  child and no epoch at that wake's scope.
- The coalesce test's third occurrence is due at 130,000, not 4,005: the
  parked occurrence is due at 65,000, so 4,005 is under the scheduled
  watermark and answers `Duplicate`.
- The stranded state is built by writing the root's journal directly
  (`exchange_journal_mut().record_applied` and a compare-and-set, the
  `forget_operations` precedent), with the payload an older build's `refuse`
  recorded: the fixed build never records that refusal.
- The sharded actor test strands the record before the entity first loads it,
  then sends it a wake delivery, so the actor's own settle pass does the
  repair with no second writer behind a cached entity.

**The exhaustion caveat is reachable.** On the governed root
(`task_definition`'s ceilings), one epoch's allocation takes the goal's whole
loop-iteration budget. Charging it in full leaves the ledger short with the
next occurrence waiting, and the goal's exhaustion policy moves the goal in
the same settlement. Charging zero, or settling as `Failed` (whose backoff
holds the waiting occurrence), leaves the goal where it was.

**Pre-existing, not changed here.** A settle-pass step's error inside
`initiate_observing_wait` is reported as `exchange-payload-encoding`, with the
original message: before the fix, a refused creation's settlement over the
line surfaced that way. Under the fixed check it no longer arises on this
path. It is a candidate minor, not filed.

**Final review** (fresh reviewer on the whole branch; verdict "with fixes").

- **I1, fixed: `admit_wake` held the goal's exhaustion growth to the
  reserve.** Moving its check after `settle_epoch_ledger_gate` made the park
  or termination a spent goal's exhaustion policy records count against the
  reserve line, which is the growth that reserve exists for. A delivery
  deferred on a spent ledger, on a record where the parked occurrence fits
  under the line but the exhaustion's record does not, was refused
  `task-state-too-large` on every scan, and the goal never parked or
  terminated: a regression from main, which checked before the projections.
  Fixed by splitting the check: the reserve, for an added occurrence, where
  main checked it; the full bound after everything.
  - Tests:
    `a_spent_goal_near_the_line_still_parks_at_the_occurrence_it_cannot_pay_for`
    and `a_spent_goal_near_the_line_still_terminates_at_the_occurrence_it_cannot_pay_for`,
    padded so that the parked occurrence fits and the exhaustion takes the
    record 16 bytes past the line. Both failed `Rejected` before the fix.
  - Falsified: the reserve back at the end fails both; dropping the early
    reserve check fails `a_park_past_the_reserve_line_is_still_refused` and
    `an_admission_past_the_reserve_line_is_still_refused`. Dropping the
    trailing full-bound check survives: no fixture lands a delivery's
    projections past 32 KiB. It stays as the bound's guarantee.
  - The settlement and the hand release keep their one check at the end.
    There a promotion that does not fit with the goal's growth is dropped by
    the fallback, and the settlement still applies, so nothing wedges.
- **M3, re-graded and fixed: the docs said every other wake-path transition
  checks the full bound.** A schedule update, a resume, an activation and a
  criteria revision keep the reserve. The docs now name the four transitions
  that changed.
- **Deferred minors** (not fixed, listed for the owner):
  - M1: the repair step does not count a promotion it makes as `admitted`
    (`record_admitted_epochs` is not called there, as in #246's step).
  - M2: on a root stranded across builds older than #246 and #248, one wake
    can hold both a refused re-driven creation and a size-refused result;
    creation-first then settles it as a failed epoch charged nothing, where
    result-first would assume the worst.
  - M4: the docs do not say what a live root still past the line after a
    dropped promotion meets: a later delivery whose promotion fires is
    refused, and nothing in the wake path shrinks the record.
  - M5: `a_cancelling_root_with_a_stranded_result_finalizes` ignores the
    cancel command's result, and the combined-settlement test does not count
    its writes.
