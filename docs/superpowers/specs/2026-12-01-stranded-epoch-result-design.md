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
  checks the reserve whatever was admitted. A delivery to a retired gate
  admits nothing and still fails the check on a root over the line. The wake
  scanner reports it `Rejected`, keeps the entry pending, and holds back the
  task's later entries (`wake_scanner.rs`, `AgentWakeScanOutcome`).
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
- A wake delivery that admits nothing is not refused for size on a root
  within the full bound.
- Roots stranded before the fix recover on a settle pass, while the refusal
  is among the root's last 64 applied exchanges.

**Non-goals:**
- **Admission keeps the reserve.** An admission or promotion that doesn't
  fit is still refused, as today. That includes a fresh delivery whose
  admission doesn't fit: it is `Rejected` and retried by the scanner.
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

The reserve guards the admission of an epoch, and nothing else in the wake
path. A transition in the wake path checks:
- the reserve, when it admitted or promoted an occurrence;
- the full bound otherwise.

The check runs after everything the transition adds to the task record.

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

- **The reserve applies when the transition admitted anything,** a promoted
  parked occurrence or the fresh delivery. Otherwise it checks the full
  bound.
- **A delivery that admits nothing** (coalesced, skipped, deferred, or barred
  by a retired or cancelling gate) is recorded on a root within the full
  bound, and the scanner marks its entry terminal.
- **An admission that doesn't fit is still refused,** as today (non-goal).
  This is my call. The design doesn't drop the admission and park the
  delivery instead, because that changes a door's answer. Only a settlement
  falls back.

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

**The window.** The repair holds while the refusal is among the root's last
64 applied exchanges. A stranded root does little else, but each wake
delivery and each later exchange it applies moves the window. A refusal
older than that stays stranded. Under the fixed check, a hand release then
frees the place, and the budget stays reserved.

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
- An admission that doesn't fit is a scanner `Rejected`, retried every pass
  and holding back the task's later entries, as today.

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
- **A promotion that doesn't fit is dropped:**
  - on a live root whose record, after the release, has room only under the
    full bound, an epoch result with a parked occurrence frees the place;
  - the occurrence stays parked;
  - no creation is owed;
  - the settlement is recorded.
  - The builder finds the padding that reaches this window, as #248's probe
    did.
- **A promotion that fits still promotes** (an existing behaviour, pinned
  here).
- **An admission still keeps the reserve.** A delivery whose admission would
  take the record past the reserve line is refused, as today.
- **The repair:**
  - the stranded state is built by a test-only route, one of:
    - a crash sweep;
    - writing the refused `applied` entry through the journal's API;
    - the older-build-record recipe used for #246;
  - on the next settle pass the child is returned, charged its whole
    allocation;
  - the place is released and the streak is unchanged;
  - one `result-refused` history entry and one `stranded` count;
  - a further pass writes nothing.
- **The repair skips what it must:**
  - an accepted result;
  - a result refused with any other code (for example `task-epoch-forged`);
  - an open child with no applied result.
- **The repair on an ended root** takes the settlement alone.
- **No write on a healthy root:** the settle pass leaves the revision
  unchanged.
- **The sharded actor** settles a stranded result, so the step runs in the
  actor's settle pass.

Falsification, recorded in section 10:
- keep the reserve in each changed site (settlement, hand release, wake
  delivery);
- move the check back before the goal projections;
- drop the promotion fallback;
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
- How to build the stranded state in tests.
- How to compute the allocation-as-consumption.

## 10. Calls made in the design (the owner's to reverse)

- **Wake deliveries that admit nothing check the full bound (5.4).** I
  raised it with the owner before the choice. It follows the same rule.
  Cost if wrong: a decided root over the line keeps rejecting deliveries.
- **An admission that doesn't fit is still refused, not parked (5.4).** Cost
  if wrong: a live root near the line retries a rejected delivery each scan,
  as today.
- **The check moves after the goal projections (5.2, 5.3).** Cost if wrong:
  none found. It makes the check see the whole transition.
- **An unbounded dimension is charged 0 by the repair (5.5).** Cost if wrong:
  a delegated root's report understates that dimension for a repaired epoch.
- **The metric label is `stranded`, and the history detail is
  `result-refused <wake> task-state-too-large` (5.5).** Cost if wrong:
  dashboards key on a name the owner would have spelled differently.
- **The repair matches the exact code `task-state-too-large` only (5.5).**
  Cost if wrong: an epoch stranded by another refusal stays stranded.
