# Calls that are not the agent's work don't count against its attempts (issue #257, part 2)

Issue #257 asks five things. The owner approved doing them as four pull
requests, in this order (2026-12-11): calls at once (asks 1 and 2, merged as
PR #260), attempts (ask 4, this document), time (ask 3), and the agent's
budgets bound to its tasks (ask 5).

## 1. Why

A run's limit on attempts (`max_effect_attempts`, the `EffectAttempts`
dimension) is one total. Before a call is sent, it reserves its whole allowance
of attempts from that total. Four kinds of call that are not the agent's own
work draw on the same total. Once the agent has used it up, each is refused:

- **A workflow cancel** is recorded `Unaffordable` and never sent or tried
  again. The child isn't told, and goes on calling its tools after a person
  cancelled the parent.
- **A compensation** a person asks for is refused
  `run-redispatch-unaffordable`.
- **A memory promotion or a claim append** is refused
  `run-memory-promotion-unaffordable` or `run-claim-append-unaffordable`. An
  agent allowed 12 attempts that used 10 keeps no memories of the run.

The host leaves `max_effect_attempts` unbound until this lands. Part 4 would
bind it from the agent's envelope, so it needs this first.

**The owner's ruling (2026-12-11): these attempts count against no budget at
all**, not the run's and not its task's or goal's (option B). Each such call is
still bounded by its own `max_attempts` in the effect policies.

Success: none of the four kinds is ever refused, or left unsent, because the
run's attempts are spent; and nothing they spend shows in any budget figure,
at the run or above it.

## 2. What exists (main `35fd812a`)

References are to `crates/rakka-agent/src/` and may shift by a few lines.

- **The ledger.** `AgentRunBudget` (`budget.rs:1165`) holds `consumed`
  (`AgentBudgetConsumption`, with `effect_attempts`) and `reserved_attempts`.
  `check_amount` (`budget.rs:1500`) checks `EffectAttempts` against
  `consumed.effect_attempts + reserved_attempts`. Every other dimension is
  checked against `consumed` alone.
- **Where attempts are reserved, with a check.**
  - A model turn: `reserve_model_turn` (`run.rs:3617`).
  - A tool turn: `reserve_tool_turn` (`run.rs:4715`).
  - A goal evaluation: `reserve_attempts` (`run.rs:7788`), refused
    `run-goal-evaluation-unaffordable`.
  - A compensation: `run.rs:7377`, refused `run-redispatch-unaffordable`. It
    runs after the fence, so it can spend what the calls it cancels held
    (issue #132).
  - A memory promotion: `run.rs:7607`. A claim append: `run.rs:7690`.
  - A workflow cancel: `run.rs:10715`, in `commit_workflow_cancels`. A refusal
    records `AgentWorkflowCancelDisposition::Unaffordable` on the invocation
    cell (`workflow_tool.rs:788`), which is permanent: `record_cancel_disposition`
    keeps the first value, and the pass skips any cell whose `cancel` is set.
  - A new generation after `ConfirmedNotExecuted`, of any kind:
    `apply_indeterminate_resolution` (`run.rs:6577`), refused
    `run-redispatch-unaffordable`.
- **Where a reservation is released.** `settle_effect(reserved, made)`
  (`budget.rs:1420`) releases `reserved` and adds `made` to
  `consumed.effect_attempts`. It runs in exactly three places: a result that
  resolves a call (`run.rs:5824`, `:6084`, guarded by `first_resolution =
  effect.is_outstanding()`), and the fence that cancels an unsent call
  (`loop_runtime.rs:1343`). So, on every path this build takes, a call holds
  its `max_attempts` from the moment it is committed (or a new generation
  begins) while it is `Pending` or `Ready`, and holds nothing once it is
  resolved. A record an earlier build wrote may hold more than that: a fence
  in an earlier build leaked its reservation
  (`docs/rakka-compatibility.md`, "A reservation an earlier binary leaked is
  not released").
- **Who reads the spend.**
  - The settlement a terminal run sends its task: `consumed:
    *run.loop_state.budget().consumption()` (`run.rs:3197`). The task adds it
    to its escrow's consumption (`settle_child`, `budget.rs:952`) and releases
    `allocated − settled` (`return_child`).
  - The struggle signals: `push_budget_signals(run.budget.consumption(), …)`
    (`query.rs:2430`).
  - The goal view's live consumption: the sum of `run_node.budget.consumption()`
    over runs whose settlement is owed (`query.rs:2906`).
  - `AgentRunBudget::unused()` (`budget.rs:1468`): no caller outside tests.
  - The exhaustion a top-up request carries (`run.rs:3161`) holds the figure
    `check_amount` computed.
- **The four kinds** are exactly the ones `exempt_from_wind_down_fence`
  names (`effect.rs:1141`): `CompensationCall`, `WorkflowCancelCall`,
  `MemoryPromotionCall`, `ClaimAppendCall`.
- **The record.** The run's loop state carries the budget. Serde drops a field
  it does not know, so an older build that rewrites a record loses a new
  field (`schema.rs:69-83` explains why `terminal_at` bumped the run-state
  schema for that reason). `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES` (`run.rs:234`)
  is proved with 443 bytes to spare.
- **Telemetry.** No metric counts attempts. Each dispatch segment carries the
  attempt number (`rakka.agent.effect.attempt`, `observability.rs:2366`), and
  each call's `attempts` is on the record and in the snapshot.

## 3. Goals

- **G1.** A compensation, a workflow cancel, a memory promotion and a claim
  append are never refused, and never left unsent, because of the run's
  attempts. That includes a new generation of one after `ConfirmedNotExecuted`.
- **G2.** What those calls reserve and use is left out of every check of the
  agent's own work against `EffectAttempts`, and out of every figure that
  reports the run's spend: its settlement, the struggle signals, the goal
  view.
- **G3.** At no point in an upgrade, a mixed fleet or a rollback does a run
  spend more of its own attempts than its limit.
- **G4.** A workflow cancel an earlier build recorded `Unaffordable` is sent by
  the next pass of this build, if the run still chases that child: it is
  winding down for a cancel, or the child is a straggler of a fan-in
  (`chase_context`, `run.rs:2951`).

**Non-goals.**
- Goal evaluations. They are paid model calls the run makes to judge its own
  work, so they stay counted (proposed in conversation, not objected to).
- A separate total or limit for these calls. Each is bounded only by its own
  `max_attempts`, and their number by the record's own bounds (issue #259
  tracks memory writes filling the record).
- Any other budget dimension. These calls charge only attempts: `Effects` is
  charged only by model and tool turns (`budget.rs:1332`, `:1366`).

**Anti-goals.** Over-counting is safe; under-counting is not. A design in
which any build, at any point, gives the agent room it has already used fails
G3 even if every test of the new build passes.

## 4. Approaches

1. **Don't reserve for these calls, and mark each call that reserved
   nothing.** An older replica that settles such a call releases attempts it
   never reserved, which belong to other calls, so a mixed fleet can overspend
   by up to that call's allowance. It also adds a field to every call.
2. **Keep the shared numbers exactly as today, and subtract these calls where
   the limit is applied and the spend is reported.** Every build reserves and
   releases them as today, so `consumed` and `reserved_attempts` are always
   what an older replica expects. The new build subtracts what these calls hold
   now, worked out from the calls still open, and what they have used, kept in
   one new counter. **The owner picked this (2026-12-11).**
3. **A second total just for these calls.** Same old-build problem as 1.
   Dropped.

## 5. The design

### 5.1 Which calls

A new kind predicate, `AgentRunEffectKind::counts_against_the_runs_attempts`
(the name is the builder's): `false` for `CompensationCall`,
`WorkflowCancelCall`, `MemoryPromotionCall` and `ClaimAppendCall`; `true` for
the other five. Written as an exhaustive `match`, so a new kind must choose.
It is the same set as `exempt_from_wind_down_fence` today, but a separate
predicate: the two answer different questions and may part.

Below, "uncounted calls" means calls of those four kinds.

### 5.2 The record: one new counter

`AgentRunBudget` gains one field: the attempts uncounted calls have used.
Every attempt it counts is also in `consumed.effect_attempts`, exactly as
today; the counter only says how many of them are not the agent's.

- Default `0`, and left out of the record when `0`
  (`#[serde(default, skip_serializing_if = …)]`). A record that never settles
  an uncounted call with an attempt made is byte-for-byte what it is today.
- Added to in the one place `consumed.effect_attempts` is added to for an
  uncounted call: its settle. The fence's settle adds `0`.
- **No schema bump.** An older build that rewrites the record drops the
  counter. The new build then counts those attempts against the agent, which
  is today's behaviour and the safe direction (G3). A bump would instead make
  every older replica refuse the run's record for the rest of a rolling update
  or a rollback. This is my call; see section 7.

### 5.3 What uncounted calls hold now

Worked out, never stored: the sum of `max_attempts` over the run's uncounted
calls that are `Pending` or `Ready`. On every path this build and earlier ones
take, that is exactly what those calls reserved (section 2). Where an earlier
build leaked a reservation, the leak belongs to no open call, so it stays
counted against the agent: the safe direction.

It is never kept as a second counter, because an older build would settle
such a call without lowering it, and the new build would then subtract
attempts nobody holds, which is the unsafe direction.

### 5.4 The check

The agent's own attempts are
`consumed.effect_attempts + reserved_attempts − used_by_uncounted − held_by_uncounted`,
saturating at zero. The `EffectAttempts` check of a model turn, a tool turn, a
goal evaluation and a new generation of a counted kind uses that figure where
it uses `consumed.effect_attempts + reserved_attempts` today. The exhaustion it
returns carries that figure as `consumed`, so a top-up request and the run's
`budget-exhausted` reason report the agent's own attempts.

`AgentRunBudget` cannot see the calls, so the held figure reaches it from the
loop state, which can. How (a parameter of the checking methods, or a method
on the loop state that wraps them) is the builder's.

### 5.5 Uncounted calls are never refused for attempts

They still reserve, and still settle, exactly as today, so the shared numbers
stay right for every build. They are just not checked:

- **Compensation** (`run.rs:7377`): never refused for attempts. Nothing else
  about it changes: it still runs after the fence.
- **Memory promotion and claim append** (`run.rs:7607`, `:7690`): never
  refused for attempts, on a live run or inside the post-terminal window.
- **Workflow cancel** (`run.rs:10715`): always committed when every other
  condition holds (the cell is started and unsettled, the descriptor supports
  cancellation, and there is room under the cap of eight). This build never
  records `Unaffordable`.
- **A new generation after `ConfirmedNotExecuted`** (`run.rs:6577`): of an
  uncounted kind, never refused for attempts. Of a counted kind, checked as in
  5.4. The deadline check of part 1 and issue #253 is unchanged.

`AgentRunBudget` gains a method that reserves without checking (the name is
the builder's); `reserve_attempts` keeps checking, for counted calls.

The error codes `run-memory-promotion-unaffordable` and
`run-claim-append-unaffordable`, and the `Unaffordable` disposition, stay in
the code: they are part of the compatibility surface, an older build still
returns them, and records hold the disposition. This build never produces
them. `run-redispatch-unaffordable` is still returned for a counted kind.

### 5.6 A cancel an earlier build gave up on (G4)

A cell recorded `Unaffordable` is treated by this build as a cell with no
cancel decided yet:
- `chased_workflow_invocations` and the guard in `commit_workflow_cancels`
  take it as undecided, so the next pass commits the cancel, subject to every
  other condition in 5.5.
- `record_cancel_disposition` lets `Committed` (or `Unsupported`) replace
  `Unaffordable`, and nothing else replace any value.

A terminal run commits nothing, as today. Nor does a run whose child has
settled, or that no longer chases it, as today. An older replica
in the same fleet may record `Unaffordable` again; the next pass of this build
repairs it again.

### 5.7 What a reader sees

- **`AgentRunBudget::consumption()`** returns the agent's own spend:
  `effect_attempts` less the new counter, every other dimension unchanged. It
  returns the value, not a reference (`AgentBudgetConsumption` is `Copy`):
  source-breaking for a caller that dereferences it. This is the single point
  every reader goes through (section 2), so the settlement, the struggle
  signals and the goal view all lose the uncounted attempts with no change of
  their own. `unused()` follows it.
- **A new accessor** returns the new counter, so a reader can still see what
  uncounted calls used. `reserved_attempts()` stays the raw total.
- **The serialized record, the snapshot and the goal view** embed
  `AgentRunBudget` as it is stored: `consumed.effect_attempts` stays the raw
  total, and the new counter appears beside it when non-zero. A reader of the
  serialized form subtracts it. The compatibility doc says so.
- **Each call** still shows its own `attempts`, and each dispatch segment its
  attempt number.

My earlier note in conversation said these attempts "would still show in
metrics". No metric counts attempts; they show in the per-call count, the
dispatch segments and the new counter.

## 6. Cases to hold to

1. A run with `max_effect_attempts: 2` has used both on model calls. A memory
   promotion, a claim append, a compensation (after a person's decision) and a
   workflow cancel (after a cancel) are each committed and sent.
2. The same run's next model turn is still refused `EffectAttempts`, and its
   exhaustion reports `consumed: 2`, not the uncounted calls' attempts.
3. With uncounted calls `Ready` and holding attempts, a model turn that fits
   in the agent's own remainder is not refused.
4. A memory promotion that took three attempts settles: `consumed.effect_attempts`
   rises by 3, the new counter by 3, and `consumption().effect_attempts` is
   unchanged.
5. A terminal run's settlement to its task carries the agent's own attempts
   only. The task's escrow releases the rest.
6. A late memory-promotion result inside the post-terminal window changes
   neither `consumption()` nor what the settlement carries.
7. A new generation of a memory promotion after `ConfirmedNotExecuted` on a run
   with no attempts left is reserved and sent; a new generation of a tool call
   on the same run is refused `run-redispatch-unaffordable`.
8. A record with a cell marked `Unaffordable`, on a run still winding down for
   a cancel with that child unsettled: the next pass commits the cancel and the
   cell reads `Committed`. The same cell on a terminal run, or with its child
   settled, stays `Unaffordable`.
9. Mixed builds: a record whose counter was dropped by an older build counts
   those attempts against the agent again, and no check ever lets the agent
   past its limit.
10. A leaked reservation from an earlier build stays counted against the agent.
11. A run with no `EffectAttempts` limit has nothing refused or checked
    differently. It still keeps the counter, and its reported figures (its
    settlement, the goal view) still leave the uncounted attempts out: there is
    no branch on the limit. My call, from the builder check: G2 asks for it, and
    a run whose limit is added later (part 4) then reports the same way. The
    compatibility entry says a host whose runs are unlimited today sees its
    attempt figures change.

## 7. Upgrade, mixed builds and rollback

- **Upgrade.** Nothing to migrate. Runs already refused for these reasons stay
  as they are, except a cell marked `Unaffordable` on a run still waiting for
  its child, which 5.6 repairs.
- **Mixed builds.** The shared numbers are written the same way by every
  build. An older replica checks uncounted calls and may refuse one, as it does
  today, and counts all their attempts against the agent: it never lets the
  agent past its limit. It also drops the new counter when it rewrites the
  record, so those attempts become counted again (5.2). Where the new build
  has committed uncounted calls past the limit, an older replica sees the run
  as out of attempts and parks or ends its next turn, as it would today.
- **Rollback.** The same as an older replica.
- **A run already parked for a top-up of attempts.** An older build may have
  parked a turn because uncounted calls filled the limit. Nothing re-checks
  it: the park ends as today, with a top-up grant, and a grant of nothing
  still ends the run (`run.rs:3348`), even though the new figure might have let
  the turn through. My call, from the builder check: it can happen only across
  an upgrade or in a mixed fleet, and a re-check would add a path for that
  alone.
- **The record bound.** The new counter adds at most one field with a 20-digit
  value. The growth-reserve tests (`the_growth_reserve_covers_*`, `run.rs:13775`,
  `:13951`) must cover it, at `u64::MAX`, and still fit.

## 8. Tests

- A new integration test file for cases 1-8, 10 and 11. Each asserts the run's
  record (`consumed`, `reserved_attempts`, the new counter) and what reached
  the sink, not only a status.
- Case 9 (the dropped counter) as a test that deserializes a record without the
  field after attempts were used, then checks.
- Unit tests in `budget.rs` for the arithmetic, including saturation: held and
  used by uncounted calls greater than the raw totals never underflow into
  room.
- A unit test that the new kind predicate is exhaustive and lists the four
  kinds.
- The growth-reserve tests updated as in section 7.
- Each new rule broken by hand to watch its test fail (mutation check), as
  parts 1 and #254 did.

## 9. Documents

- `docs/rakka-agents.md`: the Budgets section (what counts against
  `max_effect_attempts`), and the refusal list near `run-redispatch-unaffordable`.
- `docs/rakka-compatibility.md`: a #257 part 2 entry, including the serialized
  figure (5.7), mixed builds (section 7), and the two error codes and one
  disposition this build no longer produces.
- `docs/plans/rakka-agent/spec.md` 9.7: what the run's attempts cover.
- `CHANGELOG.md`.

## 10. Left to the builder

- Names: the kind predicate, the counter, its accessor, and the unchecked
  reservation method.
- How the held figure reaches the check (5.4).
- Whether `unused()` is kept or dropped (it has no non-test caller).
