# Memory writes leave room in a run's record (issue #259)

Status: design, 2026-12-14, revised after the builder check. Branch
`memory-writes-room`, off `main` at `cad6d1ef`.

## Why

A run's record can fill up with memory writes until the run can no longer
record anything. A transition that would leave the record over
`AGENT_RUN_MATERIALIZED_MAX_BYTES` (208 KiB) is refused
`run-state-too-large`, and a refused transition is never written. So every
retry is refused the same way, including the run's next tool or model result
and the memory write's own result. The run is stuck for good.

Issue #259 found this by reading the code. It has not been reproduced. It
matters more now because part 1 of #257 stopped a memory write counting as
one of the run's calls at once. Applications that limit calls at once can
now send memory writes to a run while it works, so every long run that gets
them is exposed. Runs with no such limit are exposed today.

A "memory write" here means a memory promotion (`PromoteMemory`, effect kind
`MemoryPromotionCall`) or a claim append (`AppendClaim`, effect kind
`ClaimAppendCall`). These are the two kinds
`AgentRunEffectKind::outside_the_turn` names: no turn waits for them. A goal
evaluation (`EvaluateGoal`, `GoalEvaluationCall`) is the third command that
records an effect with no size check. It sits inside the turn, so a turn
waits for it.

## What the code does today (at `cad6d1ef`)

1. **Finished writes from earlier turns are never dropped.**
   - `AgentLoopState::clear_turn` (`loop_runtime.rs`) is the only place a
     finished effect leaves the record. It keeps every effect whose `turn` is
     not the current turn:
     `retain(|effect| effect.turn != turn || effect.blocks_settlement())`.
   - A memory write is stamped with the turn the run is on when the command
     records it. If it finishes after that turn is recorded, no later
     `clear_turn` matches its turn, so it stays, request and all, for the
     rest of the run.
   - The rule dates from slice 1.5, when every effect belonged to a turn that
     waited for it. Memory writes, which no turn waits for, came later.
2. **The three commands don't check the record's size.**
   - `promote_memory`, `append_claim` and `evaluate_goal` (`run.rs`) record
     an effect without `check_bounds`.
   - The cap of eight (`AGENT_RUN_MAX_PENDING_EFFECTS`) counts only `Pending`
     and `Ready` effects. A write that finishes stops counting at once, but
     its bytes stay. An `Indeterminate` write is outside the count, and still
     grows: a reconciliation checkpoint, then a decision that applies a
     result or re-sends it under a new generation, re-opening its gate.
3. **A promotion leaves a receipt that nothing clears.**
   - When a promotion succeeds, `apply_effect_outcome` calls
     `AgentLoopState::record_memory_promotion`. That adds an
     `AgentMemoryPromotionRecord` to `memory_promotions`, a list bounded by
     count alone: `AGENT_RUN_MAX_MEMORY_PROMOTIONS` = 16, oldest dropped.
   - A receipt can name up to 64 memories (`AGENT_MEMORY_PROMOTION_MAX_ENTRIES`).
     Each names a memory id, a revision and a source entry id. The outcome's
     validation checks the count and nothing else.
   - The builder check's hand count: one 64-entry receipt is about 9 KiB at
     the ids the crate derives, or about 37 KiB at the longest ids allowed
     (`AGENT_IDENTITY_MAX_LENGTH` = 256). Sixteen ordinary ones take about
     144 KiB.
   - `clear_turn` never touches the list, and the reserve's proof does not
     count it.
4. **A goal evaluation has no byte bound.**
   - `AgentGoalEvaluationRequest::validate` bounds the evidence count (16)
     and each item's class, and nothing else.
   - Each evidence item carries an `ArtifactRef`, whose strings and metadata
     map have no bound.
   - The record the dispatcher builds is validated the same way. It lands in
     the run's evaluation cell.
   - An invalid record is already handled: the dispatcher's `build` fails
     with `evaluation-record-invalid`, and that counts as a failed attempt.
   - But a valid record of any size can still come back.
5. **A claim's evidence references have no bound at the run.**
   - `AgentClaimAppendRequest::validate` bounds their count (16), not their
     size.
   - `AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES` (2,048 bytes of serialized
     JSON per reference) belongs to the read path: retrieval skips a claim
     carrying a larger reference (`CommunalClaimRecord::validate`). The
     graph store bounds the count only.
   - So a claim with a 3 KiB reference is appended on its first attempt, and
     no read ever returns it.
6. **A run that has ended never records a turn.** The writes it accepts in
   its post-terminal window stay for the life of the record.
7. **Acceptance keeps a reserve.**
   - A run is accepted only if its record is at most
     `AGENT_RUN_MATERIALIZED_MAX_BYTES − AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`
     (208 − 128 = 80 KiB).
   - The reserve is the measured growth of one maximal turn plus a full
     decision outbox: 89,581 + 40,960 + 131 = 130,672 bytes.
   - Two tests hold it: `the_growth_reserve_covers_the_maximal_working_set`
     and `the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox`
     (`run.rs` tests).
   - The interception door prices a turn's delegations and workflow
     invocations against the full bound less the outbox
     (`coordination_door_headroom`), not against the reserve.

## Who reads what this design changes

- **The run's snapshot and goal view.** `AgentRunCollaborationView::claim_appends`
  (`query.rs`) lists every claim-append effect the run still holds, with its
  status and attempts. Its doc says "the claim-append effects the run still
  retains"; nothing promises they stay.
- **Applications.** An application that sends memory writes can read a
  run's finished write records to decide whether to send one again, for
  example by counting a window's `Exhausted` records or by taking a
  `Succeeded` one as proof that a re-send landed. Today that reading holds
  on an ended run, where records stay for good. On a live run it already
  fails for a write that finishes within the turn it was sent in.
- **Promotion receipts.** The specification calls them provenance, never
  correctness: the private store is the source of truth (specification
  13.3). In this repository only tests read them, through
  `AgentLoopState::memory_promotions`.
- **Nothing else in this crate** reads a memory write once it has settled.
  - The dispatcher and reconciler read only effects that are outstanding or
    `Indeterminate`.
  - A late duplicate result for an effect the run no longer holds is
    answered from the operation log while its entry lasts.
  - After that it is refused `run-unknown-effect`, which the dispatcher
    treats as convergence. This is how a turn's own effects are handled
    today.

## Goals

- **No run is stuck by memory writes or goal evaluations.** None of the
  three commands is accepted unless the record keeps the reserve after
  counting what it and every other unfinished write or evaluation can still
  add.
- **A live run's record does not fill with finished memory writes or
  promotion receipts over its life.**
- **A command that does not fit is refused before it commits,** with a code
  of its own.

## Non-goals

- **Repairing a record that is already over the limit.** None is known to
  exist; the issue was found by reading. A stuck run whose next transition
  records its turn and clears it before it checks the bounds may come free
  under the new drop rule, but nothing here aims for that.
- **Dropping finished effects of other kinds.**
  - A straggler cancel, a workflow cancel or a goal evaluation that
    finishes after its turn keeps today's rule. Some have readers of their
    own; for example, the goal view shows a failed straggler cancel (#197).
  - A goal evaluation can outlast its turn only when it is sent while the
    run rests on its result, and only one is open at a time.
- **Bounding other paths that add an effect outside the loop.**
  - `schedule_compensation`, reached from a reconciliation decision, and the
    settle pass's workflow-cancel commit record effects without a check.
  - Neither may be refused for room, so the guarantee holds for the three
    commands and not for them.
- **Bounding `requested_by`.** All three requests carry a `PrincipalRef`
  that no door bounds. An oversized one is refused `run-state-no-room` and
  can never fit. Applications send their own principal, so this is noted,
  not fixed.
- **Changing the growth reserve, the acceptance bound, or what an ended run
  keeps.**

## Anti-goals

- Dropping a write that is still owed anything: an outstanding write, an
  `Indeterminate` write that awaits its reconciliation decision, or a gated
  write whose gate is still open.
- A refusal that commits anything: no effect, no held attempts, no gate, no
  operation-log entry, no trimmed receipt.
- A new bound that fails when a stored record is decoded. Every bound added
  here applies where a request arrives or where a result is built, never
  when a record is loaded. `AgentGoalEvaluationRecord` validates as it
  decodes, so its stored form must not get the new bound.
- A telemetry outage that refuses a write. Specification 17.1: event-sink
  failure must not suppress a durable state transition.

## Approaches considered

**How to keep finished writes from filling the record.**

1. **Keep every finished write; only refuse what doesn't fit.** No reader
   sees any change. But a long live run fills with finished writes. From
   then on, every later write and the run's goal evaluation are refused
   for the rest of its life.
2. **Also drop finished memory writes when a turn is recorded, whatever turn
   they were sent in.** Live runs stop filling. Ended runs keep their
   records. The cost falls on an application that counts a live run's
   finished write records: a record can now leave before the application
   reads it.

**The owner picked 2** (2026-12-14), knowing that cost.

**How much room a command must leave.**

1. **The run's whole growth reserve.** A write is accepted only if the
   record stays within what a new run must fit in to be accepted.
2. **A separate reserve just for memory writes.** The published reserve
   grows, so a new run must be smaller to start.
3. **Track exactly how much the current turn can still grow.**

**The owner picked 1** (2026-12-14). The builder check showed the reserve
alone proves nothing for writes:

- A finished write keeps its bytes after it frees its slot.
- An `Indeterminate` write grows outside the count of eight.
- A promotion's receipt and an evaluation's record land later.
- The interception door spends room the reserve does not cover.

So the check keeps the reserve **after** counting what unfinished writes
and evaluations can still add (§3). That is the same approach the
interception door takes for a delegation. The turn's own growth is still
covered by the reserve alone, as the owner picked.

**How to bound promotion receipts.**

1. **Bound the list by bytes as well as count, dropping the oldest first.**
   Runs keep fewer old receipts, and no type changes shape.
2. **Shrink each receipt to a fixed size,** a count and a digest instead of
   the list. That is a tight bound, but a public type changes.
3. **Leave them.** A run with enough large promotions can still get stuck.

**The owner picked 1** (2026-12-14).

## Design

### 1. Finished memory writes leave when a turn is recorded

In `AgentLoopState::clear_turn`, an effect leaves if it no longer blocks
settlement and either:

- it belongs to the turn being recorded (today's rule), or
- its kind is `outside_the_turn`, whatever turn it was stamped with.

Everything else stays as today:

- A write that is outstanding or `Indeterminate` stays.
- An effect of any other kind from an earlier turn stays.
- Grants and checkpoints follow their effects, through the code that
  already drops those of effects that left.

`clear_turn` has two callers, both where a turn is recorded: the turn that
proposes nothing and iterates, and the turn that proposes a result. A run
resting on its result proposal records no turn, so writes it accepts while
resting stay until its next turn is recorded or it ends.

Records written by an older build lose their finished earlier-turn writes
at their next recorded turn. Nothing in the stored format changes.

### 2. An ended run keeps its finished writes

There is no change: an ended run records no turn. Its records stay for the
life of the record, as an application reading them expects.

### 3. The three commands check for room

> **Amended 2026-12-14** (Amendment 1, owner: option A): a write's growth bound is computed from the write itself, not taken as one constant per kind. See Amendment 1 at the end.

`promote_memory`, `append_claim` and `evaluate_goal` each check the record
once, as their last step: after recording the effect, and for a write after
opening its gate. A command is refused, and its whole transition discarded,
unless:

> **measured + pending growth ≤ `AGENT_RUN_MATERIALIZED_MAX_BYTES` −
> `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`**

**Measured** is the materialized record **less its owed decision events**.

- The reserve already holds room for a full outbox, so counting the owed
  events again would let a sink outage refuse writes.
- The builder chooses between subtracting the events' serialized bytes and
  measuring with the outbox emptied. Either way it leaves out the owed
  events alone; every other part of the record is counted.

**Pending growth** is the sum of:

- **For every held promotion, claim append or goal evaluation that blocks
  settlement** (`Pending`, `Ready` or `Indeterminate`): the most it can
  still add over the rest of its life, its *growth bound*. It counts the
  effect just recorded.
  - The bound covers its outcome fields at their bounds: dispatch stamps,
    attempts, fence, error code, error reason, unknown-outcome evidence.
  - It covers the checkpoints and grants that can hang off it: its gate,
    its reconciliation checkpoint, and the grant that answers either.
  - It covers a next generation and its re-opened gate.
  - For an evaluation, it covers the record its cell receives.
  - It is a constant per kind, computed from the crate's bounds at maximal
    identifiers. Or it is tighter where the effect's own request bounds the
    growth: a promotion's selected entries, an evaluation's evidence. Either
    way a test holds it by building the maximal case.
- **While any held promotion blocks settlement:** the receipt list's free
  room, which is its byte budget (§6) less what it holds, never below zero.
  This counts once for all such promotions, because the list cannot grow
  past its budget.

**The same bound for live and ended runs** (my call). An ended run records
no turn, but its unfinished writes still grow. One rule is simpler to state
and prove. The cost: an ended run whose record is already near 80 KiB
accepts few or no post-terminal writes.

**Why this is enough.** After an accepted command:

> measured + pending growth ≤ max − reserve.

Until the next turn is recorded (live), or for the rest of its life (ended),
the record can gain:

- the rest of the turn's working set and a full outbox, which the reserve's
  own proof covers;
- a turn's delegations and workflow invocations, priced at the interception
  door, which now holds pending growth back too (§4);
- the growth of unfinished writes and evaluations, at most the pending
  growth counted.

Each later command re-establishes the inequality with its own count. The
two unchecked paths in the non-goals are the only exception.

### 4. The interception door holds pending growth back

`coordination_door_headroom` becomes the materialized bound, less the
outbox's bound, less the record, **less the pending growth of §3**.

- Without this, a turn that delegates could spend the room a write's later
  growth was counted on.
- The cost: while writes or an evaluation are unfinished, a delegation near
  the limit is refused sooner.

### 5. The refusal has its own code

A new `AgentRunError` variant carries the measured-plus-pending `bytes` and
the `maximum` it was held to. Its code is **`run-state-no-room`** (my call
on the name).

- It is distinct from `run-state-too-large`, which a settle pass can also
  raise after a command committed. The new code says the command did not
  commit.
- It is **retryable**. A re-sent command can succeed once the run's turn is
  recorded and its finished writes leave, or once unfinished writes finish
  and their growth bounds stop counting.
- Like every code, it joins the stable compatibility surface.

### 6. The receipt list is bounded by bytes as well as count (owner's pick)

`memory_promotions` keeps its count bound of 16, and gains a byte budget: a
new public constant of **16 KiB** (my call on the value), measured as the
list's serialized JSON.

- **When a receipt is recorded,** the oldest receipts are dropped until the
  list fits the budget. A receipt larger than the whole budget is dropped
  too, as the last one left. The promotion still succeeds; only its
  provenance is not kept.
- **The three commands trim the list to its budget before they measure.**
  That brings an older record's list within the budget. The trim persists
  only if the command is accepted.
- **Loading changes nothing.** A list over budget in a stored record still
  decodes, and is trimmed at the next receipt or accepted command.
- **Idempotence on the effect id stays.** A result redelivered for a receipt
  that was dropped records it again, and the same rule applies.

### 7. The run bounds each claim evidence reference (my call)

`append_claim` refuses an evidence reference whose serialized JSON is longer
than `AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES`. It measures the way
`CommunalClaimRecord::validate` does (`serde_json::to_vec(reference)`), and
refuses with the existing `ClaimAppendInvalid` (`run-claim-append-invalid`).

**This is a new refusal.** Today such a claim is appended, and then no read
ever returns it. It is now refused when the run receives it. The bound also
caps a claim's own size, so no valid claim is too big to fit an otherwise
empty record.

### 8. A goal evaluation bounds its evidence references (my call)

Each evidence item's `ArtifactRef` is held to the same 2,048 serialized
bytes, at two points:

- **When an evaluation is requested:** `evaluate_goal` refuses with the
  existing `GoalEvaluationInvalid` (`run-goal-evaluation-invalid`).
- **When the dispatcher builds the record:** `build` fails, so the attempt
  fails with the existing `evaluation-record-invalid`.

The bound is never applied when a stored record is decoded (anti-goals).
With it, an evaluation's growth bound is finite.

## Tests the plan must include

Every test is written to fail first. Every guard is falsified: with the
guard removed or inverted, a named test fails.

1. **Reproduction first.** Send a live run claim appends that finish after
   the turn they were stamped with, across turns, until the record passes the
   limit. On today's code, the run's next tool result is refused
   `run-state-too-large`. After the fix, the same scenario keeps the record
   within the limit, refuses the write that does not fit with
   `run-state-no-room`, and records the tool result.
2. **The drop rule.** After the next turn is recorded:
   - an earlier-turn finished promotion and claim append have left;
   - an outstanding write, an `Indeterminate` write, and a gated write whose
     gate is open are still there;
   - a finished effect of another kind from an earlier turn is still there;
   - the snapshot's `claim_appends` agrees with the record.
3. **An ended run keeps its finished writes,** and refuses a write that does
   not fit with `run-state-no-room`.
4. **Pending growth counts.**
   - A command that would fit on measured size alone is refused while
     unfinished writes' growth bounds push it over.
   - It is accepted once those writes finish.
5. **Owed decision events don't count.** A run whose outbox is full because
   the sink is down accepts a write that fits without the outbox.
6. **The door holds pending growth back.** A delegation that fits with no
   unfinished writes is refused while their growth bounds leave no room.
7. **`evaluate_goal` is refused with `run-state-no-room`** past the bound.
8. **A refusal commits nothing:**
   - the record's revision does not move;
   - no effect is recorded, no attempts are held, no gate opens, and no
     receipt is trimmed;
   - the same operation id succeeds once room returns.
9. **The receipt list.**
   - Recording past the byte budget drops the oldest first.
   - A receipt larger than the budget is not kept, and its promotion still
     succeeds.
   - A stored list over budget decodes, and is trimmed by the next accepted
     command.
10. **Evidence references.**
    - For a claim, one byte over 2,048 is refused `run-claim-append-invalid`,
      and exactly 2,048 is accepted.
    - For an evaluation request, the same holds with
      `run-goal-evaluation-invalid`.
    - A dispatcher-built evaluation record with an oversized reference fails
      its attempt with `evaluation-record-invalid`.
    - A stored record carrying an oversized reference still decodes.
11. **Growth bounds hold.** For each of the three kinds, a test builds the
    maximal growth (outcome fields, checkpoints, grant, next generation,
    receipt or cell record, at maximal identifiers) and asserts it is
    within the bound the check uses.

## Docs

- **`docs/rakka-agents.md`:**
  - when finished memory writes leave a run's record (live runs: when a
    turn is recorded; ended runs: never);
  - the room check, pending growth and `run-state-no-room`;
  - the receipt list's byte budget;
  - the two new evidence bounds.
- **Rustdoc:**
  - `AgentRunCollaborationView::claim_appends` says when a claim append
    leaves;
  - `AGENT_RUN_MAX_MEMORY_PROMOTIONS` and `memory_promotions` describe the
    byte budget;
  - the evidence types state their bound.
- **`docs/rakka-compatibility.md`, a new issue #259 entry:**
  - finished memory writes leave at turn end on live runs;
  - the new code;
  - the receipt list keeps fewer receipts;
  - the new claim and evaluation evidence refusals;
  - a delegation near the limit is refused sooner while writes are
    unfinished;
  - mixed builds: an older build accepts commands the new one refuses, and
    keeps finished writes and receipts the new one drops;
  - a note for applications that read finished write records on live
    runs.
- **`CHANGELOG.md`:** an entry under Unreleased.
- **A note for applications that send memory writes,** drafted for the
  owner. It is posted only with the owner's word.

## Constraints

- Workspace lints: `missing_docs`, `clippy -D warnings`, MSRV 1.88.
- Error codes are stable once shipped.
- This is a public repository: no deployment, host, customer or personal
  details in code, tests, docs or commits.
- No new durable fields or schema version. Every new bound applies at a door
  or at a build, never at decode.
- `scripts/validate.sh` passes before the branch is offered for review.

## Left to the builder

- The error variant's name and field layout (the code is fixed above).
- The new constants' names (the values are fixed above).
- How a growth bound is computed: a per-kind constant, or tighter from the
  effect's request. Either way a test holds it.
- How measured size leaves out the owed events, within the rule in §3.
- Which test files the tests live in, and how the reproduction drives a
  write to finish after its turn.

## Amendment 1 (2026-12-14, revised 2026-12-15): growth is counted per write (owner: option A, then option 3)

### Why

**Task 4's measurement.** Task 4 measured one growth constant per kind, with every field at its legal maximum:

| Kind | Growth |
|---|---|
| Claim append | 43,015 bytes |
| Memory promotion | 41,833 bytes, plus up to 16 KiB of receipt-list room |
| Goal evaluation | 84,971 bytes |

The room §3 leaves is 80 KiB (81,920 bytes). So, as §3 was first written, no goal evaluation could ever be accepted, and a run could hold one unfinished write at a time.

**Gaps the same measurement found:**
- **C1.** A re-sent gated write keeps every earlier generation's grant, so grants pile up with no count bound.
- **C2.** A checkpoint decision's operation id (its decision key) has no total length bound. A reconciliation checkpoint keeps up to 8 of them (`AGENT_CHECKPOINT_APPLIED_KEY_CAPACITY`).
- **C3.** An evaluation's evidence digest has no length bound.
- **C4.** A run with no trace copies its whole telemetry into each checkpoint it opens, and that telemetry has no total bound.
- **C5.** JSON escaping was not counted. `"` and `\` are accepted in identifiers, codes and trace state, and some stored strings accept control characters. A control character serializes to 6 bytes.
- **C7.** An evaluation's cell gains its refusal and `reported` flag when its exchange settles, after its effect has finished.
- **C8.** The reserve's own proof counts no checkpoints or grants for gated tool calls.

**The owner's first choice, option A (2026-12-14):** count each write by what it can really add, and cap an evaluation's result by bytes.

**What the amendment's review found:**
- **Any write can be parked for reconciliation, whatever its safety class.**
  - The run opens the reconciliation checkpoint whenever it accepts `Indeterminate` (run.rs ~5494).
  - A lost dispatch row parks any class (dispatch.rs ~3316).
  - The wind-down fence parks a write once an attempt has started.
- **Submitted escalations are the largest single growth.** A parked write's checkpoint takes up to 8 submitted escalations, each storing its decision key and resolver: about 23 KiB at their limits. That puts a parked write at about 32 KiB, so only two would fit.

**The owner's second choice, option 3 (2026-12-15):** a submitted escalation on a write's checkpoint is checked for room when it arrives, rather than reserved in advance.

This amendment replaces §3's per-kind constant. Everything else in §1–§8 stands.

### A1. A write's growth bound is computed from the write itself

For each held promotion, claim append or goal evaluation that blocks settlement:

> growth(e) = Σ over its pieces of max(0, widest(piece) − now(piece)).

**The pieces:**
- the effect entry;
- the grant of the effect's current generation;
- its gate checkpoint;
- its reconciliation checkpoint;
- the pending-checkpoint pointer, when it names one of these;
- for an evaluation, the goal-evaluation cell.

Saturation is per piece. A piece that is larger now than its widest form, such as a cell an earlier evaluation left, can never hide another piece's growth.

**now(piece)** is the piece's serialized bytes as the record holds it today, or 0 if it is absent.

**widest(piece)** is the piece's serialized bytes in the widest state the write can still reach. It is built every time from the rules below, whatever the piece holds now. One exception: a checkpoint the record already holds is widened from its own clone, with its status at `escalated` and its numbers at their widest. That keeps its applied keys and decision as they are, and needs no accessor into the checkpoint.

- **Known strings count as they serialize**, so their escaping is exact:
  - the effect's identifiers, request, `safety.external_key` and credential binding;
  - the run's scope;
  - the loop state's telemetry.
- **Not-yet-known strings count at their limit.** Each is filled with the character whose JSON escape is longest among those its validator accepts:

  | String | Limit | Filler | Widest serialized |
  |---|---|---|---|
  | `last_error_code` | 512 serialized bytes (A6) | as held | 512 |
  | Failure reason code | 128 bytes, controls flattened | `"` | 256 |
  | Failure reason stage | its bound | per its validator | per filler |
  | Cell refusal | 512 serialized bytes (A6) | as held | 512 |
  | Escalation target | 512 serialized bytes (A6) | as held | 512 |
  | Grant's credential binding | identifier, 256 bytes | `"` | 512 |
  | Principal: a grant's resolver, an evaluation's `evaluated_by` | none; counted at `AGENT_IDENTITY_MAX_LENGTH` per string | control character | 1,536 per string |

  The builder confirms each row against the code and adds any string the table misses. Unknown-outcome evidence holds only numbers. The checkpoint SLA's `due_at` and `expires_at` come from policies, which are not on the record, so they count as unknown numbers at their widest.
- **Every number** counts at its widest.
- **The effect entry** counts its widest status and outcome fields. It also counts a next generation: the re-derived idempotency and external keys at the widest generation, and its current telemetry in full plus `AGENT_TELEMETRY_MAX_SPAN_LINKS` superseded links. That generation is counted for **every** write, because any write can be parked and re-sent.
- **The reconciliation checkpoint** is counted for **every** write, in the widest state the machinery can give it: status `escalated` by the SLA timer.
  - **Submitted escalations are not reserved.** Their applied keys, decision and resolver count as they are now (A7).
- **The gate checkpoint and the grant** are counted only if `gate_kind()` is some. A gate is counted at status `escalated`, since the SLA timer escalates any open checkpoint. It holds no applied key and no decision: an approval or a denial drops the gate in the same transition.
- **Pieces that can exist together.** One gate, one grant (A4) and one reconciliation checkpoint are counted together, which is simple and conservative. There are never two gates or two grants.
- **For an evaluation:** the cell holds a record at the A2 budget, plus the cell's own fields (exchange operation id, `reported`, refusal) at their widest.

**The run-level term.** Counted once while any write blocks settlement:
- the run's status at its longest label (a parked write moves a live run to `waiting-for-reconciliation`);
- the budget's `reserved_attempts`, `uncounted_attempts` and `consumed` figures, the active clock's `used_millis` and `counted_at`, and `repeatable`, at their widest;
- the receipt list's field name while the list is empty;
- the terminal reason a refused write's wind-down can set, at 512 raw bytes with the 6-byte filler (A6 leaves it alone).

**The C7 term.** The goal-evaluation cell's settle growth (refusal and `reported` at their widest) is counted while the cell is unreported, keyed on the cell. A finished evaluation's effect can leave with its turn while its cell is still unreported.

The receipt-list term of §3 is unchanged.

**How it is computed.**
- From the run record alone, without running transitions. The widest checkpoints are built with the same constructors `open_effect_checkpoint` uses.
- It lives on the run (`AgentRun::growth_of` and `AgentRun::pending_growth`), because it needs the run's scope (the checkpoint's binding) and status (an ended run's checkpoint omits `compensate`).

**The test that holds it.** For each shape, the test walks the write's widest future through the real commands. It measures after every step, with owed decision events left out, and asserts on the maximum. From acceptance on, every not-yet-known string is at its widest filler.

**Fixture:**
- Timestamps have 20 digits from the start.
- The run has no deadline, and its active limit is `u64::MAX`, so the timer's time-limit check never trips.
- The policies carry an SLA with a 512-byte escalation target.
- Right after acceptance, and before `start` and `g` are read, one patch sets the effect's generation to `u32::MAX − 16`, since `next()` saturates. The budget counters are not patched; the run-level term covers them.

**The steps:**
1. Accept the write, and read `start` and `g = pending_growth()`. In a gated shape, fire the SLA timer once on the open gate (`due_at ≤ now < expires_at`), then approve it.
2. Send an `Indeterminate` result with the widest code and reason. Assert the reconciliation checkpoint is open.
3. Fire the SLA timer. Assert the checkpoint is `escalated`.
4. Send `ConfirmedNotExecuted`, and approve the re-opened gate if any. Assert the effect is `Pending` at the next generation.
5. Repeat steps 2–4 `AGENT_TELEMETRY_MAX_SPAN_LINKS` times.
6. Finish with the widest result.
7. For an evaluation, settle the cell's exchange with a refusal at the 512-byte filler.

**What it asserts:**
- The record never grew past `start` by more than `g`.
- `start + g` is within the room, so a shape too large for the room fails plainly.

It covers seven shapes:
- a default-spec claim append;
- a default-spec memory promotion;
- a gated claim append;
- a default-spec goal evaluation, confirmed through a parked `ConfirmedExecuted` carrying a record at the A2 budget;
- a human-review evaluation, which is always gated;
- a claim append on an untraced run;
- a default-spec claim append that takes one submitted escalation, with a key at the A3 cap, after its first park. `g` is read again after the escalation (A7 re-establishes the bound there), and the walk continues against it.

A second test shows the point: with default policies and ordinary identifiers, at least four small unfinished claim appends are accepted at once, and a goal evaluation is accepted on a small record.

### A2. An evaluation's result has a byte budget

- **The budget.** A new public constant `AGENT_GOAL_EVALUATION_RECORD_MAX_BYTES` = **16 KiB**: the serialized JSON of one `AgentGoalEvaluationRecord`. A new `AgentGoalEvaluationError` variant carries code `evaluation-record-too-large`.
  - That code is the cause. A caller sees it through `run-goal-evaluation-invalid` or `evaluation-record-invalid`, as below.
- **Where it is checked:**
  - **In `AgentGoalEvaluationRecord::new`.** An evaluator whose result is over budget fails the evaluation through the build path (`evaluation-record-invalid`).
  - **At the request.** A request is refused `run-goal-evaluation-invalid` when its evidence list's serialized bytes plus a crate-private reserve exceed the budget. The reserve is `AGENT_GOAL_EVALUATION_RECORD_RESERVE_BYTES`, for what the dispatcher adds: identifiers, reason, a human-decision item and `evaluated_by` at the principal limit. A unit test holds the reserve by building that maximal non-evidence record. This refuses, before a person approves it, a review whose result could never be built.
  - **At the run's two result doors, before anything is recorded.** A result door is an arrival, not a decode:
    - A dispatcher's `Evaluation { record }` result over budget is recorded as the failure `evaluation-record-invalid`. That is what the same result produces on this build, so nothing is refused forever.
    - An operator's `ConfirmedExecuted` carrying a record over budget is refused as an outcome that fails validation is refused there today, and records nothing.
- **Never at decode.**
- **No separate digest limit (my call).** The budget bounds every digest the record can hold, so C3 needs none.

### A3. A checkpoint decision's operation id is capped

- **The cap.** A new public constant `AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES` = **1,024**, measured as the bytes of the id's string, as the conversation's cap (`AGENT_CONVERSATION_OPERATION_ID_MAX_BYTES`) is.
- **The refusal.** A `ResolveCheckpoint` whose operation id is longer is refused before anything is recorded, with the new code `run-checkpoint-operation-id-too-long`.
- **Scope.** It applies to every checkpoint on a run, live or ended.
- **Compatibility note.** An over-long escalation key an older build stored, replayed after the operation log forgot it, is now refused rather than deduplicated.

### A4. An effect holds only its current generation's grant

- **At a re-send.** When an effect starts its next generation (the reconciliation re-send), the grants bound to its earlier generations are removed.
- **When a grant is recorded.** `record_grant` also removes the effect's grants of any other generation, so a record an older build wrote converges to one grant.
- **Why it is safe.** Every reader goes through `grant_for`, which matches the current generation, so no earlier generation's grant can authorize again.

### A5. Not fixed here: a follow-up issue, drafted for the owner

These gaps were there before this work. They are drafted as one follow-up issue, filed only on the owner's word:
- **C4.** An untraced run's telemetry has no total bound. A1 counts a run's actual telemetry, so this design's proof is not exposed to it.
- **C5 for the reserve.** The 128 KiB reserve's proof does not count escaping.
- **C8.** The reserve's proof counts no checkpoints or grants for gated tool calls.
- **Ninth open checkpoint.** A run holds at most 8 open checkpoints. A ninth parked effect's `Indeterminate` result is refused by count (loop_runtime.rs ~1690, on the park path), so that result can never be recorded.

### A6. Stored codes and the escalation target are held by their serialized size (my call)

- **What changes.** Three stored strings are held to 512 bytes **of their JSON escape**: the longest prefix, in whole characters, whose escaped length is at most 512. Today the first two are held to 512 raw bytes and the third to 512 characters.
  - The effect's error code, where `run.rs` stores it.
  - The goal-evaluation cell's refusal.
  - A checkpoint's escalation target.
- **How.** A new helper does this, used only at those sites. `bounded_detail` and every other detail the run stores keep their raw-byte rule; the cancellation reason, model feedback, tool-result errors and other cells' codes are unchanged. The denial reason, which shares `AGENT_CHECKPOINT_DETAIL_MAX_LENGTH` with the target, keeps its character rule.
- **Effect.** This changes only those three strings, and only when they hold characters JSON escapes or, for the target, long multi-byte text. They stay at 512 serialized bytes, where they could reach 3,072.

### A7. A submitted escalation on a write's checkpoint is checked for room (owner: option 3)

- **The check.** When a `ResolveCheckpoint` carrying `Escalate` is applied to a checkpoint bound to a promotion, claim append or goal evaluation, the run checks for room as the three commands do (§3, `run-state-no-room`). The check runs after `checkpoint.resolve` has applied the escalation, and must not move before it: it measures the record with the new key and decision. If there is no room, the escalation is refused, and it records nothing because the host commits only a transition that succeeds.
- **What the refusal means.** A parked write holds a live run in `waiting-for-reconciliation`, so no turn is recorded and the record does not shrink while it waits; an ended run never shrinks. A refused escalation therefore leaves the checkpoint open, and the operator's way forward is to confirm, compensate or abandon. The SLA timer's own escalation is not affected.
- **What is never refused for room:**
  - every other decision, because confirming, abandoning and approving shrink the record or are counted in advance;
  - an escalation on any other checkpoint. It is not checked here, and C8 in A5 is that open gap.

### What changes in the tests and docs

- **Tests:**
  - Test 11 (growth-bound measurements) is replaced by A1's two tests.
  - A2, A3, A4, A6 and A7 each get a test that the rule holds.
  - A2's door refusals, A3 and A7 each get a test that a refusal records nothing.
- **Docs and the compatibility entry name:**
  - the two new codes and two new constants;
  - the escalation refusal;
  - the dropped grants;
  - the serialized-size truncation;
  - the principal limit;
  - the A3 compatibility note.
