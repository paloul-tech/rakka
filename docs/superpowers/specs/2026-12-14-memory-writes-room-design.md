# Memory writes leave room in a run's record (issue #259)

Status: design, 2026-12-14. Branch `memory-writes-room`, off `main` at
`cad6d1ef`.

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
`AgentRunEffectKind::outside_the_turn` names: no turn waits for them.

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
2. **The commands that add effects outside the loop don't check the
   record's size.**
   - `promote_memory`, `append_claim` and `evaluate_goal` (`run.rs`) record
     an effect without `check_bounds`.
   - The cap of eight (`AGENT_RUN_MAX_PENDING_EFFECTS`) counts only `Pending`
     and `Ready` effects.
   - A claim append can carry a 4,096-byte object value and 16 evidence
     references.
   - The run's own check (`AgentClaimAppendRequest::validate`) does not
     bound an evidence reference's size. The store's bound,
     `AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES` (2,048 bytes of
     serialized JSON per reference, `CommunalClaimRecord::validate`), is met
     only at dispatch. So the run accepts a claim append of any size, and
     eight in flight can pass the limit by themselves.
3. **A run that has ended never records a turn.** The writes it accepts in
   its post-terminal window stay for the life of the record.
4. **Acceptance keeps a reserve.** A run is accepted only if its record is at
   most `AGENT_RUN_MATERIALIZED_MAX_BYTES − AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`
   (208 − 128 = 80 KiB). The reserve is the measured growth of one maximal
   turn plus a full decision outbox (89,581 + 40,960 + 131 = 130,672 bytes).
   Two tests hold it: `the_growth_reserve_covers_the_maximal_working_set` and
   `the_growth_reserve_covers_the_working_set_and_a_full_decision_outbox`
   (`run.rs` tests).

## Who reads a finished memory write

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
- **Nothing else in this crate** reads a memory write once it has settled.
  The dispatcher and reconciler read only effects that are outstanding or
  `Indeterminate`. A late duplicate result for an effect the run no longer
  holds is answered from the operation log while its entry lasts, and
  refused `run-unknown-effect` after that, as it is today for a turn's own
  effects.

## Goals

- A run can never be stuck by memory writes or goal evaluations: no
  command that adds an effect outside the loop can leave the record without
  room for the run's next turn.
- A live run's record does not fill with finished memory writes over its
  life.
- A write that does not fit is refused before it commits, with a code of
  its own.

## Non-goals

- **Repairing a record that is already over the limit.** None is known to
  exist; the issue was found by reading. A stuck run whose next transition
  records its turn and clears it before it checks the bounds may come free
  under the new drop rule, but nothing here aims for that.
- **Dropping finished effects of other kinds.** A straggler cancel, a
  workflow cancel or a goal evaluation that finishes after its turn keeps
  today's rule. Some have readers of their own (for example the goal view
  shows a failed straggler cancel, #197). A goal evaluation sits inside the
  turn, so a turn waits for it and clears it. It can outlast its turn only
  when sent while the run rests on its result, and one is open at a time.
- **Changing the growth reserve or any acceptance bound.**
- **Changing what an ended run keeps.**

## Anti-goals

- Dropping a write that is still owed anything: an outstanding write, an
  `Indeterminate` write that awaits its reconciliation decision, or a gated
  write whose gate is still open.
- A refusal that commits anything: no effect, no held attempts, no gate, no
  operation-log entry.
- A size check that could itself push the run over the limit.

## Approaches considered

How to keep finished writes from filling the record:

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

How much room a write must leave:

1. **The run's whole growth reserve.** A write is accepted only if the
   record stays within what a new run must fit in to be accepted. This is
   simple and holds by the reserve's own proof. The cost: a large write can
   be refused while a busy turn is in progress, and accepted once the turn
   is recorded.
2. **A separate reserve just for memory writes.** Writes are never refused
   because of the turn. But the published reserve grows, so a new run must
   be smaller to start.
3. **Track exactly how much the current turn can still grow.** This is the
   most permissive option, and the hardest to build and prove.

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

### 3. Commands that add effects outside the loop check for room

`promote_memory`, `append_claim` and `evaluate_goal` each check the record
once, as their last step after recording the effect (and, for a write,
after opening its gate). The record must be at most
`AGENT_RUN_MATERIALIZED_MAX_BYTES − AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`,
the bound acceptance uses (`check_bounds(AGENT_RUN_STATE_GROWTH_RESERVE_BYTES)`).
If it is over, the command is refused and the whole transition is
discarded.

- **Live and ended runs use the same bound** (my call). An ended run records
  no turn, but it still needs room for its decision outbox and for the
  outcomes of effects in flight. The reserve covers both with margin, and
  one rule is simpler to state and prove. The cost: an ended run whose
  record is already past 80 KiB accepts no post-terminal writes.
- **Why the bound is enough.** After an accepted command, the record is at
  most max − reserve. What it can still gain before its next turn is
  recorded (live) or for the rest of its life (ended) is:
  - the rest of the turn's working set and a full decision outbox, which
    the reserve's proof covers;
  - the later growth of each effect in flight: dispatch stamps, attempts,
    fence, error code and reason, and for an evaluation the record its
    cell receives.

  At most eight effects are outstanding, and the reserve already counts a
  tool result for each of eight slots. So the bound holds if each accepted
  command's later growth is at most one slot's share. **The builder must
  measure this.** Extend the reserve tests with the maximal later growth of
  a memory promotion, a claim append and a goal evaluation. If any exceeds
  the share, that command keeps the extra room on top of the reserve. The
  reserve constant does not change.

### 4. The refusal has its own code

A new `AgentRunError` variant carries the measured `bytes` and the `maximum`
it was held to. Its code is **`run-state-no-room`** (my call on the name).

- It is distinct from `run-state-too-large`, which a settle pass can also
  raise after a command committed. The new code says the command did not
  commit.
- It is **retryable**: a re-sent command can succeed once the run's turn is
  recorded, or once its decision outbox drains.
- Like every code, it joins the stable compatibility surface.

### 5. The run bounds each claim evidence reference (my call)

`append_claim` refuses an evidence reference whose serialized JSON is longer
than `AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES`. It measures the way
`CommunalClaimRecord::validate` does (`serde_json::to_vec(reference)`), and
refuses with the existing `ClaimAppendInvalid` (`run-claim-append-invalid`).

Such a claim fails at the store today, after it has spent attempts. Moving
the refusal to the door follows the rule the object-value bound already
states: "enforced here so a refused request never reaches the store". It
also keeps `run-state-no-room` honest. Without it, one oversized claim could
never fit any record, yet would be refused with a retryable code.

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
3. **An ended run keeps its finished writes,** and refuses a write past the
   bound with `run-state-no-room`.
4. **`evaluate_goal` is refused with `run-state-no-room`** past the bound.
5. **A refusal commits nothing:**
   - the record's revision does not move;
   - no effect is recorded, no attempts are held, and no gate opens;
   - the same operation id succeeds once room returns.
6. **Evidence references:** one byte over the bound is refused
   `run-claim-append-invalid`, and a reference exactly at the bound is
   accepted.
7. **The reserve still holds:** the measurement in §3, added to the reserve
   tests.

## Docs

- **`docs/rakka-agents.md`:**
  - when finished memory writes leave a run's record (live runs: when a
    turn is recorded; ended runs: never);
  - the room check and `run-state-no-room`;
  - the evidence bound at the door.
- **`AgentRunCollaborationView::claim_appends`:** its rustdoc says when a
  claim append leaves.
- **`docs/rakka-compatibility.md`, a new issue #259 entry:**
  - the behavior changes: records leave at turn end on live runs; the new
    code; the evidence refusal moves earlier;
  - mixed builds: an older build accepts a write the new one refuses, and
    keeps finished writes the new one drops;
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
- No new durable fields or schema version.
- `scripts/validate.sh` passes before the branch is offered for review.

## Left to the builder

- The error variant's name and field layout (the code is fixed above).
- Which test files the tests live in, and how the reproduction drives a
  write to finish after its turn.
- How the measurement in §3 is structured, within the existing reserve
  tests.
