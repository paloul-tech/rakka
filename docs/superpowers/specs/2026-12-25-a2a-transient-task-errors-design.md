# A2A sends: transient task errors retry, an ended task refuses (issues #307, #299)

Short design, approved by the owner 2026-12-25. Small change: two executors in
`crates/rakka-a2a/src/agents/` (`delegation.rs`, `handoff.rs`), their tests,
and docs.

## Intent

The in-process A2A senders (`A2AAgentDelegationSendExecutor`,
`A2AAgentHandoffSendExecutor`) turn a task entity's answer into a finding for
the source run. Two answers are sorted wrong:

- **#307.** A failed read of the assignee agent's durable state
  (`task-agent-read-failed`) commits nothing and may pass a moment later, yet
  both senders settle it as a definitive `Refused`. A delegation or handoff
  ends for good over a blip. A task-store failure on the same send is already
  retried, so the two stores disagree.
- **#299.** A handoff sent to a task that has already ended is answered
  "retry" (`handoff-unrecorded`) while the task's history sink is down,
  because the ended task's settle pass fails with a store error and the probe
  never treats "absent" as final. The budget spends and the source run parks
  `Indeterminate` for a person, over a transfer the task's own record shows
  could never happen. When the pass meets a history conflict instead, the
  refusal is right but carries `task-history-conflict`, not `task-terminal`.

## Goals

1. `task-agent-read-failed` is retryable in both senders (#307).
2. `task-history-backlog` is retryable in both senders too: a full history
   outbox while the sink is down, which the task entity itself calls a fault,
   not a refusal (owner: "include it").
3. A handoff to an ended task that provably never recorded this handoff gets
   the definitive `Refused { code: "task-terminal" }`, whatever the task's
   settle pass met: a store error or a history conflict (#299).
4. The rustdoc of both `finding_for_error` functions ("store and read failures
   become retryable") becomes true.

## Non-goals

- No change to the run side: a spent retryable send ends as one does today. A
  delegation's parent run winds down; a handoff's source run parks behind its
  reconciliation checkpoint when more than one attempt was spent (#107's
  rule). That is how a task-store outage already ends, and the issue asks for
  exactly this (#307 proof 3).
- No change to the task entity (`rakka-agent`), the wire surface, the work
  gate (`WorkGate` never reaches these senders: only `CreateUnlessHeld` returns
  it, and `rakka-a2a` never sends one), or `finding_for_committed_send`.
- No other task error changes class. `task-history-conflict` on an open task
  stays a refusal after the probe, as today.

## Anti-goals

- A sender must never answer `Refused` for a handoff whose transfer may be
  pending or accepted. Resuming the source beside a live or finished
  transfer is the ambiguity the specification forbids. (Corrected from "may
  have been recorded": see As built.)
- No new public API.

## Approaches

- **Picked: one shared check in `rakka-a2a`, plus a terminal answer in the
  handoff probe.** Retries use the send's existing attempt budget (default 3).
- Rejected: retry a few times inside one attempt, then refuse as today.
  Anything longer than a few seconds still ends in a permanent refusal, the
  sender holds the dispatcher meanwhile, and the issue chose the budget.
- Rejected: a public "safe to retry" method on `AgentTaskError`. It would add a
  compatibility commitment for one caller crate, which already owns this
  sorting (`task_error_is_ambiguous`).
- Rejected: #299's wording as written ("an ended task whose record names no
  transfer under this handoff"). The task materializes only its latest
  transfer, so a later hop can hide an earlier, recorded one from this
  handoff; in that narrow race the sender would refuse a transfer that
  happened.

## Design

**The shared check (#307, backlog).** Beside `task_error_is_ambiguous` in
`handoff.rs`, a second `pub(super)` predicate, `task_error_is_transient`:
`AgentTaskError::AgentRead { .. }` and `AgentTaskError::HistoryBacklog { .. }`.
Its doc says why it is separate: nothing committed on this attempt, so it is
not "ambiguous" (a write that may have landed), but the fault may pass, and
the derived deduplication key makes a re-send safe. Both `finding_for_error`
functions return `Err(AgentDispatchError::Invocation { code: error.code(), .. })`
for an error either predicate accepts. `error_is_retryable` (the ambiguous
branch's gate) is unchanged, so a transient error still takes each executor's
task-error branch: the delegation sender reads the child at its derived
address first (a child it owns converges), and the handoff sender probes
first (a recorded transfer answers `Recorded`). Only then does the error's own
reading stand, now retryable.

**The terminal answer (#299).** In `A2AAgentHandoffSendExecutor::probe`, after
the arm for a cell naming this handoff (`Recorded`) and before the foreign
unresolved-transfer arm (`Conflict`): when `snapshot.status.is_terminal()` and
this handoff can't have been recorded, answer
`Ok(Some(AgentA2aHandoffFinding::Refused { code: "task-terminal", message, reason: None }))`.

"Can't have been recorded" is read from durable facts only:

- the task holds no handoff cell; or
- the cell names another handoff, and that hop's
  `source_assignment.generation` is not later than this record's
  `source_generation`.

Why that holds: recording this handoff writes a cell whose source generation
is this record's. Any later hop that replaces it is made from a later
generation (the target's, or a reassignment's, minted after this one). So a
cell from an earlier or equal generation that isn't this handoff means this
handoff was never recorded; and an ended task records nothing new. A cell from
a later generation keeps today's answer (`Ok(None)`, or `Conflict` when
unresolved): the sender can't prove this hop never landed.

The message is the task's own terminal wording,
`AgentTaskError::Terminal { status }.to_string()` ("the task is {status} and
accepts no further transition"), so the source sees the same text as when the
sink is up.

Both callers already use the probe's answer:

- the ambiguous branch returns any `Ok(Some(finding))` as is;
- the task-error branch must accept a probe `Refused` as well as `Recorded`:
  `Recorded` → `Recorded`; the terminal `Refused` → it; anything else → the
  error's own reading. That is what turns the history-conflict case's
  `task-history-conflict` into `task-terminal`.

## Tests (through the real executors, in `crates/rakka-a2a/tests/`)

- #307: a delegated child whose assignee agent read fails once: the first
  send is retryable with `task-agent-read-failed`, and the re-send creates
  the child. The same for a handoff's target: the re-send records the
  transfer. A read that keeps failing answers retryable on every attempt,
  never `Refused`.
- Backlog: a handoff to an open task whose history outbox is full while its
  sink is down answers retryable `task-history-backlog`; once the sink is
  back, the re-send records the transfer.
- #299: a handoff to an ended task that owes rows, with the sink down, answers
  `Refused { task-terminal }` on the first attempt; the owed rows are
  published once the sink is back. The history-conflict case answers
  `task-terminal`. An open task under the same outage still answers
  `Recorded`.
- The generation rule: an ended task whose cell names a later hop than this
  handoff's does not refuse (it stays retryable through the ambiguous branch).
- Falsify each guard: drop each predicate arm, drop the terminal arm, drop
  the generation condition, and drop the task-error branch's `Refused`
  acceptance. Each must fail a named test.

## Docs

- `CHANGELOG.md`, Unreleased, Fixed: #307 (with the backlog) and #299, marked
  as a behaviour change. A lasting agent-store outage, or a full history
  outbox that outlasts the budget, now ends as a spent send (parent winds
  down; handoff source parks) where it used to end as a refusal the run
  carried on from.
- `docs/rakka-compatibility.md`: the "Rakka's in-process sends do both" list
  under #277's entry gains the two transient codes and the ended-task
  refusal.
- The executors' rustdoc and inline comments that name "an agent read that
  fails" as a refusal.

## Left to the builder

- How to make the agent read fail once in a test: a wrapper around the
  fixture's `DurableStateStore<AgentEntityState>` that fails reads of one
  agent id while a switch is on is the likely shape. Other agent reads in the
  fixture must keep working.
- How to fill the history outbox (64 rows; refused below 19 rows of headroom):
  drive transitions while the sink is down, or seed durable state if that is
  impractical.
- How to build a task whose latest hop is later than the sent handoff's
  generation.
- Test names and file placement (beside the #277 tests in
  `collaboration_surface.rs` and `handoff_surface.rs` is the obvious home).

## As built (2026-12-25)

- **Correction: `task-history-backlog` cannot happen on a task.** Its only producer, `require_history_headroom` in `crates/rakka-agent/src/task.rs`, refuses only after a flush that succeeded. A successful flush clears every pending row. A sink that fails makes the flush return its own error first: `Persistence`, already retried, or `HistoryConflict`. So "a handoff to an open task with a full outbox while the sink is down" was already retried (as `handoff-unrecorded`), not refused, and the owner's "include it" rested on my wrong claim. The arm stays, since it commits nothing, the entity calls it a fault, and it guards a future producer. A unit test of each `finding_for_error` holds it, in place of the planned test through the executor.
- **Tests that need a particular transfer cell write it into a really ended task's durable record.** That covers the generation boundary, a cell naming this handoff, and an unresolved transfer. The ended task itself comes from a real path: a cancel with the sink up, then the source run's end applied with the sink down. That leaves it `Cancelled` with one row owed and no cell, the world #299 measured.
- **The arm order before `Recorded` is not load-bearing.** The terminal condition excludes a cell naming this handoff by itself. Falsified: with that self-exclusion removed and the arm moved first, the "cell names this handoff" test fails.
- Review Focus 2 (an ended task with a full outbox) takes the outage test's path, since the failed flush answers `Persistence`, so it has no separate test.
- **Correction from the final review: a spent delegation send does not wind its parent down.** Every committed delegation joins the run's fan-out group, and a failed or exhausted member send is a fan-in disposition the coordinator survives (`run.rs`, the `A2aSendCall` failure arm). So for delegations #307 has only an upside, and the Non-goals' "a delegation's parent run winds down" was wrong. The behaviour change is the handoff source's park alone. Two facts the CHANGELOG now carries:
  - the dispatcher waits nothing between attempts by default (`retry_backoff_ms` 0);
  - `task-agent-read-failed` also covers an agent record this build's schema policy refuses.
- **Correction from the final review: the generation rule's proof.** The design said any hop replacing this one is made from a later generation. A refused hop restores its source at the *same* generation (`resolve_handoff_refusal`), and the source's next handoff then replaces the cell from that generation. So in the equal-generation case the send was never recorded, *or recorded and refused*. My ruling: keep `<=` and state what is provable, that the ended task holds no pending or accepted transfer under the send. That meets the anti-goal's purpose: never resume the source beside a live or finished transfer. The anti-goal now reads "a handoff whose transfer may be pending or accepted", not "may have been recorded". Pinned by `an_ended_task_refuses_a_handoff_it_recorded_and_refused`, built over real paths, which fails under `<`. The alternative, `<` plus "no cell", would keep #299's retry-then-park for an ended task whose cell is another hop from the same generation.
- **The Review Focus 3 test was rebuilt.** The first version passed without meeting an agent-read error: the child was assigned when it was created, and the read it met was the terminated-agent check, which swallows a failed read. The child is now created while its assignee is not instantiated, so the re-send's pass reads the assignee and fails. The test fails when the delegation branch skips the read of the child for a transient error.
