# Work-gate follow-ups (issues #313, #314, #315, #316)

Date: 2026-12-25. Owner: "dive in with A". Branch `work-gate-follow-ups` off
main `3f65350f`. No plan document: the owner said dive in, as with #318/#319.

## Intent

Four follow-ups filed from PR #312's reviews (issue #305, the deployment work
gate). One is a bug (#313), one is test gaps (#314), one is the fault warning
(#315), and one is doc fixes (#316). One PR.

## #313: a gate fault must not leave a near-full task's handoff stuck

**What happens today.** `RecordHandoff` reads the target's readiness and asks
the work gate before its transition. When the gate faults, the wrapper skips
the inline assignment decision and the transfer commits undecided (#305's
owner ruling B). The transfer is checked against the full 32 KiB bound; the
target's assignment, decided by a later settle pass, is checked against it
again and adds about 2.2 KB (escrow child, assignment, generation). On a task
near the bound the transfer fits and the assignment does not.

It is worse than the issue says: the settle pass propagates the decision's
`task-state-too-large` with `?`, so the whole pass fails every time. The task
stops flushing history and driving what it owes, and every later command on
it answers that error after its own transition commits. Only a cancellation,
settled earlier in the pass, clears it.

A fault is the only path that leaves a handoff undecided. A hold, a readiness
refusal and an exhausted limit all resolve it refused inline.

**Approach (owner picked A).** When the gate faults on a command whose
readiness was read, the wrapper runs the skipped decision on a throwaway copy
of the state, with no gate answer (`AgentWorkAnswer::NotAsked`, the decision
as it was before #305). If that decision fails, the command is refused with
its error and nothing commits, as the inline decision refused it before #305.
If it minted an assignment, the copy must also fit within the bound less a
headroom for the deployment's ceilings: a gate that later says start can
widen the assignment (a cap in every dimension, each attributed to the
deployment, and narrowed limits). A command refused for that headroom answers
`task-state-too-large` too.

Rejected: (B) resolving the handoff refused in the settle pass. Restoring the
source's assignment beside the transfer cell can itself pass the bound,
because nothing checks it there.

**My calls.**
- The rule is the wrapper's, for every command with readiness inputs, not a
  handoff special case. (As built: that is seven commands, not the two this
  note first said; see As built.)
- The headroom is a private constant, held by a test that measures the widest
  deployment start against an agent with no figures of its own. The test does
  not name the constant: it finds the widest handoff a fault lets commit and
  proves the widest start still assigns its target afterwards.
- Out of scope: team claims. A claim's assignment is always decided in a
  later settle pass, never inline, so it never took the inline refusal and a
  gate fault changes nothing for it. Not measured. Also out: the older steps
  that check no bound (a cancellation request, a cap stop).

## #315: the fault warning

- **Tenant.** The warning names the tenant beside the task, agent and origin.
- **Once per task per outage.** The first fault a task meets during an outage
  logs a warning; later ones log at debug. The first usable answer from the
  gate (start or hold, for any task) ends the outage. The counter still counts
  every fault.
- **Where the memory lives (my call).** rakka.host builds a task facade per
  command and drops it, so a limiter on the entity would never limit
  anything. The limiter is keyed by the gate itself: every entity and facade
  wired with the same `Arc` shares one, through a small process-wide registry
  of weak references, pruned as gates drop. The set of tasks warned in one
  outage is bounded (1,024); past that, a task's first fault logs at debug.
- **Not asking when the answer is unused.** A plain `Create` with dependencies
  creates its task blocked, and a blocked task decides nothing, so the gate is
  not asked (and a fault is not counted). `CreateUnlessHeld` is still asked:
  it asks about the creation itself. Other commands on a blocked task are left
  as they are, since whether their transition unblocks it is not known before
  it runs.

## #314: test gaps

As the issue lists them: route `AuthorityFixture::settle`/`try_settle` through
`Fixture::task_store_at`; make `ApplyingHandoffExecutor::over` share the gate
slot; add deployment-cap tests for a team claim's run and an epoch's run;
drive a wake delivery through the scanner with a gate wired; exercise a root
send while a delegated child runs; split
`a_human_owned_create_unless_held_is_not_asked` so each rule is held alone;
name or derive the padding in
`a_verdict_that_crowds_out_the_result_still_decides`.

## #316: docs

As the issue lists them, plus the CHANGELOG and compatibility entries for
#313 and #315.

## As built

- **#313.** The headroom is 1 KiB (`WORK_GATE_CEILINGS_HEADROOM_BYTES`). The
  widest deployment start, measured on 2026-12-25 against an agent with no
  figures of its own, adds 481 bytes to an assignment. The two tests use a
  world with 24 dependencies rather than the maximum of 32, because 32 left no
  room for the widest transfer (about 7.5 KB on a 20.6 KB assigned record).
  At the widest commit a fault allows, the record is 30,145 bytes, and the
  target's assignment under the widest start takes it to 32,225. With no
  headroom the widest test fails at 33,247 bytes.
- **#313's reach.** The final review found the rule covers seven commands:
  `Create`, `CreateUnlessHeld` (which fails during a fault before the check),
  `DeclareDependency`, `RecordDependencyOutcome`, `RecordHandoff`,
  `ActivateGoal` and `ResumeGoal`. A first assignment always fits, since
  admission keeps the reserve for it, so the check meets a handoff or a later
  assignment on a grown record. A test drives a last dependency resolved
  during a fault. Two narrow paths to the same wedge remain (a request the
  agent cannot afford that a zero-capped `Start` later makes affordable, and
  growth after the command commits); they are stated in the compatibility
  notes.
- **#315, changed after the final review.** As first built, any usable
  answer, about any task, ended the outage, so a gate failing for one tenant
  while answering others warned on nearly every fault. The outage is now per
  task: a usable answer ends only its own task's, and a warning stands for 15
  minutes (`WORK_GATE_FAULT_WARNING_WINDOW_MILLIS`), after which a task still
  faulting warns again. The window also drops the names of tasks that ended
  mid-outage, which would otherwise fill the 1,024 bound for good. A test of
  each part fails without it: always warning, no tenant, a log per entity, no
  end to a task's outage, an answer about another task ending it, and no
  window.
- **#314.**
  - The fixture's gate is a shared slot (`WorkGateSlot`), read when each
    driver is built.
  - The epoch's cap test passes its wake through the scanner, but its root is
    human-owned and decides no assignment, so it does not hold the delivery's
    wiring. A separate test does: an agent-owned continuous root whose own
    assignment is held is asked about again by the scanner's delivery.
  - The crowding test's figure is named (`ROOM_LEFT_FOR_THE_RESULT`) and not
    derived from the reserve. Derived from today's 9 KiB reserve, it lets the
    ~7.8 KiB result fit, and the test fails. A compile-time assertion keeps
    it below the reserve.
- **#316.** As listed, and the changelog and compatibility entries for #313
  and #315. `AgentTaskEntityStore::with_work_gate`'s rustdoc linked a private
  method; it now says what the method does instead.
