# Refuse an iterator's lost-generation states (issue #234): design

**Status:** approved approach (owner: scope A, iterators only; approach A, refuse both), short design awaiting approval.
**Issue:** #234. Found in the final review of #71 item 2 (PR #232).
**Size:** a small change. The code is in `crates/rakka-agent-workflow/src/effect_bridge.rs`.

## 1. Why

An iterator with an effect body counts each iteration's re-offers in `AgentGraphLoopInstanceState.effect_generation`. The bridge matches every effect-keyed command against the active iteration's expected id, and treats any other id as a no-op. Schedules mint that id from the iteration's generation.

Suppose a build from before PR #232 is rolled back to after plans with a body were registered, which is outside the compatibility window. Its writes that skip the graph schema gate can drop a re-offered iteration's generation. Back on this build, two states then wait silently:

- **(S1) A command ahead of the iteration.** An `EffectCompleted`, `EffectFailed` or reconciliation decision names the active iteration's effect at a generation above the iteration's. It is fenced as superseded, so the iteration waits for a result that has already arrived.
- **(S2) A schedule onto a listed id.** The node is `Running`, and the id it mints for its active iteration is already in `scheduled_effect_ids`. That is the generation-0 id, whose outbox entry is `Exhausted`. The schedule dedupes onto that entry and puts the node `Waiting` on it, and nothing ever answers.

The owner wants an operator to see an error instead of a silent wait.

## 2. Reachability on this build alone (checked by reading the code at `9e2b5b6e`)

**Neither state arises without the older build's write:**

- **S1.**
  - An iteration's generation only ever rises, through `resume_parked_iteration`.
  - The schedule mints from the state it is handed. Rakka's run core and runtime hand it the stored state, and rakka.host persists a decision before it schedules again.
  - A caller that schedules from a resumed state it has not yet persisted, and crashes in between, leaves a newer entry. That entry's id is never listed, so its command is refused today as `unknown-graph-effect`, not ignored. S1 needs the id to be listed.
- **S2.**
  - A body iterator becomes `Running` again from `Waiting` only in two ways:
    - `complete_iterator_iteration_from_effect`, after which the iteration is no longer active;
    - `resume_parked_iteration`, which bumps the generation first.
  - `start_iterator_iteration_with_item` opens a new index (the highest index plus one), whose id is not listed.
  - The node-level transitions refuse a body iterator.
  - Recovery's re-link writes `Waiting` and the id together.

The build's first tests reproduce both states by dropping the generation from a stored state, as the older build's write does (§6). They fail on today's code before the fix.

## 3. Goals, non-goals, anti-goals

- **Goal:** S1 and S2 on an iterator with an effect body are refused with an error naming what was lost, and the refusal writes nothing.
- **Non-goals:**
  - **Plain effect nodes** (owner: scope A). Their own `effect_generation` has the same hazard, but only after a rollback below #114. They keep today's behaviour.
  - **Repair** (approach B). No generation is restored. The operator sees the refusal, and the run stays where it is.
  - **The third "Not covered" state** in the item 2 compatibility entry, where an older build's recovery links an entry whose iteration start was never persisted. It is left as it is.
- **Anti-goals:**
  - Refusing anything this build reaches on its own.
  - Changing the answer to any command or schedule that is not S1 or S2. That includes:
    - an older generation's late result;
    - an earlier iteration's result;
    - a result with no iteration active;
    - a repeat schedule while waiting, which is the dedupe hit.

## 4. Approaches

- **A: refuse both (chosen).** Refuse S1 before inbox acceptance and S2 before the outbox write.
- **B: repair.** Restore the lost generation from the listed ids. Rejected: it is more code for a state already outside the window, a forged id could move the count, and it goes beyond the ask.
- **C: refuse S1 after acceptance,** inside the existing fence where it is a no-op today. Rejected: it leaves a refused command accepted in the inbox, while checking before acceptance writes nothing and has the state in hand.

## 5. The design

### S1: `effect-generation-ahead`

- **Where it runs.** A new private check, `ensure_generation_not_ahead(plan, state, command)`, is the last check in each of these, immediately before `inbox.accept_command`:
  - `accept_and_apply_effect_completed`;
  - `accept_and_apply_effect_failed`;
  - `accept_and_apply_reconciliation_decision`.
  
  Every existing check before acceptance keeps its place and its answer.
- **When it refuses.** It refuses only when all of these hold. Otherwise it returns `Ok` and today's path answers as before:
  - `validate_plan_state_for_command` passes;
  - the command's effect id is listed on a node (`node_id_for_effect`);
  - that node is an iterator with an effect body;
  - the node has an active, `Running` iteration;
  - the generation read from the id (`effect_generation_of`) is above the iteration's `effect_generation`;
  - the id is exactly the active iteration's id at that generation: `mint_effect` for the loop key `<node>:<index>` and the command's `run_id`, then `effect_identity_for_generation` at the id's generation.
- **What it answers.** `AgentGraphEffectBridgeError::EffectGenerationAhead { node_id, effect_id, iteration_index, generation, current }`, code `effect-generation-ahead`. The message names the effect, the iteration, both generations, and that the iteration's generation is behind ids it has already listed.

### S2: `effect-already-scheduled`

- **Where it runs.** In `schedule_node_effect`, after `effect_from_node_in_state`, and before `ensure_node_can_schedule_effect` and the outbox write.
- **When it refuses.** The node is an iterator with an effect body, its state is `Running`, and its `scheduled_effect_ids` already holds the minted id.
- **What it answers.** `AgentGraphEffectBridgeError::EffectAlreadyScheduled { node_id, effect_id, iteration_index }`, code `effect-already-scheduled`.
- **What it leaves alone.** A `Waiting` repeat of the same id is still admitted (the dedupe hit). `effect_from_node_in_state` is unchanged.

### Both

- **Nothing is written.** A refusal leaves the inbox, the outbox and the graph state unchanged.
- **How callers see it.** Through the run core and runtime the code surfaces unchanged (`AgentRunRuntimeError::GraphEffectBridge` delegates `code()`). rakka.host receives it as `WorkflowError::Actor`, an ordinary error that does not end the run.
- **Plain effect nodes** and body-less iterators never reach either check's refusal.

## 6. Tests

These go in a new file, `crates/rakka-agent-workflow/tests/iterator_generation_refusals.rs`. The "lost generation" fixture drives a body iterator through park, `not-executed` and re-schedule, then sets the active iteration's `effect_generation` back to 0 in the stored state, as the older build's write leaves it.

**Reproductions** (they fail on today's code, where the outcome is a no-op or `Waiting`):
- an `EffectCompleted`, an `EffectFailed`, and a reconciliation decision, each naming the re-offered generation, are each refused with `effect-generation-ahead`;
- in each case the inbox does not record the command and the state is unchanged;
- a schedule after the generation was dropped between the resume and the re-schedule is refused with `effect-already-scheduled`, writes no outbox entry, and leaves the node `Running`.

**Guards** (they pass before and after):
- an older generation's late result is still a no-op;
- an earlier iteration's result is still a no-op;
- a result with no iteration active is still a no-op;
- a `Waiting` repeat schedule is still admitted;
- a decision naming the iteration's current id still applies, and its re-schedule then meets S2;
- a plain effect node with its node generation dropped keeps today's no-op and `Waiting`, which pins scope A.

**One test through `AgentRunCore::schedule_graph_node_effect`** shows that the code reaches a run-core caller.

**Falsification:** remove each check in turn, and loosen each of its conditions in turn (for example `>` to `!=`, or dropping the body-iterator gate). For each change, either a test fails or the change is recorded as equivalent.

## 7. Docs

- **`effect_bridge.rs`:** the module docs ("An iterator with an effect body") and the rustdoc of the three `accept_and_apply_*` functions and of `schedule_node_effect` name the two refusals.
- **`docs/rakka-compatibility.md`:**
  - a new issue #234 entry: behaviour change, two codes, source-breaking for an exhaustive match on `AgentGraphEffectBridgeError`, nothing durable, and mixed builds (an older build still waits silently);
  - the first two "Not covered" bullets of the item 2 entry gain a pointer saying this build now refuses those states.
- **`CHANGELOG.md`:** an Unreleased entry.

## 8. Left to the builder

- The exact message text.
- How the tests reach the inbox and outbox to show that nothing was written.
- Whether the fixture drops the generation through serde (`skip_serializing_if` already omits zero) or by setting the field.
