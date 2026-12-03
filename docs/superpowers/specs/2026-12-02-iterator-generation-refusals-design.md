# Refuse an iterator's lost-generation states (issue #234): design

**Status:** approved (owner: scope A, iterators only; approach A, refuse both). Built; see §9 "As built".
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

## 9. As built

Built natively on 2026-12-02 (owner: "go with native"), from `main` at `9e2b5b6e`.

**Commits:**
- `1d327ded`: the design.
- `aec75861`: the plan.
- `b71eaa4e`: `effect-generation-ahead` (Task 1).
- `a00beba1`: `effect-already-scheduled` (Task 2).
- `ffa7ce9f`: the docs and a strengthened test (Task 3).

**Where the build differs from §5 and §6:**
- **Test placement.** The tests are in `crates/rakka-agent-workflow/tests/iterator_body.rs`, under "a lost generation (issue #234)", not in a new file. The fixtures they need already live there, about 500 lines that a new file would have to copy. The plan recorded this before the build.
- **A finding beyond §1.** A re-schedule onto the lost generation does not always wait silently. Compaction (`WorkflowState::compact`, which an application may run on its stored workflow state; no Rakka or rakka.host path calls it) can remove an `Exhausted` entry and its dedupe key. Once it has, today's schedule writes a new generation-0 entry and sends that call again. The S2 check runs before the outbox write, so it refuses there too and writes no entry. `a_schedule_onto_a_dropped_generation_writes_no_entry_once_its_entry_is_gone` pins this. No durable compaction call exists on the inbox, so the test uses an inbox that never held the entry to stand for one whose entry was removed. The compatibility entry and the changelog say so.
- **The body-iterator gates are redundant today.** In both checks the active-iteration lookup already enforces scope A: only an iterator has loop instances, a body-less iterator lists no effect, and `effect_from_node_in_state` refuses a body-less iterator before S2 runs. The gates are kept because they state the scope where it is read. Mutations M4 and M9 therefore survive as equivalent.
- **Helpers the plan does not name:** `park_on`, `plain_resumed`, `assert_ahead`, `assert_already_scheduled` and `revision`. They factor steps the plan spells out.

**Falsification.** Each mutation was applied alone to `effect_bridge.rs`, followed by `cargo test -p rakka-agent-workflow --test iterator_body`. The file was restored and touched after each.

| Mutation | Tests failed |
|---|---|
| M1: S1 removed from the completion path | 1 |
| M2: S1 removed from the failure path | 1 |
| M3: S1 removed from the decision path | 1 |
| M4: S1's body-iterator gate dropped | 0: equivalent (above) |
| M5: S1's `>` becomes `!=` | 1 (the re-offer test's generation-0 no-op) |
| M6: S1's identity match dropped | 1 (the earlier iteration's late duplicate) |
| M7: S1 after acceptance (completion path) | 1 (revision unchanged) |
| M8: S2 removed | 4 |
| M9: S2's body-iterator gate dropped | 0: equivalent (above) |
| M10: S2's `Running` condition dropped | 2 (including the idempotent repeat) |
| M11: S2 after the outbox write | 0 at first; 1 after the compacted-entry test was added |
| M12: S2's listed condition dropped | 32 |
| M13: S1's plan-check fall-through dropped (final review I1) | 0 at first; 1 after `a_dropped_generation_under_another_plan_id_answers_the_plan_mismatch` was added |
| M14: S1 moved before the blank-cause check (final review M1) | 0: the order is unpinned (deferred minor) |

**Validation:**
- `scripts/validate.sh` at `ffa7ce9f` exited 0 (`VALIDATE_EXIT=0`), with 6,414 tests passing across 554 test binaries and no failure or warning. That is 12 more tests than at `9e2b5b6e`: the 12 added here.
- Clippy is clean under rustup's stable 1.100.0 on `rakka-agent-workflow` (exit 0), and under Homebrew's toolchain inside `validate.sh`. The `homepage` warnings printed with the stable run come from Cargo about two example manifests this branch does not touch.

**Rulings made while building** (from the ledger):
- **No separate worktree.**
- **The extra test helpers** (above).
- **The node re-read in the S2 check.** `ensure_iteration_effect_not_listed` re-reads the node. The errors it could raise there (`unknown-graph-node`, `missing-graph-node-state`) are already raised the same way by `effect_from_node_in_state` just before, so it gives no new answer.
- **The redundant gates are kept** (above).
- **M11 was killed by the compacted-entry test,** which brought the finding above to light.

**Final review** (Fable, fresh context, on `9e2b5b6e..31523098`): no Critical issues. The reviewer did not reach either state on this build alone, and found no changed answer.
- **I1 fixed:** the plan-mismatch test changed the fingerprint, which changes the minted id, so it never relied on the fall-through. A test that changes only `plan_id` now pins it (M13).
- **Four doc sentences corrected** (re-graded from Minor, because each is a claim a reader acts on):
  - compaction is the application's, not a Rakka path;
  - an `Exhausted` entry is "already spent", not "already ran";
  - only `effect-generation-ahead` names generations;
  - rakka.host keeps the message, not the code, and the three commands have no run-core entry point.
- **Deferred:** the blank-cause ordering is unpinned (M14).
- **After the fixes,** `scripts/validate.sh` exited 0 with 6,415 tests passing across 554 binaries: one more than before, the plan-id test.
