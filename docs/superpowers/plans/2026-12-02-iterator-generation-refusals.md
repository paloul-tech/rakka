# Refuse an Iterator's Lost-Generation States Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An iterator with an effect body refuses two states, instead of waiting silently:
- a command naming its active iteration at a higher generation than the iteration's (`effect-generation-ahead`);
- a schedule onto an id the node already lists while it is `Running` (`effect-already-scheduled`).

**Architecture:** Two private checks in `crates/rakka-agent-workflow/src/effect_bridge.rs`.
- **S1.** `ensure_generation_not_ahead` is the last check before `inbox.accept_command` in the three effect-keyed `accept_and_apply_*` functions. It refuses only a positively identified S1 state; anything else falls through to today's path.
- **S2.** A body-iterator check in `schedule_node_effect` runs before `ensure_node_can_schedule_effect` and the outbox write.
- **Errors.** There are two new `AgentGraphEffectBridgeError` variants. Plain effect nodes and body-less iterators are untouched.

**Tech Stack:** Rust 1.88 workspace, tokio tests, `rakka-agent-workflow`, and `rakka-workflow` (inbox/outbox store).

**Spec:** `docs/superpowers/specs/2026-12-02-iterator-generation-refusals-design.md`

## Global Constraints

- **Scope A:** only an iterator whose policy declares a body kind (`body_kind(node).is_some()`). Plain effect nodes keep today's no-op and `Waiting`.
- **Approach A:** refuse, never repair. No generation is restored, and a refusal writes nothing to the inbox, the outbox or the graph state.
- **Codes:** `effect-generation-ahead` and `effect-already-scheduled` (kebab-case, like every bridge code). They are stable once shipped.
- **Every answer that is not S1 or S2 stays as it is today, including when it is given.**
  - Each existing check before acceptance keeps its place.
  - Each error after acceptance is still answered after acceptance.
- **No durable change:** no schema version, field or status.
- **Workspace lints:** `missing_docs` applies, and `clippy -D warnings`. Each new variant carries a doc comment.
- **MSRV 1.88.**
- **Validation** is `scripts/validate.sh > <scratchpad>/validate.log 2>&1; echo "VALIDATE_EXIT=$?"`. Capture the exit code, never pipe it into `tail`.
- **Clippy is also run under rustup's current stable** (CI floats on `stable`): `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" CARGO_TARGET_DIR=target/stable-clippy cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings`, then `rm -rf target/stable-clippy`.
- **Test placement (a deviation from spec §6).** The tests go in `crates/rakka-agent-workflow/tests/iterator_body.rs`, in a new section headed `// ---- a lost generation (issue #234) ----`. Spec §6 names a new file, but every fixture these tests need lives in `iterator_body.rs` (about 500 lines: `body_plan`, `sibling_plan`, `running`, `park_iteration`, the core helpers, and more). Record this in §9 "As built".
- **`cargo clean` between tasks** (the owner's disk rule).

## Review Focus

1. **A reconciliation `Abandon` naming a higher generation is refused like `NotExecuted`.** It is not mistaken for the blank-cause refusal, whose check runs earlier and keeps its answer. Pinned in Task 1.
2. **An `EffectFailed` with disposition `Reconcile` naming a higher generation whose entry is still live** answers `graph-effect-not-terminal`, because the existing check comes first. Pinned in Task 1.
3. **A late duplicate of an earlier iteration's re-offered completion,** arriving while a later iteration is active at generation 0, is still a no-op. Its generation is higher, but its loop key is not the active iteration's. This is reachable on this build. Pinned in Task 1.
4. **A command on a dropped state, sent with a plan whose fingerprint differs from the state's,** still answers `graph-plan-state-mismatch`. The new check falls through rather than answering first. Pinned in Task 1.
5. **A plain effect node with its node generation dropped** keeps today's no-op for the higher-generation result and today's `Waiting` on the re-schedule (scope A). Pinned in Tasks 1 and 2.

---

### Task 1: refuse a command ahead of its iteration (`effect-generation-ahead`)

**Files:**
- Modify: `crates/rakka-agent-workflow/src/effect_bridge.rs`. This touches:
  - `AgentGraphEffectBridgeError` with its `code()` and `Display`;
  - `accept_and_apply_effect_completed`;
  - `accept_and_apply_effect_failed`;
  - `accept_and_apply_reconciliation_decision`;
  - a new private `ensure_generation_not_ahead`.
- Test: `crates/rakka-agent-workflow/tests/iterator_body.rs`, new section.

**Interfaces:**
- Consumes these, all in the file already: `node_id_for_effect`, `ensure_known_node`, `body_kind`, `active_body_iteration`, `iteration_loop_key`, `mint_effect`, `effect_identity_for_generation`, `effect_id_for`, `effect_generation_of`, `validate_plan_state_for_command`.
- Produces:
  - `AgentGraphEffectBridgeError::EffectGenerationAhead { node_id: AgentCompiledNodeId, effect_id: AgentEffectId, iteration_index: u32, generation: u32, current: u32 }`, with code `"effect-generation-ahead"`;
  - test helpers `drop_iteration_generation(state: AgentGraphRunState, index: u32) -> AgentGraphRunState`, `drop_node_generation(state: AgentGraphRunState, node: &str) -> AgentGraphRunState` and `reoffered(..)`. Task 2 reuses all three.

- [ ] **Step 1: Write the failing tests**

First, the helpers:
- `drop_iteration_generation` sets that loop instance's `effect_generation` to 0.
- `drop_node_generation` sets that node state's `effect_generation` to 0.

Each has a doc line saying it leaves the state as an older build's re-encode does.

Next, `async fn reoffered(bridge, plan, run_id, inbox) -> (AgentEffectId, AgentEffectId, AgentGraphRunState)`:
1. `park_iteration` for index 0.
2. A `NotExecuted` decision naming the generation-0 id.
3. A schedule of generation 1, the `;gen=1` id.

It returns `(gen0_id, gen1_id, waiting)`, where `waiting` is the state waiting on `gen1_id` with nothing dropped. Each test applies `drop_iteration_generation(.., 0)` itself.

Then the tests (`body_plan(AgentCompiledNodeKind::ToolCall, 3)` unless stated otherwise):

- **`a_completion_of_a_dropped_generation_is_refused_and_writes_nothing`.** On `drop_iteration_generation(waiting, 0)`:
  - Record `before = inbox.inner().revision().unwrap()`.
  - Send `accept_and_apply_effect_completed` with `completed(.., "cmd-ahead-complete", &gen1_id, "late")`.
  - Expect an error: `error.code() == "effect-generation-ahead"`, and `matches!(error, EffectGenerationAhead { iteration_index: 0, generation: 1, current: 0, .. })`, with `effect_id == gen1_id` and `node_id == "iterate"`.
  - Assert `inbox.inner().revision().unwrap() == before`.
- **`a_failure_of_a_dropped_generation_is_refused`.** The same for `accept_and_apply_effect_failed` with disposition `Exhausted`, code `effect-generation-ahead`, revision unchanged.
- **`a_decision_on_a_dropped_generation_is_refused`.**
  - From `waiting`: `exhaust(gen1_id)`, park with a `Reconcile` failure naming `gen1_id`, then `drop_iteration_generation(.., 0)`.
  - A `NotExecuted` decision naming `gen1_id` is refused with `effect-generation-ahead`.
  - So is an `Abandon { error_code: "abandoned-by-operator" }` naming `gen1_id` (Review Focus 1).
  - The revision is unchanged after each.
- **`a_reconcile_failure_ahead_of_a_live_entry_answers_not_terminal_first`.** On `drop_iteration_generation(waiting, 0)`, where the `gen1_id` entry is still `Pending`, a `Reconcile` failure naming `gen1_id` answers `graph-effect-not-terminal` (Review Focus 2).
- **`a_late_duplicate_of_an_earlier_iterations_re_offered_effect_stays_a_no_op`** (Review Focus 3). No drop.
  1. Park iteration 0.
  2. Apply `NotExecuted`.
  3. Schedule generation 1.
  4. Complete it with `cmd-gen1`.
  5. `start_iteration(.., 1)` and schedule.
  6. Send a completion of iteration 0's `gen1_id` under a new command id, `cmd-gen1-late`.

  Expect `Ok`, with `changed_node_ids` empty and the state unchanged.
- **`a_dropped_generation_under_another_plan_answers_the_plan_mismatch`** (Review Focus 4).
  - Take a clone of the plan with `plan_fingerprint = AgentCompiledPlanFingerprint::new("sha256:other")`.
  - Send a completion of `gen1_id` on `drop_iteration_generation(waiting, 0)`.
  - It answers `graph-plan-state-mismatch`.
- **`a_plain_node_with_a_dropped_generation_keeps_todays_no_op`** (Review Focus 5). Use `sibling_plan()` with `running(&plan, &["iterate", "sibling"])`.
  1. Schedule `sibling` with `request_for(run_id, "sibling", ..)`.
  2. `exhaust` its entry, then park it with a `Reconcile` failure.
  3. Apply `NotExecuted`, so the node is at generation 1.
  4. Schedule generation 1.
  5. `drop_node_generation(.., "sibling")`.
  6. Send a completion of the `;gen=1` id.

  Expect `Ok` with `changed_node_ids` empty, as today.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p rakka-agent-workflow --test iterator_body -- dropped`
Expected: a compile error, no variant `EffectGenerationAhead`.

Then add only the variant, with its doc comment, `code()` arm and `Display` arm (Step 3's first bullet), and run again.
Expected: the three refusal tests fail because `expect_err` got `Ok`, today's silent no-op. The four guard tests pass. Record this run in the ledger.

- [ ] **Step 3: Implement**

- **The variant** (added in Step 2). Add `EffectGenerationAhead { .. }` to `AgentGraphEffectBridgeError` with a doc comment and field docs.
  - `code()` returns `"effect-generation-ahead"`.
  - `Display` names the effect, the iterator node, the iteration index and both generations. It says the iteration's generation is behind an id the node already lists.
- **The check.** Add `fn ensure_generation_not_ahead(plan: &AgentCompiledExecutionPlan, state: &AgentGraphRunState, command: &AgentCommand) -> AgentGraphEffectBridgeResult<()>`. It answers `Err(EffectGenerationAhead)` only when every condition below holds, and returns `Ok(())` at the first one that fails, including any error from a helper it calls:
  1. the command is `EffectCompleted`, `EffectFailed` or `GraphReconciliationDecided`, so it has an `effect_id`;
  2. `validate_plan_state_for_command(plan, state)` is `Ok`;
  3. `node_id_for_effect(state, effect_id)` is `Ok`;
  4. that node is in the plan and `body_kind(node).is_some()`;
  5. `active_body_iteration(state, &node_id)` is `Some(iteration)`;
  6. `effect_generation_of(effect_id) > iteration.effect_generation`;
  7. `effect_id_for(&effect_identity_for_generation(&mint_effect(plan, node, &command.metadata.run_id, &iteration_loop_key(&node_id, iteration.iteration_index), None)?.generation_zero_identity, generation)) == *effect_id`.
- **The call sites.** Call it as the last statement before `inbox.accept_command(..)` in each of the three `accept_and_apply_*` functions, after every existing check before acceptance.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p rakka-agent-workflow --test iterator_body > <scratchpad>/t1.log 2>&1; echo EXIT=$?`
Expected: `EXIT=0`. All of `iterator_body` passes, including the existing re-offer, duplicate and recovery tests.

Then run: `cargo test -p rakka-agent-workflow --test effect_bridge --test graph_scheduler --test run_core > <scratchpad>/t1-wide.log 2>&1; echo EXIT=$?`
Expected: `EXIT=0`.

- [ ] **Step 5: Clippy and commit**

Run: `cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings`
Expected: clean.

```bash
git add crates/rakka-agent-workflow/src/effect_bridge.rs crates/rakka-agent-workflow/tests/iterator_body.rs
git commit -m "Refuse a command ahead of its iteration's generation (issue #234)"
```

### Task 2: refuse a schedule onto a listed id (`effect-already-scheduled`)

**Files:**
- Modify: `crates/rakka-agent-workflow/src/effect_bridge.rs`. This touches `AgentGraphEffectBridgeError`, `schedule_node_effect` and a new private `ensure_iteration_effect_not_listed`.
- Test: `crates/rakka-agent-workflow/tests/iterator_body.rs`, the same section.

**Interfaces:**
- Consumes these from Task 1: `drop_iteration_generation`, `drop_node_generation`, `reoffered`.
- Produces `AgentGraphEffectBridgeError::EffectAlreadyScheduled { node_id: AgentCompiledNodeId, effect_id: AgentEffectId, iteration_index: u32 }`, with code `"effect-already-scheduled"`.

- [ ] **Step 1: Write the failing tests**

- **`a_schedule_onto_a_dropped_generation_is_refused_and_writes_nothing`.**
  1. Run `park_iteration` for index 0.
  2. Apply `NotExecuted`, so the node is `Running` with the iteration at generation 1.
  3. `drop_iteration_generation(.., 0)`.
  4. Record the revision, then schedule.

  Expect an error with `code() == "effect-already-scheduled"`, `matches!(error, EffectAlreadyScheduled { iteration_index: 0, .. })`, and `effect_id` equal to the generation-0 id. Assert the revision is unchanged.
- **`a_decision_on_the_dropped_state_applies_and_its_re_schedule_is_refused`.**
  1. Start from `reoffered`'s `waiting`.
  2. `exhaust(gen1_id)`, then park with `Reconcile` naming `gen1_id`.
  3. `drop_iteration_generation(.., 0)`.
  4. Send a `NotExecuted` decision naming the generation-0 id, which is now the active expected id. It applies: the node is `Running` and the iteration is at generation 1.
  5. Schedule.

  Expect `effect-already-scheduled`, because the `;gen=1` id is listed.
- **`a_plain_node_with_a_dropped_generation_keeps_todays_wait`** (Review Focus 5). Use `sibling_plan()`.
  1. Schedule `sibling`, `exhaust` its entry and park it.
  2. Apply `NotExecuted`, so the node is `Running` at generation 1.
  3. `drop_node_generation(.., "sibling")`.
  4. Schedule.

  Expect `Ok`, the acceptance `is_duplicate()`, and `sibling` `Waiting` on the generation-0 id, as today.
- **`the_core_surfaces_a_schedule_onto_a_dropped_generation`.**
  1. `core_with_iterator_started`.
  2. `core_schedule_iteration(.., 0)`.
  3. `core_park`.
  4. Apply `NotExecuted` through the bridge on `core.parts_mut()` and `persist`.
  5. `persist(core, drop_iteration_generation(graph_of(..), 0), ..)`.
  6. `core.schedule_graph_node_effect(&plan, request(..))`.

  Expect an error whose `code() == "effect-already-scheduled"`.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p rakka-agent-workflow --test iterator_body -- dropped`
Expected: a compile error, no variant `EffectAlreadyScheduled`.

Then add only the variant (Step 3's first bullet) and run again.
Expected: the three S2 refusal tests fail because they got `Ok`: the node goes `Waiting` on the `Exhausted` entry, which is today's silent wait. The plain-node pin passes. Record this run.

- [ ] **Step 3: Implement**

- **The variant** (added in Step 2). Add `EffectAlreadyScheduled { .. }` with docs.
  - `code()` returns `"effect-already-scheduled"`.
  - `Display` names the node, the iteration index and the effect id. It says the iteration is running while its effect is already listed.
- **The check.** Add `fn ensure_iteration_effect_not_listed(plan, state, node_id, effect_id) -> AgentGraphEffectBridgeResult<()>`. It answers `Err(EffectAlreadyScheduled)` only when all of these hold:
  - the node is a body iterator;
  - its state is `Running`;
  - `scheduled_effect_ids` contains `effect_id`;
  - an active iteration exists (it does, because `effect_from_node_in_state` refused otherwise; take its index).
- **The call site.** In `schedule_node_effect`, call it right after `effect_from_node_in_state`, before `ensure_node_can_schedule_effect` and `inbox.schedule_effect`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test -p rakka-agent-workflow --test iterator_body --test effect_bridge --test run_core --test dispatcher_fleet > <scratchpad>/t2.log 2>&1; echo EXIT=$?`
Expected: `EXIT=0`, including `a_repeated_schedule_of_the_active_iteration_is_idempotent` (the `Waiting` dedupe).

- [ ] **Step 5: Clippy and commit**

Run: `cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings`
Expected: clean.

```bash
git add crates/rakka-agent-workflow/src/effect_bridge.rs crates/rakka-agent-workflow/tests/iterator_body.rs
git commit -m "Refuse a schedule onto an iteration's listed effect (issue #234)"
```

### Task 3: docs, falsification, validation, as built

**Files:**
- Modify:
  - `crates/rakka-agent-workflow/src/effect_bridge.rs` (docs only);
  - `docs/rakka-compatibility.md`;
  - `CHANGELOG.md`;
  - `docs/superpowers/specs/2026-12-02-iterator-generation-refusals-design.md` (append §9 "As built").

**Interfaces:** consumes Tasks 1 and 2's variants and codes.

- [ ] **Step 1: Rustdoc**
  - **The module docs**, section "An iterator with an effect body": in the "Its commands" bullet, add that a command naming the active iteration at a higher generation is refused with `effect-generation-ahead` before acceptance. Add a bullet saying a schedule while `Running` onto an id the node already lists is refused with `effect-already-scheduled`.
  - **The rustdoc** of the three `accept_and_apply_*` functions and of `schedule_node_effect` names its refusal.

- [ ] **Step 2: Compatibility and changelog**
  - **A new entry in `docs/rakka-compatibility.md`, "Issue #234 …",** placed before "Run the default compatibility matrix:". It covers:
    - what was wrong;
    - what changes, with both codes and where each check runs;
    - that nothing durable changes;
    - that the change is source-breaking, for an exhaustive `match` on `AgentGraphEffectBridgeError`;
    - what a host meets (an error, not an ended run);
    - mixed builds: an older build still waits silently, and a rollback undoes nothing.
  - **The issue #71 item 2 entry's first two "Not covered" bullets** each gain a clause: "from issue #234 on, this build refuses that state (`effect-generation-ahead` / `effect-already-scheduled`) instead of waiting".
  - **`CHANGELOG.md`:** an Unreleased bullet with a source-breaking line.

- [ ] **Step 3: Falsification**

Back up `effect_bridge.rs`. Apply each mutation alone, run `cargo test -p rakka-agent-workflow --test iterator_body`, `touch` the source after restoring, and record which tests fail:

| Mutation | Expected to fail |
|---|---|
| M1: remove the check from the completion path | the completion refusal |
| M2: remove it from the failure path | the failure refusal |
| M3: remove it from the decision path | the decision refusal |
| M4: drop the body-iterator gate in S1 | the plain-node no-op pin |
| M5: `>` becomes `!=` in S1 | the re-offer test's generation-0 no-ops |
| M6: drop the identity match in S1 | the earlier-iteration duplicate |
| M7: run S1 after `accept_command` | a revision-unchanged assertion |
| M8: remove the S2 check | the S2 refusal and the core test |
| M9: drop the body-iterator gate in S2 | the plain-node wait pin |
| M10: drop the `Running` condition in S2 | the idempotent repeat |
| M11: run S2 after `inbox.schedule_effect` | S2's revision assertion |

A mutation that no test catches is strengthened against, or recorded as equivalent with the reason.

- [ ] **Step 4: Validate**

Run: `scripts/validate.sh > <scratchpad>/validate.log 2>&1; echo "VALIDATE_EXIT=$?"`
Expected: `VALIDATE_EXIT=0`. If the one-shot workspace test is killed, re-run per crate.

Then run the stable-toolchain clippy from Global Constraints.
Expected: clean.

- [ ] **Step 5: As built, and commit**

Append §9 "As built" to the spec. It lists:
- the commits;
- the test placement deviation;
- the falsification table with results;
- the validation exit code and test count;
- every place the code differs from §5.

```bash
git add -A crates/rakka-agent-workflow/src/effect_bridge.rs docs/rakka-compatibility.md CHANGELOG.md docs/superpowers/specs/2026-12-02-iterator-generation-refusals-design.md
git commit -m "Document the iterator lost-generation refusals (issue #234)"
```
