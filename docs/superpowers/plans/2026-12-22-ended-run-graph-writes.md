# A graph write never changes an ended run — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A graph run that has ended, or is `Compensating`, never has its record changed by a graph write. A command against it writes nothing to the outbox, and recovery never writes it (issue #290).

**Architecture:** The rule lives in `AgentStepRunner::update_graph_state`. A public `check_graph_write` lets the graph runtime refuse before any outbox write, and lets owners do the same. The run core's recovery relink returns early for a closed run.

**Tech Stack:** Rust 1.88 workspace, crate `rakka-agent-workflow`, tokio tests, in-memory durable stores.

**Spec:** `docs/superpowers/specs/2026-12-22-ended-run-graph-writes-design.md` (approved 2026-12-22). Read §1, §4 and §8 before starting.

## Global Constraints

- **Closed to graph writes:** `Completed`, `Failed`, `Cancelled`, `Compensating`. Every other status is live.
- **The refusal** is `AgentRunEngineError::InvalidTransition { transition: AgentRunTransitionKind::GraphUpdated, from: <stored status>, .. }`, code `invalid-transition`. Through the core and the actor it is wrapped in `AgentRunRuntimeError::RunEngine`.
- **A write that changes nothing:** on a closed run, a write whose graph state equals the stored one (`==`) is accepted and writes nothing. On a live run it still writes, as today.
- **No new** error code, error variant, durable field, status or schema version.
- **Lints:** `missing_docs` is on and clippy runs with `-D warnings`, so every new public item needs a doc comment. `unsafe_code` is forbidden.
- **Code to leave alone:** `fail_run`, `complete`, the runner's `cancel`, `cancel_with_graph_state`, and every `AgentGraphEffectBridge` method.
- **No new work in rakka.host.** It is read-only for this work.
- **Commits** end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **Every graph command on a closed run** answers `invalid-transition` before the scheduler runs, even with arguments the scheduler would refuse. This includes `record_graph_node_inputs` and `complete_graph_iterator`, which no other test reaches. Pinned in Task 2, Step 1, `every_graph_command_on_a_closed_run_is_refused_before_the_scheduler`.
2. **A closed run with no graph** (a step run that ended) given a graph write is refused. It is not accepted as unchanged, since there is nothing to equal. Pinned in Task 1, Step 1, `an_ended_run_without_a_graph_refuses_a_graph_write`.
3. **A `Cancelling` run is live:** an unchanged write still writes, and the run stays `Cancelling`. Pinned in Task 1, Step 1, `a_live_runs_unchanged_write_still_writes`.
4. **A refusal does not leave the runner stale:** after one, `is_stale()` is false and the next operation needs no recovery. Pinned in Task 1, Step 1, inside `each_ending_write_on_an_ended_run_is_refused_by_the_runner`.
5. **A run already wedged on disk recovers every time,** and its stray entry is still due afterwards. That entry is the documented non-goal, and leaving it due shows an operator it is there. Pinned in Task 3, Step 1, `a_run_wedged_by_a_stray_entry_recovers`.

---

## File Structure

- **Modify `crates/rakka-agent-workflow/src/runner.rs`:**
  - `update_graph_state` (around `:983-1033`);
  - a new public `check_graph_write`;
  - a new `pub(crate) fn closed_to_graph_writes`, beside `is_terminal` (around `:1260`).
- **Modify `crates/rakka-agent-workflow/src/runtime.rs`:** the eight graph write methods (`:244-438`).
- **Modify `crates/rakka-agent-workflow/src/run_core.rs`:**
  - `reconcile_recovered_graph_effects` (`:319`);
  - the `AgentRunParts` doc (`:63-69`);
  - the `parts_mut` doc (`:217-248`).
- **Create `crates/rakka-agent-workflow/tests/ended_run_graph_writes.rs`.** It is the one concern file for this issue, with its own fixtures, copied in the style of `tests/graph_cancellation.rs:1078-1560` (`plan_shell`, `input_node`, `tool_node`, the plans, `CoreFixture`, `core_with_started`, `effect_request`, `command_metadata`, `effect_failure`). Use in-memory stores; no faulty store is needed.
- **Modify `crates/rakka-agent-workflow/tests/iterator_body.rs`:** one test beside `the_bound_through_the_core_settles_the_siblings_entry` (`:1571`), reusing that file's fixtures.
- **Modify `docs/rakka-compatibility.md`** and **`CHANGELOG.md`.**

**Shared test fixtures** in the new file, defined in Task 1 and used by every task:
- **Plans:**
  - `effect_beside_terminal_plan()`: `input` → `effect` (tool call), and `input` → `terminal`. The same as `graph_cancellation.rs:1533`.
  - `two_effect_plan()`: `input` → `effect-a`, `effect-b` → `terminal`.
- **Core setup:**
  - `CoreFixture { run_store, workflow_store, clock }`, with `core(&run_id) -> TestCore`.
  - `core_with_started(&fixture, &run_id, &plan, &[nodes]) -> TestCore`: recovered, graph started, `input` completed, the named nodes started.
  - `scheduled(&mut core, &plan, &run_id, node) -> AgentEffectId`: through `core.schedule_graph_node_effect`.
- **Store and outbox reads:**
  - `stored(&fixture, &run_id) -> StateRecord<AgentRunState>`: loaded from `fixture.run_store` at `agent_run_persistence_id(&run_id)`.
  - `due(&mut core) -> usize`: `core.due_effects().await` length.
  - `entry_status(&core, &effect_id) -> OutboxStatus`.
- **Refusal checks:**
  - `assert_refused(&AgentRunRuntimeError, from: AgentRunStatus)`;
  - `assert_engine_refused(&AgentRunEngineError, from: AgentRunStatus)`.

  Both match `InvalidTransition { transition: GraphUpdated, from, .. }`.

---

### Task 1: The runner's rule for closed runs

**Files:**
- Modify: `crates/rakka-agent-workflow/src/runner.rs`
- Create: `crates/rakka-agent-workflow/tests/ended_run_graph_writes.rs` (fixtures above plus this task's tests)

**Interfaces:**
- Produces:
  - `pub fn check_graph_write(&self) -> AgentRunEngineResult<()>` on `AgentStepRunner<Store>`. It answers `Ok(())` for a live run. For a closed run it answers the `InvalidTransition` above, with the reason `"runs that have ended or are compensating cannot apply graph updates"`. With no record it answers `MissingRunState`, and before `recover` it answers `NotRecovered` (it uses `current_record`).
  - `pub(crate) fn closed_to_graph_writes(status: AgentRunStatus) -> bool`.

- [ ] **Step 1: Write the failing tests**

  Each test drives a core over `CoreFixture` and writes through `core.parts_mut().runner`.
  - **`each_ending_write_on_an_ended_run_is_refused_by_the_runner`**
    - **Setup.** Three runs on `effect_beside_terminal_plan` with `terminal` started, ended by:
      - `core.fail_run("deadline", ts(200))`;
      - `core.complete(ts(200))`;
      - `request_cancellation` then `parts_mut().runner.cancel(ts(210))`.
    - **Writes.** For each run, take `before = stored(..)` and call `update_graph_state` twice:
      - with `AgentGraphScheduler::new().cancel_graph_run(&plan, graph, ts(300))?.state`;
      - with `fail_node(&plan, graph, "terminal", "late", ts(300))?.state`.
    - **Assertions.**
      - `assert_engine_refused(&err, <ended status>)`;
      - `assert_eq!(stored(..), before)` (revision and state);
      - `assert!(!runner.is_stale())`.
  - **`an_unchanged_write_on_an_ended_run_writes_nothing`**
    - **Run A, ended by its own graph:** `terminal` completed through `core.complete_graph_node`, so the run is `Completed`.
    - **Run B, ended by `fail_run`.**
    - **Write.** For each, `update_graph_state(stored graph, ts(900))` is `Ok(t)`.
    - **Assertions.**
      - `t.previous_status == Some(s)` and `t.next_status == s`, where `s` is the stored status;
      - `t.revision == before.revision`;
      - `assert_eq!(stored(..), before)`. In particular, `completed_at` does not move to 900.
  - **`a_live_runs_unchanged_write_still_writes`**
    - **Runs:** one `Running`, and one `Cancelling` (after `request_cancellation`).
    - **Write:** `update_graph_state(stored graph, ts(900))` is `Ok`.
    - **Assertions.**
      - The stored revision differs from `before.revision`.
      - `updated_at == ts(900)`.
      - The status is unchanged: `Running`, or `Cancelling`.
  - **`the_bridges_no_op_after_the_graph_failed_in_the_same_pass_is_accepted`.** This is the host's sequence, design §4.5.
    - **Setup.** `two_effect_plan`, both effects started and scheduled through the core. Through `parts_mut()`:
      - `accept_and_apply_effect_failed` for `effect-a` with `Exhausted`, then `update_graph_state`, leaves the run `Failed` at `ts(300)`;
      - then `accept_and_apply_effect_failed` for `effect-b` with `Exhausted`, on the now-terminal graph.
    - **Assertions.**
      - The second outcome's `transition.changed_node_ids` is empty.
      - Its `update_graph_state(.., ts(310))` is `Ok`.
      - The store is unchanged since the first persist. The status is `Failed`, and `completed_at == Some(ts(300))`.
  - **`a_compensating_run_refuses_graph_writes_that_change_it`**
    - **Setup.** `fail_run`, then `begin_compensation`.
    - **Writes and assertions.**
      - A changed non-terminal graph (the stored graph with `scheduler_revision + 1`) is refused, `from: Compensating`.
      - The `cancel_graph_run` state is refused, `from: Compensating`.
      - The stored graph is accepted, and the revision is unchanged.
      - The status stays `Compensating` throughout.
  - **`an_ended_run_without_a_graph_refuses_a_graph_write`**
    - **Setup.** `core.start(accepted_run_state(&run_id, Some(step "plan")), ts(100))`, then `core.fail_run(..)`.
    - **Write.** `update_graph_state(AgentGraphScheduler::new().initialize_state(&plan, ts(100))?, ts(200))`.
    - **Assertion.** The write is refused, `from: Failed`.
  - **`check_graph_write_answers_as_update_graph_state_does`**
    - It is `Ok(())` on a `Running` run and on a `Cancelling` run.
    - On `Failed` and on `Compensating` its error equals, by `==`, the error `update_graph_state` returns for a changed graph on the same runner.

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test -p rakka-agent-workflow --test ended_run_graph_writes`

  Expected:
  - It fails to compile on `check_graph_write`.
  - With that test commented out, the ending-write, unchanged-write, no-op and `Compensating` tests fail. The live-write and no-graph tests pass already.

- [ ] **Step 3: Implement in `runner.rs`**

  - **`closed_to_graph_writes`** matches `Completed | Failed | Cancelled | Compensating`.
  - **`check_graph_write`:** `current_record()?`, then the refusal when the status is closed.
  - **`update_graph_state`**, after `current_record` and `check_graph_schema(&graph_state)`:
    - On a closed run, when `record.state.graph_state.as_ref() == Some(&graph_state)`, return `Ok(self.transition(AgentRunTransitionKind::GraphUpdated, Some(status), record))` with no compare-and-set.
    - Otherwise return the refusal.
    - Delete the old `terminal_status.is_none()` guard.
  - **The live branches** are unchanged. `Compensating` can no longer reach the `None` arm.
  - **Rustdoc.** Rewrite `update_graph_state`'s doc: the closed set, the unchanged-write rule, that the schema check runs first, and the live behaviour (`Cancelling` kept, others `Running`, a terminal graph ends the run). Document `check_graph_write` with the same rule and that `AgentGraphRuntime` calls it before any outbox write.

- [ ] **Step 4: Run the tests and see them pass**

  Run: `cargo test -p rakka-agent-workflow --test ended_run_graph_writes`. Expected: PASS.

  Then run `cargo test -p rakka-agent-workflow` (the whole crate). Expected: PASS. If a test pinned a graph write on a `Compensating` or ended run, report it before changing it.

- [ ] **Step 5: Falsify each guard**

  Undo one guard at a time, run the file, restore, and record each count in the commit message:
  - **Make a closed run accept any terminal graph** (restore the old guard): the ending-write test fails.
  - **Drop the equality shortcut:** the unchanged-write test and the no-op test fail.
  - **Drop `Compensating` from the closed set:** the `Compensating` test fails.

- [ ] **Step 6: Commit**

  ```bash
  git add crates/rakka-agent-workflow/src/runner.rs crates/rakka-agent-workflow/tests/ended_run_graph_writes.rs
  git commit -m "Refuse a graph write that would change an ended run (issue #290)"
  ```

### Task 2: The graph runtime refuses before writing

**Files:**
- Modify: `crates/rakka-agent-workflow/src/runtime.rs:244-438`
- Modify: `crates/rakka-agent-workflow/src/run_core.rs` (the `AgentRunParts` and `parts_mut` docs)
- Test: `crates/rakka-agent-workflow/tests/ended_run_graph_writes.rs`, plus `crates/rakka-agent-workflow/tests/iterator_body.rs`

**Interfaces:**
- Consumes: `AgentStepRunner::check_graph_write` (Task 1).
- Produces: no new items.

- [ ] **Step 1: Write the failing tests**

  - **`a_late_terminal_completion_through_the_core_is_refused`.** The three endings from Task 1 (`fail_run`, `complete`, the runner's `cancel`), each followed by `core.complete_graph_node(&plan, node("terminal"), ts(300))`.
    - The answer is `assert_refused(&err, <ended status>)`.
    - `stored(..)` is unchanged.
  - **`a_late_terminal_completion_through_the_actor_is_refused`.**
    - Build `core_with_started(effect_beside_terminal_plan, &["terminal"])`, and spawn `AgentRunActor::from_core(core)` on an `ActorSystem`.
    - Ask `FailRun`, then `CompleteGraphNode { node_id: "terminal" }`.
    - The reply is refused, `from: Failed`.
    - A fresh core's `recover` reads `Failed` with the `completed_at` that `FailRun` set.
  - **`a_schedule_on_an_ended_run_commits_no_entry`.**
    - `core_with_started(effect_beside_terminal_plan, &["effect"])`, then `fail_run`.
    - Then `core.schedule_graph_node_effect(..)` is refused, `from: Failed`.
    - `due(&mut core) == 0`.
  - **`a_terminal_completion_on_an_ended_run_settles_no_sibling`.**
    - `effect` scheduled and `terminal` started, then `fail_run`.
    - Then `complete_graph_node("terminal")` is refused.
    - `entry_status(effect) == OutboxStatus::Pending`.
  - **`every_graph_command_on_a_closed_run_is_refused_before_the_scheduler`.** Two runs, one `Failed` and one `Compensating`. Each core call names a node that does not exist (`node("no-such-node")`):
    - `mark_graph_ready`;
    - `start_graph_node`;
    - `record_graph_node_inputs` (with an empty map);
    - `complete_graph_node`;
    - `start_graph_iteration`;
    - `complete_graph_iterator` (with an empty map);
    - `schedule_graph_node_effect`.

    The test also calls `parts.graph_runtime.complete_node(parts.runner, &plan, "no-such-node", ts)` directly. Every answer is `assert_refused(.., status)`. A scheduler error means the check ran too late.
  - **`after_the_cores_cancel_a_completion_answers_invalid_transition`.**
    - `request_cancellation`, then `core.cancel(ts(500))`.
    - Then `complete_graph_node("terminal")` is refused, `from: Cancelled`.
    - Today this answers the scheduler's "graph is already terminal".
  - **In `iterator_body.rs`, `the_bound_on_an_ended_run_settles_nothing`.**
    - Copy the setup of `the_bound_through_the_core_settles_the_siblings_entry` through the three completed iterations.
    - Then `core.fail_run("deadline", ts(1_900))`.
    - Then `start_graph_iteration(.., ts(2_000))` is refused with `RunEngine { InvalidTransition { from: Failed, .. } }`.
    - The sibling's entry is `OutboxStatus::Pending`.

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test -p rakka-agent-workflow --test ended_run_graph_writes --test iterator_body`

  Expected failures:
  - The schedule, sibling and iterator tests fail on the entry status or count, because the outbox was written before the runner refused.
  - `every_graph_command…` fails with scheduler errors.
  - `after_the_cores_cancel…` fails on the error kind.

  The core and actor order tests already pass on Task 1's runner rule.

- [ ] **Step 3: Implement the up-front check in `runtime.rs`**

  - **Where:** in `mark_ready_nodes`, `start_node`, `record_node_inputs`, `complete_node`, `schedule_node_effect`, `complete_node_settling`, `start_iteration_settling` and `complete_iterator_with_outputs`.
  - **What:** call `runner.check_graph_write()?` after `let graph = current_graph_state(runner)?;` and before the scheduler or bridge call. A run with no record or no graph keeps answering `missing-graph-state`.
  - **Leave out:** `start_graph_run`.
  - **Rustdoc:** add one line to each public method's doc: a run closed to graph writes is refused before the scheduler runs, so nothing is written.

- [ ] **Step 4: Extend the composed-write contract in `run_core.rs`**

  Add two bullets to `parts_mut`'s contract list, and one sentence to `AgentRunParts`'s doc pointing at them:
  - **Check before an outbox write.** A write that changes the outbox and then persists through `update_graph_state` calls `AgentStepRunner::check_graph_write` first. Otherwise a run closed to graph writes refuses the persist and leaves the outbox change behind.
  - **A no-op persists as nothing.** On a closed run, persisting a bridge outcome that changed nothing is accepted and writes nothing (issue #290).

- [ ] **Step 5: Run the tests and see them pass**

  Run: `cargo test -p rakka-agent-workflow`. Expected: PASS.

- [ ] **Step 6: Falsify**

  Remove the runtime check from all eight methods. Then:
  - The schedule, sibling, iterator, `every_graph_command…` and `after_the_cores_cancel…` tests fail.
  - The core and actor order tests still pass, on the runner's refusal.

  Restore the check, and record the counts in the commit message.

- [ ] **Step 7: Commit**

  ```bash
  git add crates/rakka-agent-workflow/src/runtime.rs crates/rakka-agent-workflow/src/run_core.rs crates/rakka-agent-workflow/tests/ended_run_graph_writes.rs crates/rakka-agent-workflow/tests/iterator_body.rs
  git commit -m "Refuse a graph command on an ended run before it writes the outbox (issue #290)"
  ```

### Task 3: Recovery never writes a closed run

**Files:**
- Modify: `crates/rakka-agent-workflow/src/run_core.rs:319` (`reconcile_recovered_graph_effects`) and its doc
- Test: `crates/rakka-agent-workflow/tests/ended_run_graph_writes.rs`

**Interfaces:**
- Consumes: `closed_to_graph_writes` (Task 1).

- [ ] **Step 1: Write the failing tests**

  Seed the wedge with the helper `wedge(&fixture, &run_id, end) -> AgentEffectId`:
  1. Start a core with `core_with_started(effect_beside_terminal_plan, &["effect"])`.
  2. Call `fail_run`. If `end` asks for compensation, also call `begin_compensation`.
  3. Through `parts_mut()`, call `AgentGraphEffectBridge::new().schedule_node_effect(&plan, stored graph, effect_request(.., "effect", 160), parts.inbox)` and persist nothing. This is the state the refused schedule left on `bafa40b2`.

  The tests:
  - **`a_run_wedged_by_a_stray_entry_recovers`** (a `Failed` run).
    - `fixture.core(&run_id).recover()` is `Ok`, and its snapshot's status is `Failed`.
    - The stored revision is unchanged.
    - A second fresh core's `recover` is also `Ok`.
    - `due(&mut core) == 1`, so the stray entry is still due (Review Focus 5).
  - **`an_actor_over_a_wedged_run_starts_and_answers`.**
    - Spawn `AgentRunActor::from_core(fixture.core(&run_id))`.
    - Its `Snapshot` ask is answered `Ok`, with status `Failed`.
  - **`a_compensating_run_with_a_stray_entry_recovers`.** The same as the first test, with compensation. Its status is `Compensating`.

- [ ] **Step 2: Run them to see them fail**

  Run: `cargo test -p rakka-agent-workflow --test ended_run_graph_writes recover`

  Expected: FAIL. `recover` answers `invalid-transition`, and the actor's ask reply channel is dropped.

  These tests fail even after Task 1. The relink computes a *changed* graph (the node is linked to its effect), so the runner refuses it.

- [ ] **Step 3: Implement the early return**

  - **Where:** in `reconcile_recovered_graph_effects`, read the run state once.
  - **What:** return `Ok(())` before the graph read when `closed_to_graph_writes(state.status)`.
  - **Rustdoc:** add a sentence to the method's doc: a run closed to graph writes is never relinked, since no changing graph write is accepted there, and an entry it holds stays due.

- [ ] **Step 4: Run the tests and see them pass**

  Run: `cargo test -p rakka-agent-workflow`. Expected: PASS. This includes `a_core_recovery_relinks_an_effect_that_exhausted_while_it_was_down` in `run_core.rs`, which recovers a live run.

- [ ] **Step 5: Falsify**

  Remove the early return. All three recovery tests fail. Restore it, and record the count.

- [ ] **Step 6: Commit**

  ```bash
  git add crates/rakka-agent-workflow/src/run_core.rs crates/rakka-agent-workflow/tests/ended_run_graph_writes.rs
  git commit -m "Recovery never writes a run that has ended (issue #290)"
  ```

### Task 4: Compatibility entry, changelog, validation

**Files:**
- Modify: `docs/rakka-compatibility.md`, after the issue #274 entry (the last `- Issue #2NN (` entry, around `:2013`)
- Modify: `CHANGELOG.md` (`## Unreleased`)

- [ ] **Step 1: Write the issue #290 compatibility entry**

  - **Shape:** that of the issue #233 entry (`:1477`): a bolded one-line summary that names the behaviour change, then these sections.
  - **What was wrong:** the overwrite, with the four orders from issue #290's probe; `Compensating` → `Running` or `Completed`; and the recovery wedge with its actor symptom.
  - **What changes:**
    - the closed set;
    - the refusal, unchanged in kind;
    - the unchanged-write rule, including that it now also accepts an unchanged non-terminal write on a run `fail_run` ended, which was refused before;
    - the refusal-order change: a graph command on a closed run answers `invalid-transition` before the scheduler, and after the core's `cancel` a completion answers it instead of "graph is already terminal";
    - `check_graph_write`;
    - recovery's early return.
  - **What a host meets:** design §4.5, as written there. Do not repeat the issue #228 entry's stale claim that rakka.host cancels through its own `cancel_graph`.
  - **Mixed builds and rollback:** nothing durable changes shape. An earlier build still overwrites, so a rolled-back replica reopens the defect, and its recovery can wedge again.
  - **Not covered:** design §2's non-goals. These are entries `fail_run` left due, records already overwritten, the bridge's own methods, and a cancellation requested during compensation.

- [ ] **Step 2: Add the changelog lines**

  - **Under `### Fixed`,** at the top: `- **Behaviour change, \`rakka-agent-workflow\`** (issue #290): **a graph write never changes a run that has ended.** …` Cover the overwrite (a failed run could be recorded `Completed`) and the recovery wedge. End with "Compatibility in `docs/rakka-compatibility.md`."
  - **Under `### Changed`:** `Compensating` refuses graph writes, an unchanged graph write on a closed run writes nothing, and the refusal-order change.
  - **Under `### Added`:** `AgentStepRunner::check_graph_write`.

- [ ] **Step 3: Validate**

  - **Run:** `PATH="$HOME/.rustup/toolchains/stable-aarch64-apple-darwin/bin:$PATH" scripts/validate.sh > /private/tmp/claude-501/s/276250675964/scratchpad/validate-290.log 2>&1; echo "exit=$?"`
  - **Expected:** `exit=0`.
  - **Read the exit code from the redirect,** never through a pipe into `tail`.
  - **If the workspace test step is killed under load,** run `cargo test -p rakka-agent-workflow --all-features` and the other steps by crate, and say so.
  - **Doc warnings:** check `cargo doc -p rakka-agent-workflow --no-deps` for warnings from the new docs. Do not add `-D warnings` to the doc build.

- [ ] **Step 4: Commit**

  ```bash
  git add docs/rakka-compatibility.md CHANGELOG.md
  git commit -m "Docs: a graph write never changes an ended run (issue #290)"
  ```
