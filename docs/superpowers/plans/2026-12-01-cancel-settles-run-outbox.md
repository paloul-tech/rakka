# A run's cancel settles its whole outbox — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** After `AgentRunCore::cancel`, no entry in the run's outbox is due, for a run with or without a graph, and a `Cancelled` run refuses `schedule_effect` (issue #228).

**Architecture:** `rakka-workflow` gains a read accessor listing a `WorkflowState`'s outbox entries. `AgentRunCore::cancel_run` settles every cancellable entry before it persists the cancel, through the existing `settle_cancelled_outbox_entries`. A graph run settles its cancelled nodes' entries first, as today, then the rest. `AgentRunCore::schedule_effect` refuses on a `Cancelled` run.

**Tech Stack:** Rust 1.88, `rakka-workflow`, `rakka-agent-workflow`, tokio tests with the in-memory and faulty stores already used by `tests/graph_cancellation.rs`.

**Spec:** `docs/superpowers/specs/2026-12-01-cancel-settles-run-outbox-design.md`

## Global Constraints

- MSRV 1.88. `clippy --all-targets --all-features -D warnings` and `missing_docs` stay clean.
- **The settle rule** is `settle_cancelled_outbox_entries`', unchanged:
  - `Pending` and `Failed` (retrying) entries are cancelled (`AgentOutboxSettlement::Cancelled`);
  - `Dispatching` entries are cancelled in flight with their attempt counted (`CancelledInFlight`);
  - finished entries (`Dispatched`, `Exhausted`, `Cancelled`) are left alone.
- **The new public constant** is `RUN_CANCELLED_REASON: &str = "run-cancelled"`. It sits beside `GRAPH_NODE_CANCELLED_REASON` in `effect_bridge.rs` and is exported at the crate root beside it. As for `GRAPH_NODE_CANCELLED_REASON`, the reason reaches only the dropped telemetry event, not the entry. So no test can read it back, and none tries.
- **The refusal** is `AgentRunRuntimeError::RunEngine { error: AgentRunEngineError::InvalidRunState { run_id, reason: "a cancelled run schedules no effects" } }`, code `invalid-run-state`.
- **No changes to:**
  - error variants;
  - durable fields, statuses or schema versions;
  - `request_cancellation`;
  - the runner's own transitions.
- **A `Cancel` the runner refuses settles nothing.**
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Owner rule: `cargo clean` at each task boundary, after the task's review closes, never while a cargo run is live.

## Review Focus

1. **A `Cancel` on a run that is not `Cancelling`** (a `Running` step run with a pending entry) is refused `invalid-transition`, and the entry stays `Pending`. Pinned by `a_refused_cancel_settles_nothing` (Task 1).
2. **The order of `settled_entries` on a graph run:** the node entries in node order, then the rest in outbox (message-id) order. Pinned by `a_graph_runs_cancel_settles_an_entry_no_node_lists` (Task 1).
3. **A clean-up effect queued while `Cancelling` is settled by the cancel** (the owner's option A), so it must be dispatched before `Cancel`. Pinned by `a_cancelling_run_still_accepts_an_effect` (Task 2).
4. **A refused `schedule_effect` writes no outbox entry,** and the refusal is recorded under `schedule-effect` like any refusal. Pinned by `a_cancelled_run_refuses_a_new_effect` (Task 2).
5. **A step run with an empty outbox cancels exactly as before.** The existing `graph_cancellation.rs::a_run_without_a_graph_cancels_as_before` stays green unchanged; no new test.

---

### Task 1: The cancel settles every cancellable entry

**Files:**
- Modify: `crates/rakka-workflow/src/model.rs`. Add `WorkflowState::outbox_entries` beside `due_outbox` (~line 975).
- Modify: `crates/rakka-workflow/tests/durable_inbox.rs`. Add one accessor test.
- Modify: `crates/rakka-agent-workflow/src/effect_bridge.rs`. Add `RUN_CANCELLED_REASON` beside `GRAPH_NODE_CANCELLED_REASON` (~line 850).
- Modify: `crates/rakka-agent-workflow/src/lib.rs`. Export `RUN_CANCELLED_REASON` beside `GRAPH_NODE_CANCELLED_REASON` (~line 170).
- Modify: `crates/rakka-agent-workflow/src/run_core.rs`:
  - `cancel_run` (~line 868);
  - the `cancel` doc (~line 821);
  - the `AgentRunCancellation::settled_entries` doc (~line 56).
- Create: `crates/rakka-agent-workflow/tests/run_cancellation.rs` (step-run proofs).
- Modify: `crates/rakka-agent-workflow/tests/graph_cancellation.rs`. Add one graph-run proof.

**Interfaces:**
- Produces:
  - `pub fn outbox_entries(&self) -> impl Iterator<Item = &OutboxEntry> + '_` on `rakka_workflow::WorkflowState`, in message-id order;
  - `pub const RUN_CANCELLED_REASON: &str` at the `rakka_agent_workflow` root.
- Consumes: `settle_cancelled_outbox_entries(inbox, &[AgentEffectId], reason)`, as it is.

- [ ] **Step 1: Write the step-run test file's fixtures**

`tests/run_cancellation.rs` gets this module doc: `//! A run's cancel settles its whole outbox (issue #228).` Copy from `graph_cancellation.rs`:
- `FaultyStore` and its impl;
- `CoreFixture`;
- `workflow`;
- `accepted_run_state`;
- `request_cancellation`;
- `settled_pairs`;
- `run_status`;
- `CountingDispatcher`;
- `ts`;
- `message_id`.

Add:
- `fn effect(effect_id: &str) -> AgentEffect`, built as `tests/outbox_facade.rs::effect` builds one: a `ToolCall` to a `tool` target, dedupe key `dedupe-{id}`, no `due_at`, without the telemetry extras;
- `async fn running_step_run(fixture, run_id) -> TestCore`, which recovers, `start`s `accepted_run_state(run_id, Some("plan"))` and `begin_step(ts(200))`;
- `fn outbox_entry(core: &mut TestCore, effect_id) -> OutboxEntry`, read through `core.parts_mut().inbox`.

- [ ] **Step 2: Write the failing step-run tests**

- `a_cancelled_step_run_settles_its_whole_outbox`:
  - **Setup.** `running_step_run`. Schedule `effect-a-pending`, `effect-b-retrying`, `effect-c-in-flight` and `effect-d-done` through `core.schedule_effect`. Through `core.parts_mut().inbox.inner_mut()`:
    - `b`: `mark_outbox_dispatching`, then `record_outbox_failure(.., "boom", false)`. It is now `Failed`.
    - `c`: `mark_outbox_dispatching`.
    - `d`: `mark_outbox_dispatching`, then `record_outbox_success`.
  - **Act.** `request_cancellation`, then `core.cancel(ts(500))`.
  - **Assert:**
    - `next_status == Cancelled`;
    - `cancelled_node_ids` is empty;
    - `settled_pairs == [(a, Cancelled), (b, Cancelled), (c, CancelledInFlight)]`;
    - `a`, `b` and `c` are `Cancelled`, and `c`'s `attempts().attempts() == 1`;
    - `d` is `Dispatched`;
    - a `dispatch_due_outbox` pass with `CountingDispatcher` dispatches 0.
- `a_refused_cancel_settles_nothing`:
  - **Setup.** `running_step_run`, then schedule `effect-a-pending`. No `request_cancellation`.
  - **Act.** `core.cancel(ts(500))`.
  - **Assert.** It is refused with `RunEngine { InvalidTransition }`, and `a` is still `Pending`.
- `a_crash_between_the_settle_and_the_step_runs_write_converges`:
  - **Setup.** `running_step_run`, schedule `effect-a-pending`, then `request_cancellation`.
  - **Act.** `fixture.run_store.fail_write(1)`, then `cancel`.
  - **Assert:**
    - it fails with `RunEngine { Persistence }`;
    - `a` is `Cancelled`;
    - `run_status == Cancelling`.
  - **Then.** Drop the core, build a new one and `recover` it. `cancel(ts(510))` ends the run `Cancelled` with `settled_entries` empty.

- [ ] **Step 3: Write the failing graph-run test**

In `graph_cancellation.rs`, add `a_graph_runs_cancel_settles_an_entry_no_node_lists`:
- **Setup.** `core_with_effect_scheduled` gives the node's effect id. Then call `core.schedule_effect(<an AgentEffect id "effect-unlisted">)` directly. Add an `unlisted_effect` builder to this file, as in Step 1. Then `request_cancellation`.
- **Act.** `cancel(ts(500))`.
- **Assert:**
  - `cancelled_node_ids == [effect, terminal]`;
  - `settled_pairs == [(node effect, Cancelled), (effect-unlisted, Cancelled)]`;
  - both entries are `Cancelled`.

- [ ] **Step 4: Run them and see them fail**

Run: `cargo test -p rakka-agent-workflow --test run_cancellation --test graph_cancellation`
Expected:
- **Fail:** the first and third `run_cancellation` tests. Their entries stay due, and `settled_entries` is empty.
- **Fail:** the new graph test. Only the node's entry is settled.
- **Pass:** `a_refused_cancel_settles_nothing`, and every existing `graph_cancellation` test.

- [ ] **Step 5: Write the accessor's test, then the accessor**

- **The test.** In `crates/rakka-workflow/tests/durable_inbox.rs`, add `outbox_entries_lists_every_entry_in_message_id_order`. Schedule outbox messages `m-b` then `m-a` through the durable inbox, as that file's existing outbox tests schedule one. Mark `m-a` dispatched. `state().outbox_entries()` then yields `m-a` then `m-b`, whatever their status.
- **Run it** with `cargo test -p rakka-workflow --test durable_inbox outbox_entries`. Expected: it fails to compile, because the method doesn't exist yet.
- **The accessor.** `WorkflowState::outbox_entries`, with the doc "Every outbox entry, in message-id order, whatever its status." It is `self.outbox.values()`.

- [ ] **Step 6: Settle in `cancel_run`**

- **The constant.** Add `RUN_CANCELLED_REASON` (doc: the reason a run's cancel settles an outbox entry under, when no cancelled graph node lists it) and export it.
- **The helper.** Add a private `async fn settle_run_outbox(&mut self) -> AgentRunRuntimeResult<Vec<AgentSettledOutboxEntry>>` on `AgentRunCore`:
  - collect the `AgentEffectId::new(entry.message_id().as_str())` of every `outbox_entries()` entry that `is_cancellable()`, from `self.inbox.inner().state()?`;
  - return empty when there are none;
  - otherwise call `settle_cancelled_outbox_entries(&mut self.inbox, &ids, RUN_CANCELLED_REASON)`.

  Both branches call this helper, so there is one rule, not two.
- **The no-graph branch** (`let Some(graph) = unended_graph else`) settles first, but only when the runner's state is `Cancelling`. Then it calls `self.runner.cancel(now)`, and returns the settled entries in `settled_entries`.
- **The graph branch:**
  - after `settle_cancelled_nodes`, append `self.settle_run_outbox().await?` to `settled_entries`;
  - then `cancel_with_graph_state`.
- **The docs:**
  - **`cancel`'s doc** gains: every other cancellable entry of the run's outbox is then settled under `RUN_CANCELLED_REASON`, a run with no graph included, before the write, and only when the run is `Cancelling`.
  - **The "Every other run takes the runner's own cancel, and its result lists nothing…" sentence** becomes true of the new behaviour.
  - **`AgentRunCancellation::settled_entries`' doc:** every entry this call settled, the cancelled nodes' entries first in node order, then the run's other entries in outbox order; a repeat after a crash lists only what it wrote itself.
  - **`cancelled_node_ids`' doc** is unchanged.

- [ ] **Step 7: Run the tests and the neighbours**

Run: `cargo test -p rakka-workflow --test durable_inbox && cargo test -p rakka-agent-workflow --test run_cancellation --test graph_cancellation --test run_core --test runtime_actor --test dispatcher_fleet_cancellation`
Expected: PASS, every test.

- [ ] **Step 8: Falsify**

Copy `run_core.rs` aside for each break below, then restore it and `touch` it. Expected results:
- **The settle in the no-graph branch removed:** only the first and third `run_cancellation` tests fail.
- **The `Cancelling` guard removed** (always settle): only `a_refused_cancel_settles_nothing` fails.
- **The `settle_run_outbox` call in the graph branch removed:** only `a_graph_runs_cancel_settles_an_entry_no_node_lists` fails.

Record the counts for the ledger.

- [ ] **Step 9: Crate suites, clippy, fmt**

Run: `cargo fmt --all -- --check && cargo clippy -p rakka-workflow -p rakka-agent-workflow --all-targets --all-features -- -D warnings && cargo test -p rakka-workflow --all-features && cargo test -p rakka-agent-workflow --all-features`
Expected: clean, every test passing.

- [ ] **Step 10: Commit**

```bash
git add crates/rakka-workflow crates/rakka-agent-workflow
git commit -m "Settle a run's whole outbox when it is cancelled (issue #228)"
```

---

### Task 2: A cancelled run refuses new effects

**Files:**
- Modify: `crates/rakka-agent-workflow/src/run_core.rs`. Change `schedule_effect` (~line 944) and its doc.
- Modify: `crates/rakka-agent-workflow/tests/run_cancellation.rs`.

**Interfaces:**
- Consumes: Task 1's fixtures in `run_cancellation.rs`.

- [ ] **Step 1: Write the failing tests**

- `a_cancelled_run_refuses_a_new_effect`:
  - **Setup.** `running_step_run`, `request_cancellation`, `cancel`.
  - **Act.** `core.schedule_effect(effect("effect-late"))`.
  - **Assert:**
    - it is refused with `RunEngine { InvalidRunState { .. } }`, and `error.code() == "invalid-run-state"`;
    - the outbox has no `effect-late` entry (`outbox_entry(..)` is `None`);
    - after a `dispatch_due_outbox` pass, the dispatcher has dispatched 0.
- `a_cancelling_run_still_accepts_an_effect`:
  - **Setup.** `running_step_run`, then `request_cancellation`.
  - **Act.** `schedule_effect(effect("effect-clean-up"))`. It is accepted (`is_scheduled()`).
  - **Then.** `cancel` lists `(effect-clean-up, Cancelled)` in `settled_entries`. Under the owner's option A, a clean-up send is dispatched before `Cancel`.

- [ ] **Step 2: Run them and see the first fail**

Run: `cargo test -p rakka-agent-workflow --test run_cancellation`
Expected:
- **Fail:** `a_cancelled_run_refuses_a_new_effect`. The schedule is accepted, and its entry is due.
- **Pass:** `a_cancelling_run_still_accepts_an_effect`.

- [ ] **Step 3: Refuse in `schedule_effect`**

Make the change inside the existing `Box::pin` body, after `refresh_if_stale`:
- if `self.runner.state()?` is `Some` with status `Cancelled`, the result is the refusal in Global Constraints, with no write;
- otherwise the result is today's `inbox.schedule_effect`;
- either way, `record_operation_result("schedule-effect", &result)` records it.

The doc gains one line: a `Cancelled` run refuses with `invalid-run-state`, and a `Cancelling` run still accepts.

- [ ] **Step 4: Run, falsify, verify**

- **Run:** `cargo test -p rakka-agent-workflow --test run_cancellation --test runtime_actor --test outbox_facade --test failure_injection`. Expected: PASS.
- **Falsify:** remove the refusal, `touch` the file, and run `run_cancellation`. Expected: only `a_cancelled_run_refuses_a_new_effect` fails. Restore the file and `touch` it.
- **Verify:** `cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings && cargo test -p rakka-agent-workflow --all-features`. Expected: clean.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent-workflow
git commit -m "Refuse a new effect on a cancelled run (issue #228)"
```

---

### Task 3: Product docs

**Files:**
- Modify: `docs/rakka-compatibility.md`:
  - the issue #71 item 4 entry's "Not covered" sentence on step runs (~line 1233);
  - a new issue #228 entry after the issue #233 entry, before "Run the default compatibility matrix:".
- Modify: `CHANGELOG.md`, under "Unreleased": "### Added" and "### Changed".

**Interfaces:**
- Consumes: Tasks 1 and 2's behaviour, names and falsification counts.

- [ ] **Step 1: The issue #71 item 4 entry**

Its "Not covered" sentence ("A cancelled run with no graph keeps its `schedule_effect` entries due…") gains: closed by issue #228, below.

- [ ] **Step 2: The issue #228 entry**

Use the shape and voice of the #233 entry. The headline is ``- Issue #228 ("rakka-agent-workflow: a cancelled run with no graph keeps its scheduled effects due", found while building issue #71 item 4): **a run's cancel settles its whole outbox, and a cancelled run refuses new effects.**`` It is behaviour-breaking for:
- a step run's `Cancel`;
- a graph run's entries that no node lists;
- `schedule_effect` on a cancelled run.

It adds one public constant. **No durable field, status, schema version, error code or variant is added, and no record changes shape.**

Sections:
- **What was wrong.**
- **What changes:**
  - the settle and its order;
  - the `Cancelling` guard;
  - the refusal;
  - `Cancelling` still accepts.
- **What a host meets:**
  - rakka.host schedules no effect outside graph nodes and calls `schedule_effect` nowhere, so nothing changes for it;
  - an owner that needs a clean-up send dispatches it before `Cancel`;
  - the single-writer caveat for entries mid-dispatch, as in the #71 item 4 entry.
- **Mixed builds and rollback.** Nothing durable changes shape. An earlier build's `Cancel` leaves these entries due again.
- **Not covered:**
  - runs an earlier build already cancelled;
  - `Completed` and `Failed` runs' outboxes;
  - the A2A handler's direct runner cancel, whose runs schedule no outbox effects;
  - the cancel reasons reach only a telemetry event the settle drops, as before.

- [ ] **Step 3: CHANGELOG**

- **Under "### Added":** `rakka-workflow`: `WorkflowState::outbox_entries`; `rakka-agent-workflow`: `RUN_CANCELLED_REASON` (issue #228).
- **Under "### Changed", first bullet:** `**Behaviour change, `rakka-agent-workflow`** (issue #228)`, with sub-bullets for the settle, the refusal and what stays, and the design path at the end.

- [ ] **Step 4: Check every doc claim against the code, and the doc tests**

Grep each name, code and count in the doc text against the source. Run: `cargo test -p rakka-testkit --test repository_hygiene && cargo test -p rakka-agent-workflow --test api_compatibility`. Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Document that a run's cancel settles its whole outbox (issue #228)"
```

---

## Final verification

- [ ] **Validate in the background:** `scripts/validate.sh > <workspace>/validate.log 2>&1; echo "VALIDATE_EXIT=$?" > <workspace>/validate.exit`. Read the `.exit` file and the log's tail. Expected: exit 0.
- [ ] **Clippy under rustup stable** for the two touched crates: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-workflow -p rakka-agent-workflow --all-targets --all-features -- -D warnings`.
