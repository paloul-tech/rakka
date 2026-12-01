# Every runner write checks the graph schema version — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every `AgentStepRunner` write refuses a run whose graph state, stored or being written, is stamped newer than `CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION`, and writes nothing (issue #233).

**Architecture:** One gate in the runner's private `persist_transition`, which every transition except `start` already funnels through, checks the stored record's graph state and the next state's. `start` gets the same check in `validate_start_state`. Both reuse the existing private `check_graph_schema`, so the refusal is today's `workflow-mismatch` on the field `graph_schema_version`.

**Tech Stack:** Rust 1.88 (MSRV), `rakka-agent-workflow`, `rakka-persistence`'s `InMemoryDurableStateStore` in tests, tokio tests.

**Spec:** `docs/superpowers/specs/2026-11-30-graph-schema-gate-every-runner-write-design.md`

## Global Constraints

- MSRV Rust 1.88. `clippy --all-targets --all-features -D warnings` and `missing_docs` must stay clean.
- The refusal is exactly `AgentRunEngineError::WorkflowMismatch { field: "graph_schema_version", expected: format!("<= {}", CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION.get()), actual: <found>.get().to_string(), .. }`, code `workflow-mismatch`. No new variant, error code, durable field, status or schema version.
- A refused write calls no `compare_and_set`: the store's `StateRecord` (revision and state) is unchanged.
- Reads stay open: `recover` and `state` still return a record whose graph state is stamped newer.
- No change for a run without a graph state, or for a graph state stamped `CURRENT` or below.
- Status and step checks keep running before the gate; the early `check_graph_schema` calls in `update_graph_state` and `cancel_with_graph_state` stay where they are.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Owner rule: `cargo clean` at each task boundary, after the task's review closes, never while a cargo run is live.

## Review Focus

1. **A transition its status refuses answers that first.** `resume` on a `Running` run with a newer stored graph answers `invalid-transition`, not `workflow-mismatch` — pinned by `a_status_refusal_comes_before_the_gate` (Task 1).
2. **A runner whose cached record predates a newer writer** (the real mixed-fleet case: a newer replica restamps the record after this one loaded it). The compare-and-set loses (`Persistence` with `RevisionConflict`, runner stale), and after `recover` the gate refuses — pinned by `a_stale_runner_meets_the_gate_after_recovering` (Task 1).
3. **An older graph state written over a newer stored one** through `update_graph_state` or `cancel_with_graph_state` is refused, naming the stored version — pinned by `a_graph_write_never_overwrites_a_newer_stored_graph` (Task 1).
4. **Reads on a newer-stamped run stay open** — asserted inside the shared helper for every case (Task 1).
5. **A run without a graph state is unaffected** — the existing `step_runner.rs` suite, unchanged, is the proof; no new test.

---

### Task 1: The gate on every runner write

**Files:**
- Modify: `crates/rakka-agent-workflow/src/runner.rs` — `AgentStepRunner` struct doc (~line 310), `cancel_with_graph_state`'s `# Errors` (~line 873), `validate_start_state` (~line 1018), `check_graph_schema` doc (~line 1128), `persist_transition` (~line 1141).
- Create: `crates/rakka-agent-workflow/tests/graph_schema_gate.rs`

**Interfaces:**
- Consumes: existing public API only (`AgentStepRunner` and its transitions, `AgentGraphRunState::new(AgentCompiledPlanId, AgentCompiledPlanFingerprint)`, `agent_run_persistence_id`, `CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION`, `INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION`).
- Produces: no new public items. Private: `persist_transition` gains the gate; `validate_start_state` gains the gate.

- [ ] **Step 1: Write the test file's fixtures**

In `tests/graph_schema_gate.rs` (module doc: `//! Every runner write refuses a graph state stamped newer than this build reads (issue #233).`), with `type TestStore = InMemoryDurableStateStore<AgentRunState>;`:

- Copy `single_step_workflow`, `base_workflow`, `step`, `ts` from `tests/step_runner.rs`.
- `fn graph_run_state(workflow: &AgentWorkflow, run_id: &AgentRunId) -> AgentRunState` — `step_runner.rs`'s `accepted_run_state` with `current_step_id: Some("plan")` **and** `graph_state: Some(AgentGraphRunState::new(AgentCompiledPlanId::new("plan-gate"), AgentCompiledPlanFingerprint::new("sha256:gate")))` (stamped `INITIAL`).
- `const GATE_CHECKPOINT: &str = "checkpoint-gate";` and `fn open_checkpoint(id: &str) -> HumanCheckpoint` — as `human_checkpoints.rs::checkpoint` (status `Open`, one `approve` option, `created_at: ts(100)`, every optional field `None`/empty).
- `enum Stage { Accepted, Running, WaitingForTimer, WaitingForHuman, Cancelling, Failed }` and `async fn staged(stage: Stage, run: &str, store: &TestStore) -> AgentStepRunner<TestStore>`: `recover`, `start(graph_run_state(..))`, then for every stage but `Accepted` `begin_step(ts(200))`, then: `WaitingForTimer` → `wait(AgentRunWaitReason::Timer, ts(300))`; `WaitingForHuman` → `open_human_checkpoint(open_checkpoint(GATE_CHECKPOINT), ts(300))`; `Cancelling` → `request_cancellation("gate", None, ts(300))`; `Failed` → `fail_run("gate", ts(300))`. Each `.expect(..)`.
- `async fn restamp(store: &TestStore, run: &str, version: AgentGraphStateSchemaVersion)`: load the record at `agent_run_persistence_id(&AgentRunId::new(run))`, set `state.graph_state.as_mut().unwrap().graph_schema_version = version`, `compare_and_set(&pid, record.revision, state)`. (Bypasses the runner on purpose: no runner write can produce a newer stamp.)
- `fn assert_newer_refusal(error: AgentRunEngineError, found: AgentGraphStateSchemaVersion)`: `matches!(&error, AgentRunEngineError::WorkflowMismatch { field: "graph_schema_version", expected, actual, .. } if *expected == format!("<= {}", CURRENT.get()) && *actual == found.get().to_string())`, then `assert_eq!(error.code(), "workflow-mismatch")`.
- The shared case runner:

```rust
/// Runs `transition` from `stage` three times: with the stored graph state
/// stamped one below INITIAL and at CURRENT it applies and keeps the stamp;
/// stamped CURRENT + 1 it is refused and the store is untouched.
async fn assert_gated<F>(name: &str, stage: Stage, mut transition: F)
where
    F: AsyncFnMut(&mut AgentStepRunner<TestStore>) -> AgentRunEngineResult<AgentRunTransition>,
```

  For each `version` in `[INITIAL.get() - 1, CURRENT.get()]`: fresh `TestStore`, run id `format!("{name}-v{version}")`, `staged`, `restamp`, `runner.recover()`, call `transition(&mut runner)`, expect `Ok`, and assert the returned `transition.state.graph_state.unwrap().graph_schema_version == version`.
  Then with `CURRENT.get() + 1`: fresh store, `staged`, `restamp`, `recover`; assert `runner.state()` returns the record with that stamp (reads stay open); load the stored record (`before`); call `transition`, `expect_err`, `assert_newer_refusal(error, newer)`; load again and `assert_eq!(after, before)`.

  If the `AsyncFnMut` bound fights the borrow checker, inline the helper's body into each test rather than boxing futures by hand.

- [ ] **Step 2: Write the fifteen gated-transition tests**

One `#[tokio::test]` per row, named `<transition>_is_gated`, each `assert_gated("<transition>", Stage::<stage>, async |runner| runner.<call>.await).await`, with `now = ts(500)`:

| transition | stage | call |
|---|---|---|
| `begin_step` | `Accepted` | `begin_step(now)` |
| `succeed_step` | `Running` | `succeed_step(AgentStepSuccess::complete(AgentStatePayload::Empty), now)` |
| `fail_step` | `Running` | `fail_step("gate-step", now)` |
| `wait` | `Running` | `wait(AgentRunWaitReason::Effect, now)` |
| `open_human_checkpoint` | `Running` | `open_human_checkpoint(open_checkpoint("checkpoint-open"), now)` |
| `resolve_human_checkpoint` | `WaitingForHuman` | `resolve_human_checkpoint(&HumanCheckpointId::new(GATE_CHECKPOINT), HumanCheckpointStatus::Approved, None, now)` |
| `escalate_human_checkpoint` | `WaitingForHuman` | `escalate_human_checkpoint(&HumanCheckpointId::new(GATE_CHECKPOINT), now)` |
| `resume` | `WaitingForTimer` | `resume(now)` |
| `complete` | `Running` | `complete(now)` |
| `fail_run` | `Running` | `fail_run("gate-run", now)` |
| `request_cancellation` | `Running` | `request_cancellation("gate-cancel", None, now)` |
| `cancel` | `Cancelling` | `cancel(now)` |
| `begin_compensation` | `Failed` | `begin_compensation(now)` |
| `update_graph_state` | `Running` | `update_graph_state(<stored graph state, cloned from runner.state()>, now)` |
| `cancel_with_graph_state` | `Cancelling` | `cancel_with_graph_state(<stored graph state cloned, terminal_status = Some(AgentGraphTerminalStatus::Cancelled)>, now)` |

- [ ] **Step 3: Write the four remaining tests**

- `start_refuses_a_newer_graph_state`: fresh store and runner, `recover`; `start(graph_run_state(..))` with the graph stamped `CURRENT + 1` → `assert_newer_refusal`, and `store.load(&pid)` is `None`. With the stamp at `INITIAL - 1` and at `CURRENT` (fresh run ids), `start` succeeds and the persisted stamp is the one given.
- `a_graph_write_never_overwrites_a_newer_stored_graph`: (a) `Stage::Running`, restamp `CURRENT + 1`, `recover`; `update_graph_state(<stored graph cloned with graph_schema_version = CURRENT>, now)` → `assert_newer_refusal(.., CURRENT + 1)`, store unchanged. (b) the same from `Stage::Cancelling` through `cancel_with_graph_state` (clone stamped `CURRENT`, `terminal_status = Some(Cancelled)`).
- `a_status_refusal_comes_before_the_gate`: `Stage::Running`, restamp `CURRENT + 1`, `recover`; `resume(now)` → `error.code() == "invalid-transition"`; store unchanged.
- `a_stale_runner_meets_the_gate_after_recovering`: `Stage::Running`; restamp `CURRENT + 1` **without** recovering; `fail_run("gate", now)` → `AgentRunEngineError::Persistence { error: DurableError::RevisionConflict { .. }, .. }` and `runner.is_stale()`; then `recover`, `fail_run` again → `assert_newer_refusal`; store unchanged since the restamp.

- [ ] **Step 4: Run the tests and see the gate missing**

Run: `cargo test -p rakka-agent-workflow --test graph_schema_gate`
Expected: FAIL — the 13 non-graph `*_is_gated` tests (their newer arm returns `Ok`), `start_refuses_a_newer_graph_state`, both halves of `a_graph_write_never_overwrites_a_newer_stored_graph`, and the second half of `a_stale_runner_meets_the_gate_after_recovering`. Passing already: `update_graph_state_is_gated`, `cancel_with_graph_state_is_gated` (their early checks see the newer incoming state), `a_status_refusal_comes_before_the_gate`. If any other test fails, the fixture is wrong; fix it before Step 5.

- [ ] **Step 5: Add the gate to `persist_transition` and `validate_start_state`**

- `persist_transition`: after `validate_workflow_fields(&next_state)?` and before the compare-and-set, `check_graph_schema` on the stored record's graph state (`self.record.as_ref().and_then(|record| record.state.graph_state.as_ref())`) when present, then on `next_state.graph_state` when `Some`. Give it a doc comment saying it refuses, before writing, any transition whose stored or next graph state is stamped newer than this build reads (issue #233).
- `validate_start_state`: after `validate_workflow_fields(state)?`, `check_graph_schema` on `state.graph_state` when `Some`.
- `check_graph_schema`'s doc: every write runs it — `start` on the initial state, every other transition on the stored and the next state through `persist_transition`; `update_graph_state` and `cancel_with_graph_state` also run it on their argument first.
- `AgentStepRunner`'s struct doc: one paragraph — every write refuses a run whose graph state, stored or being written, is stamped newer than `CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION` with `WorkflowMismatch` on `graph_schema_version`, and writes nothing, so a build never re-encodes a graph state whose fields it would drop; `recover` and `state` still return such a record.
- `cancel_with_graph_state`'s `# Errors`: "A graph state from a newer schema" becomes "A graph state, given or stored, from a newer schema".

- [ ] **Step 6: Run the new tests and the runner's neighbours**

Run: `cargo test -p rakka-agent-workflow --test graph_schema_gate --test step_runner --test human_checkpoints --test run_core --test graph_cancellation --test iterator_body --test timers`
Expected: PASS, every test.

- [ ] **Step 7: Falsify**

Copy `runner.rs` aside, delete the two `persist_transition` checks, `touch` the file, run `cargo test -p rakka-agent-workflow --test graph_schema_gate`; expect exactly the Step 4 failures minus `start_refuses_a_newer_graph_state`. Restore, delete only the `validate_start_state` check, `touch`, run again; expect only `start_refuses_a_newer_graph_state` to fail. Restore the file and `touch` it. Record both counts for the PR.

- [ ] **Step 8: Crate suite, clippy, fmt**

Run: `cargo fmt --all -- --check && cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings && cargo test -p rakka-agent-workflow --all-features`
Expected: clean, every test passing.

- [ ] **Step 9: Commit**

```bash
git add crates/rakka-agent-workflow/src/runner.rs crates/rakka-agent-workflow/tests/graph_schema_gate.rs
git commit -m "Gate every runner write on the graph state's schema version (issue #233)"
```

---

### Task 2: Product docs

**Files:**
- Modify: `docs/rakka-compatibility.md` — the graph-state bullet in "Durable record schema versions" (~line 210); a new entry after the issue #238 entry (before "Run the default compatibility matrix:").
- Modify: `CHANGELOG.md` — "Unreleased" → "### Changed", first bullet.

**Interfaces:**
- Consumes: Task 1's behaviour, test names and falsification counts.

- [ ] **Step 1: Fix the graph-state bullet**

Two sentences change. "and `AgentStepRunner::update_graph_state` and `cancel_with_graph_state` before they persist" becomes every `AgentStepRunner` write before it persists: `start` on its initial state, every other transition on the stored and the written graph state. The last sentence ("It guards only the writes that run it…") becomes: from issue #233 every runner write runs the gate; a build before #233 runs it on those two writes only, so its other writes carry a newer graph state without checking it (the issue #71 item 2 entry, "Mixed builds and rollback"); the next bump's rollback window therefore starts at the #233 build.

- [ ] **Step 2: Add the issue #233 entry**

Shape and voice of the #238 entry. Headline: `- Issue #233 ("rakka-agent-workflow: only two runner writes check the graph state's schema version", found while building #71 item 2): **every runner write checks the graph state's schema version.**` Then: behaviour-breaking only for a run whose graph state is stamped newer than this build reads, which no build writes yet (3 is current); **no durable field, status, schema version or error code is added, and no record changes shape.** Sections:
- **What was wrong** — the two gated writes, the thirteen ungated transitions and `start`; serde drops unknown fields and the newer stamp stays.
- **What changes** — the gate's two places, the refusal, status checks first, the stored-state half (an older graph state is not written over a newer stored one), reads open.
- **What a host meets** — nothing until a newer graph state exists; then a run-core operation on such a run answers `workflow-mismatch` and writes nothing (`fail_run`, `request_cancellation`, `cancel`, `begin_compensation`, the step and checkpoint operations, the timer's resume), and the run waits for a build that reads its version. A stale runner first loses its compare-and-set, as today.
- **Mixed builds and rollback** — what the next bump (4) relies on: roll this build out fleet-wide before any build that stamps 4; a rollback to this build then refuses rather than drops; a rollback below it stays outside the window.
- **Not covered** — builds already deployed; the retention compactor (`compact_agent_run_state`), whose caller persists outside the runner.

- [ ] **Step 3: Add the CHANGELOG bullet**

First bullet under "### Changed": `- **Behaviour change, `rakka-agent-workflow`** (issue #233): **every `AgentStepRunner` write checks the graph state's schema version.**` followed by two or three sub-bullets: the gate (stored and written state, `start` included, `workflow-mismatch` on `graph_schema_version`, nothing written); what stays (status checks first, reads open, runs without a graph and states at or below the current version unaffected); why (a build never re-encodes a graph state it would drop fields from, so the next graph-state bump can roll back to this build). Design path at the end.

- [ ] **Step 4: Check every doc claim against the code**

For each sentence that names a function, field, code or count, grep it in `crates/rakka-agent-workflow/src/runner.rs` or the new test file. Run `cargo test -p rakka-agent-workflow --test api_compatibility` and any doc-hygiene test that parses these files (`grep -rln "rakka-compatibility.md\|CHANGELOG.md" crates/*/tests` to find them) — expect PASS.

- [ ] **Step 5: Commit**

```bash
git add docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Document the graph schema gate on every runner write (issue #233)"
```

---

## Final verification

- [ ] `cargo clean`, then `scripts/validate.sh > <scratchpad>/validate.log 2>&1; echo "VALIDATE_EXIT=$?" > <scratchpad>/validate.exit`, launched in the background; wait for the notification, read the `.exit` file and the log's tail. Expected: exit 0.
- [ ] Clippy under the current rustup stable as well (CI floats on `stable`): `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy --workspace --all-targets --all-features -- -D warnings`.
