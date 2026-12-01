# A transition that records a graph node's inputs — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `AgentGraphScheduler::record_node_inputs`, which writes `AgentGraphNodeState.input_refs` on a node's declared input ports, and a run-core operation that persists it (issue #71 item 5).

**Architecture:** A pure scheduler transition, validated against the compiled plan, returns an `AgentGraphSchedulerTransition` like its siblings. `AgentGraphRuntime::record_node_inputs` persists it through the runner as `start_node` does. `AgentRunCore::record_graph_node_inputs` wraps that under the operation phase `record-graph-node-inputs`. One new error variant covers the refusals.

**Tech Stack:** Rust 1.88, `rakka-agent-workflow`, std tests, and tokio tests with the in-memory stores.

**Spec:** `docs/superpowers/specs/2026-12-01-record-node-inputs-design.md`

## Global Constraints

- MSRV 1.88. `clippy --all-targets --all-features -D warnings` and `missing_docs` stay clean.
- **The new error variant** is `AgentGraphSchedulerError::InvalidNodeInputs { node_id: AgentCompiledNodeId, reason: String }`, with code `invalid-graph-node-inputs`.
  - Reason for an undeclared port: ``format!("port `{port}` is not one of the node's declared input ports")``.
  - Reason for an ended node: `"the node has already ended"`.
- **Ended statuses:** `Completed`, `Skipped`, `Failed`, `Cancelled`, `Terminal`.
- **Changes nothing else:** recording inputs changes no node status, `attempt`, `effect_generation`, `dependencies_ready`, `wait_reason` or `error_code`. It leaves `blocked_reason` and the graph's terminal status as they are, and leaves the schema stamp as it is.
- **The operation phase** is `record-graph-node-inputs`. The actor gains no command.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Owner rule: `cargo clean` at each task boundary, after the task's review closes, never while a cargo run is live.

## Review Focus

1. **A call mixing a valid and an invalid port writes nothing.** The `record_graph_node_inputs_persists_and_a_refusal_writes_nothing` core test pins it by reading the stored state back (Task 1).
2. **A `Pending` node (not yet runnable) records inputs and stays `Pending`,** and its readiness is not touched. Pinned by `a_pending_node_records_inputs_and_stays_pending` (Task 1).
3. **An idempotent replay lists no changed node and leaves `scheduler_revision` unchanged,** so a composed write is byte-identical. Pinned by `recording_the_same_inputs_again_changes_nothing` (Task 1).
4. **An output port named as an input is refused** even though the node declares it, as an output. Pinned by `an_undeclared_or_output_port_is_refused` (Task 1).
5. **The core operation records its errors under its phase,** like every other operation. Pinned by one more line in `run_core.rs::every_operation_records_its_errors_under_the_actors_phase_names` (Task 1).

---

### Task 1: The transition and the core operation

**Files:**
- Modify: `crates/rakka-agent-workflow/src/graph_scheduler.rs`:
  - add the error variant, its `code()` arm and its `Display` arm (~lines 38-170);
  - add the transition after `start_node` (~line 320).
- Modify: `crates/rakka-agent-workflow/src/runtime.rs`. Add `AgentGraphRuntime::record_node_inputs` after `start_node` (~line 274).
- Modify: `crates/rakka-agent-workflow/src/run_core.rs`. Add `AgentRunCore::record_graph_node_inputs` after `start_graph_node` (~line 516).
- Create: `crates/rakka-agent-workflow/tests/graph_node_inputs.rs`, for the scheduler proofs.
- Modify: `crates/rakka-agent-workflow/tests/run_core.rs`:
  - add one core test;
  - add one line in the phase test.

**Interfaces:**
- Produces:
  - `pub fn record_node_inputs(&self, plan: &AgentCompiledExecutionPlan, state: AgentGraphRunState, node_id: impl Into<AgentCompiledNodeId>, input_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>, now: AgentTimestampMillis) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition>` on `AgentGraphScheduler`;
  - `pub async fn record_node_inputs<RunStore>(&self, runner: &mut AgentStepRunner<RunStore>, plan, node_id: impl Into<AgentCompiledNodeId>, input_refs: BTreeMap<..>, now) -> AgentRunRuntimeResult<AgentGraphRuntimeTransition>` on `AgentGraphRuntime`;
  - `pub async fn record_graph_node_inputs(&mut self, plan: &AgentCompiledExecutionPlan, node_id: AgentCompiledNodeId, input_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>, now) -> AgentRunRuntimeResult<AgentGraphRuntimeTransition>` on `AgentRunCore`.

- [ ] **Step 1: Write the scheduler test file**

`tests/graph_node_inputs.rs` gets this module doc: `//! A transition that records a graph node's inputs (issue #71 item 5).`

**Fixtures:**
- `fn inputs_plan() -> AgentCompiledExecutionPlan`. It is `graph_scheduler.rs::linear_plan` with one change: `transform` gains a second input port, `context` (`AgentCompiledPlanPort::new("context", Input, "context")` with `required: false`, and no edge into it). So the graph is `input → transform(payload, context) → terminal`, and `transform` has the output port `result`.
- `fn running_transform(scheduler, plan) -> AgentGraphRunState`:
  - `initialize_state(plan, ts(100))`;
  - mark ready, then start and complete `input`;
  - mark ready, then start `transform` at `ts(150)`.
- `fn inputs(pairs: &[(&str, &str)]) -> BTreeMap<AgentCompiledPortId, ArtifactRef>`, built with `artifact_ref(id)` copied from `graph_scheduler.rs`.
- `fn node_state(..)` and `ts(..)`, copied from the same file.

**Tests:**
- `inputs_are_recorded_on_a_declared_input_port`: on `running_transform`, record `{payload: "a"}` at `ts(200)`.
  - `transform.input_refs == inputs(&[("payload", "a")])`.
  - Unchanged from before the call: `status` (`Running`), `attempt`, `effect_generation`, `dependencies_ready`, `wait_reason`.
  - `updated_at == ts(200)`.
  - `changed_node_ids == [transform]`, and `runnable_node_ids` equals the value before the call.
  - `scheduler_revision == before + 1`.
- `a_second_port_is_merged_and_a_new_ref_replaces_the_old`: record `{payload: a}`, then `{context: c}`, then `{payload: b}`. The final `input_refs` is `{context: c, payload: b}`.
- `recording_the_same_inputs_again_changes_nothing`:
  - record `{payload: a}`, keep the state as `once`;
  - record `{payload: a}` again: `changed_node_ids` is empty and `state == once`;
  - record an empty map: likewise.
- `an_undeclared_or_output_port_is_refused`. Each call is refused with `InvalidNodeInputs { node_id: transform, .. }` and `code() == "invalid-graph-node-inputs"`:
  - `{payload: a, nope: x}`;
  - `{result: x}` (`result` is an output port).
- `an_ended_node_is_refused`: complete `transform` (`complete_node`), then record `{payload: a}`. It is refused `InvalidNodeInputs` with reason `"the node has already ended"`.
- `a_pending_node_records_inputs_and_stays_pending`: on `running_transform`, record `{result: r}` on `terminal`, which is still `Pending`. It is accepted. `terminal` stays `Pending` with `dependencies_ready` unchanged, and `runnable_node_ids` is unchanged.
- `an_unknown_node_and_a_terminal_graph_are_refused`:
  - `ghost` is refused `unknown-graph-node`;
  - after `cancel_graph_run(plan, state, ts(300))`, recording on `transform` is refused `terminal-graph`.

- [ ] **Step 2: Write the core test, and add one line to the phase test**

In `tests/run_core.rs`, add `record_graph_node_inputs_persists_and_a_refusal_writes_nothing`.
- **Setup.** With `RuntimeFixture::new(workflow())`, `effect_graph_plan` and an `AgentWorkflowSnapshotRegistry`, recover a core, then `start_graph`, mark ready, start and complete `input`, mark ready, start `effect`, as `a_core_recreated_over_the_same_stores_recovers_the_run` does.
- **Act.** `record_graph_node_inputs(&plan, node_id("effect"), {payload: artifact("a")}, at(160))`. It returns `Ok`, and its `graph_transition.changed_node_ids == [effect]`.
- **The refusal.** `{payload: artifact("b"), nope: artifact("x")}` is refused, with `code() == "invalid-graph-node-inputs"` and `last_error_phase(&registry) == "record-graph-node-inputs"`.
- **Read back.** A second core over the same stores recovers. Its snapshot's `graph` shows `effect`'s `input_refs == {payload: artifact("a")}`, so the refused call wrote nothing. Read it through `run_state.graph_state` if the snapshot's graph projection does not carry `input_refs`.

In `every_operation_records_its_errors_under_the_actors_phase_names`, add `fails_under!(&registry, "record-graph-node-inputs", empty.record_graph_node_inputs(&plan, node_id("effect"), BTreeMap::new(), at(200)))` after the `complete-graph-iterator` line. It fails because the run was never started.

- [ ] **Step 3: Run them and see them fail**

Run: `cargo test -p rakka-agent-workflow --test graph_node_inputs --test run_core`
Expected: compile errors. `record_node_inputs` / `record_graph_node_inputs` and the variant `InvalidNodeInputs` don't exist.

- [ ] **Step 4: Add the variant and the transition**

- **The variant,** with doc "A graph node's inputs were refused: a port it does not declare as an input, or a node that has already ended." Add its `code()` arm and a `Display` arm in the file's style, naming the node and the reason.
- **The transition,** placed after `start_node`. Its doc says:
  - what it writes and that it changes no scheduling state;
  - that it refuses the cases listed in Global Constraints;
  - that it is idempotent;
  - that a differing ref replaces the old one;
  - that it is issue #71 item 5.

  The order of the checks is fixed. Every check runs before any write.

```text
ensure_not_terminal(&state)?;
validate_plan_state(plan, &state)?;
let node = ensure_known_node(plan, &node_id)?;
let node_state = state.node_states.get(&node_id) else MissingNodeState;
if node_state.status is an ended status → InvalidNodeInputs("the node has already ended");
for port in input_refs.keys():
    if no node.input_ports entry has port_id == port and direction == Input → InvalidNodeInputs(port reason);
if every (port, ref) already equals node_state.input_refs[port] → Ok(Transition::new(state, vec![]))   // an empty map too
else: extend node_state.input_refs, set updated_at = now, state.scheduler_revision += 1,
      Ok(Transition::new(state, vec![node_id]))
```

- [ ] **Step 5: Add the runtime and core operations**

- **`AgentGraphRuntime::record_node_inputs`** follows `start_node` line for line: `validate_graph_plan_matches_runner`, `current_graph_state`, the scheduler call, then `persist_graph_transition`.
  - Doc: "Records a node's input refs and persists the run state."
  - It persists even when the transition changed nothing, as `start_node`'s siblings do.
- **`AgentRunCore::record_graph_node_inputs`** follows `start_graph_node`: `refresh_if_stale`, the runtime call, then `record_operation_result("record-graph-node-inputs", &result)`.
  - Doc: what it records, the phase, the issue, and a pointer to the scheduler transition for an owner composing its own write.

- [ ] **Step 6: Run the tests**

Run: `cargo test -p rakka-agent-workflow --test graph_node_inputs --test run_core --test graph_scheduler --test runtime_actor`
Expected: PASS.

- [ ] **Step 7: Falsify**

Copy `graph_scheduler.rs` aside before each break, then restore it and `touch` it. Expected results:
- **The ended-status check removed:** only `an_ended_node_is_refused` fails.
- **The port check removed:** `an_undeclared_or_output_port_is_refused` fails, and so does the core test's refusal.
- **The idempotence early return removed** (it always bumps and lists the node): only `recording_the_same_inputs_again_changes_nothing` fails.

Record the counts in the ledger.

- [ ] **Step 8: Crate suite, clippy, fmt, commit**

Run: `cargo fmt --all -- --check && cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings && cargo test -p rakka-agent-workflow --all-features`
Expected: clean, every test passing.

```bash
git add crates/rakka-agent-workflow
git commit -m "Record a graph node's inputs through a scheduler transition (issue #71 item 5)"
```

---

### Task 2: Product docs

**Files:**
- Modify: `docs/rakka-compatibility.md`. Add a new entry after the issue #228 entry, before "Run the default compatibility matrix:".
- Modify: `CHANGELOG.md`, under "Unreleased" → "### Added".

**Interfaces:**
- Consumes: Task 1's names and behaviour.

- [ ] **Step 1: The compatibility entry**

Write it in the voice of the #233 and #228 entries. The headline is ``- Issue #71, item 5 ("a transition that writes `AgentGraphNodeState.input_ref`"): **a node's inputs are recorded through a scheduler transition.**``. It says this is additive except for one source break, and that **no durable field, status, schema version or decision kind is added, and no record changes shape.**

Sections:
- **What was wrong.** The field had no writer but its builder, and rakka.host filled it through that builder.
- **What changes:**
  - the transition, its checks and its idempotence;
  - the runtime and core operations;
  - the phase.
- **Source-breaking.** `AgentGraphSchedulerError` gains `InvalidNodeInputs` and is not `#[non_exhaustive]`.
- **What a host meets.** rakka.host's `record_input_ref` becomes one call to `record_node_inputs` on the same in-memory state, before `open_node_human_checkpoint`, still in one persist.
  - It now refuses a port the node does not declare as an input. The host writes `in`, which its compiler declares on every step node.
  - It refuses a node that has already ended.
  - Nothing else changes, and the host matches on no scheduler error variant.
- **Mixed builds and rollback.** The field exists in every build. An earlier build reads the refs and keeps them through its writes, so nothing is lost on a rollback.

- [ ] **Step 2: CHANGELOG**

The first bullet under "### Added" is `` `rakka-agent-workflow` (issue #71 item 5): ``, followed by:
- `AgentGraphScheduler::record_node_inputs`;
- `AgentGraphRuntime::record_node_inputs`;
- `AgentRunCore::record_graph_node_inputs` (`record-graph-node-inputs`);
- `AgentGraphSchedulerError::InvalidNodeInputs` (`invalid-graph-node-inputs`), marked source-breaking for an exhaustive match.

Write one sentence on the checks, and end with the design path.

- [ ] **Step 3: Check the claims, run the doc tests, commit**

Grep every name and code in the new text against the source. The host's compiler gives every step node an `in` input port (checked while planning: `rakka-host-catalog/src/workflow/plan.rs:509`, `AgentCompiledPlanNode::new(node_id, kind).input_port(input)` with `INPUT_PORT = "in"`). So its checkpoint nodes pass the port check. State that in the entry.

Run: `cargo test -p rakka-testkit --test repository_hygiene && cargo test -p rakka-agent-workflow --test api_compatibility`
Expected: PASS.

```bash
git add docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Document the node-inputs transition (issue #71 item 5)"
```

---

## Final verification

- [ ] **Validate in the background:** `scripts/validate.sh > <workspace>/validate.log 2>&1; echo "VALIDATE_EXIT=$?" > <workspace>/validate.exit`. Read the `.exit` file and the log's tail. Expected: exit 0.
- [ ] **Clippy under rustup stable:** `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings`.
