# Issue #71 Item 2: A Native Iterator Node With an Effect Body — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An `Iterator` node with a declared body kind schedules one effect per iteration, one iteration at a time, under the owner's direction. Each iteration has its own derived effect identity and generation. An iterator over its bound cancels the rest of the graph (#229).

**Architecture:** the work goes in layers, in this order:
1. **The plan:** `AgentCompiledIteratorPolicy` gains `body_kind`, validated as that kind's node, and the plan must require a new runtime capability.
2. **The graph state:** a loop instance gains its own `effect_generation`. The graph schema version becomes 3, stamped only when an iteration is re-offered; every other state keeps stamping 2.
3. **The scheduler:** iteration-level transitions, an item on start, collected outputs on completion, and sibling cancellation at the bound.
4. **The effect bridge:** it matches every command naming an iterator's effect against the active iteration's derived expected id.
5. **The run core:** two operations that drive iterations and settle on the bound's failure.

**Tech Stack:** Rust 1.88 workspace; crate `rakka-agent-workflow` (and one test in `rakka-agent`, `compatibility_currency`).

**Spec:** `docs/superpowers/specs/2026-11-28-native-iterator-node-design.md`

## Global Constraints

- **Allowed body kinds:** `ModelCall`, `ToolCall`, `ProcessCall`, `HttpCall`, `GrpcCall`, `StreamPublish`, `ArtifactWrite`, `Notification`, `ChildWorkflowCommand`. `AuditEvent` and every non-effect kind are refused.
- **Bound:** `pub const AGENT_GRAPH_ITERATOR_BODY_MAX_ITERATIONS: u32 = 128;`
- **Capability:** `pub const COMPILED_GRAPH_ITERATOR_BODY_CAPABILITY: &str = "compiled-graph-iterator-body";`, advertised by `AgentCompiledPlanRuntimeCapabilities::current()`.
- **Schema versions:** `CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION` = 3. A new `pub const INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION: AgentGraphStateSchemaVersion` = 2 is what a new state, a park and a node resume stamp. They raise a lower version to 2 and never lower one. Only an iteration's resume stamps 3.
- **Byte stability:** every new field is skipped when unset or zero, so existing plans and graph states keep their bytes.
- **Error codes:** no new one. Use `invalid_iterator_policy` (plan), `invalid-iterator-transition` (scheduler, wrapped by the bridge) and the existing bridge codes.
- **Iteration loop key:** `<node>:<index>`, derived and never taken from a request.
- **Body iterator generation:** the iterator's node `effect_generation` stays 0 for an iterator with a body; the iteration's own counts.
- Each new `AgentRunCore` operation boxes its body (issue #162).
- `missing_docs` is warned, and validation runs clippy with `-D warnings`. Never add `-D warnings` to the doc build.
- Run `scripts/validate.sh > <file> 2>&1; echo "exit=$?"`. Never pipe it.
- `cargo clean` between tasks.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Nothing is published or pushed without the owner's word.

## Review Focus

1. **A repeated schedule of the active iteration** (an owner retrying after a crash, with the same request) is an idempotent repeat, not a refusal. Owned by Task 4, Step 1.
2. **A stale report for an earlier iteration.** A `RetryScheduled` failure naming a completed iteration's effect changes nothing: not the node's `error_code`, not the active iteration. Owned by Task 4, Step 1.
3. **A cancel while an iteration is parked** settles the iteration's entry, and the loop instance ends `Cancelled`. Owned by Task 4, Step 1.
4. **A `ChildWorkflowCommand` body** waits under `ChildWorkflow`, not `Effect`, and its completion completes the iteration. Owned by Task 4, Step 1.
5. **Recovery with an entry for an earlier, completed iteration** in the outbox leaves it alone, and does not re-open the iteration. Owned by Task 4, Step 1.

---

### Task 1: The plan declares a body

**Files:**
- Modify: `crates/rakka-agent-workflow/src/compiled_plan.rs`:
  - `AgentCompiledIteratorPolicy` (`:384-396`);
  - `AgentCompiledPlanRuntimeCapabilities::current` (`:763`);
  - `validate_node_shape`'s descriptor checks (`:1622-1702`);
  - `validate_iterator_policy` (`:1827`);
  - the plan-level loop (`:1481`).
- Modify: `crates/rakka-agent-workflow/src/lib.rs` (exports)
- Test: `crates/rakka-agent-workflow/tests/compiled_plan_contract.rs`

**Interfaces:**
- Produces:
  - `AgentCompiledIteratorPolicy { max_iterations: u32, body_kind: Option<AgentCompiledNodeKind> }`, with `#[serde(default, skip_serializing_if = "Option::is_none")]` on `body_kind`;
  - `pub const fn body(self, kind: AgentCompiledNodeKind) -> Self`;
  - `pub const fn body_kind(&self) -> Option<AgentCompiledNodeKind>`;
  - the two constants above.

- [ ] **Step 1: Write the failing tests** (`compiled_plan_contract.rs`). The fixture is a plan `input → iterate (Iterator, AgentCompiledIteratorPolicy::new(3).body(ToolCall), a tool target) → terminal`, with `required_capabilities` listing the body capability.
  - `an_iterator_with_a_tool_body_validates_and_round_trips`: validates, and survives a JSON round trip with `body_kind`.
  - `an_iterator_body_needs_its_kinds_target`: without the target, `missing_required_node_target`, as for a `ToolCall` node.
  - `an_iterator_body_must_be_a_schedulable_effect_kind`: `AuditEvent`, `Branch` and `HumanCheckpoint` bodies each fail `invalid_iterator_policy`.
  - `an_iterator_body_is_bounded`: 128 validates; 129 fails `invalid_iterator_policy`.
  - `a_plan_with_an_iterator_body_must_require_its_capability`: without the capability in `required_capabilities`, it fails `invalid_iterator_policy`.
  - `a_catalog_without_the_capability_refuses_a_plan_with_a_body`: `validate_compiled_execution_plan_with_catalog` with `AgentCompiledNodeKindCatalog::for_capabilities` over `AgentCompiledPlanRuntimeCapabilities::new("0.1.0").capability("compiled-graph-v1")` answers `MissingRuntimeCapability` (the older build's view).
  - `an_iterator_without_a_body_encodes_as_before`: its JSON has no `body_kind` key, and a body-less iterator with a target is still refused `unsupported_node_target`.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test compiled_plan_contract`
  Expected: FAIL to compile (`body`, `COMPILED_GRAPH_ITERATOR_BODY_CAPABILITY` are missing).

- [ ] **Step 3: Implement.**
  - For an `Iterator` with a body, the descriptor checks read `requires_target`, `supports_credential_binding` and the retry, timeout and concurrency `supports_*` from the body kind's descriptor. Ports, `config_ref` and `iterator_semantics` come from the iterator's own.
  - `validate_effect_target_attributes` runs on its target.
  - The body kind and bound checks live in `validate_iterator_policy`. The capability check is plan-level, after the existing capability loop.

- [ ] **Step 4: Run them to verify they pass**, plus every suite that builds plans.
  Run: `cargo test -p rakka-agent-workflow --all-features --test compiled_plan_contract --test graph_scheduler --test effect_bridge --test api_compatibility`
  Expected: PASS.

- [ ] **Step 5: Falsify.** Break each guard, run Step 4's command, and restore it:
  - read target rules from the iterator's descriptor (the target test must fail);
  - drop the capability check;
  - drop the bound.

- [ ] **Step 6: Lint and commit.** `cargo fmt --all && cargo clippy -p rakka-agent-workflow --all-targets --all-features -- -D warnings`, then commit `Let an iterator declare an effect body, behind a runtime capability (issue #71 item 2)`. Then `cargo clean`.

### Task 2: The graph state: an iteration's generation, stamped by need

**Files:**
- Modify: `crates/rakka-agent-workflow/src/graph_state.rs`:
  - the version constants (`:28`);
  - `AgentGraphRunState::new` (`:94`);
  - `AgentGraphLoopInstanceState` (`:541-600`).
- Modify: `crates/rakka-agent-workflow/src/graph_scheduler.rs:719,:754` (park and resume stamp `max(version, INITIAL)`)
- Modify: `crates/rakka-agent-workflow/src/lib.rs`
- Modify: `docs/rakka-compatibility.md:210` (the graph schema line now says 3; `compatibility_currency` reads it)
- Test:
  - `crates/rakka-agent-workflow/tests/graph_state_contract.rs`;
  - plus the five tests that use 3 as "newer than current", which move to `CURRENT + 1`: `effect_bridge.rs:1046-1068`, `step_runner.rs:616`, `graph_scheduler.rs:1170-1180`, `graph_scheduler.rs:1397`;
  - `api_compatibility.rs:420-450`, whose fresh state is now stamped `INITIAL`.

**Interfaces:**
- Produces:
  - `AgentGraphLoopInstanceState.effect_generation: u32`, with `#[serde(default, skip_serializing_if = "is_zero")]`;
  - `INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION` (2), exported;
  - `CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION` (3).

- [ ] **Step 1: Write the failing tests** (`graph_state_contract.rs`).
  - `a_new_graph_state_is_stamped_the_initial_version`: `initialize_state` stamps 2; `CURRENT` is 3.
  - `a_loop_instance_never_re_offered_encodes_as_before`: no `effect_generation` key in its JSON. A record from before the field decodes to 0.
  - `a_park_and_a_node_resume_stamp_the_initial_version`: a version-1 state parked reads 2, not 3.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test graph_state_contract`
  Expected: FAIL to compile (`INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION`, `effect_generation` on the loop instance).

- [ ] **Step 3: Implement**, then move the five "newer" tests to `CURRENT + 1` and the fresh-state assertions to `INITIAL`.

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test graph_state_contract --test effect_bridge --test step_runner --test graph_scheduler --test api_compatibility && cargo test -p rakka-agent --all-features --test compatibility_currency`
  Expected: PASS.

- [ ] **Step 5: Falsify.** Stamp a new state with `CURRENT`: `a_new_graph_state_is_stamped_the_initial_version` must fail. Restore.

- [ ] **Step 6: Lint and commit** `Give a loop instance its own effect generation, and stamp the graph schema by need (issue #71 item 2)`. Then `cargo clean`.

### Task 3: The scheduler's iteration transitions, and the bound (#229)

**Files:**
- Modify: `crates/rakka-agent-workflow/src/graph_scheduler.rs`:
  - `start_iterator_iteration` (`:441`);
  - `complete_iterator_iteration` (`:498`);
  - `complete_iterator_node` (`:543`);
  - the new methods.
- Test: `crates/rakka-agent-workflow/tests/graph_scheduler.rs`

**Interfaces:**
- Consumes: Task 1's `body_kind()`, Task 2's `effect_generation` and version constants.
- Produces, on `AgentGraphScheduler`, each returning `AgentGraphSchedulerResult<AgentGraphSchedulerTransition>`:
  - `start_iterator_iteration_with_item(&self, plan, state, node_id, item_ref: Option<ArtifactRef>, now)`. `start_iterator_iteration` delegates with `None`.
  - `complete_iterator_iteration_from_effect(&self, plan, state, node_id, iteration_index: u32, output_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>, now)`. Node `Waiting → Running`, iteration `Running → Completed`.
  - `fail_iterator_iteration(&self, plan, state, node_id, iteration_index: u32, error_code: impl Into<String>, now)`. The iteration goes `Failed`, then the node and graph fail as in `fail_waiting_node`, with other nodes and loop instances cancelled.
  - `resume_parked_iteration(&self, plan, state, node_id, now)`. As `resume_parked_node`, but it bumps the active iteration's `effect_generation` and stamps `CURRENT`.
  - `complete_iterator_node_with_outputs(&self, plan, state, node_id, output_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>, now)`. `complete_iterator_node` delegates with an empty map.
  - `pub fn active_iteration(&self, state, node_id) -> Option<&AgentGraphLoopInstanceState>`.

  Each transition on an iterator with a body refuses a body-less iterator, and the reverse, under `invalid-iterator-transition`.

- [ ] **Step 1: Write the failing tests** (`graph_scheduler.rs`, with a body-iterator plan fixture beside `iterator_plan`).
  - `the_bound_cancels_the_graphs_other_unresolved_nodes` (#229): a body-less iterator, `max_iterations` 1, beside a running sibling. The second start fails the node `iterator-bound-exceeded`, the graph `Failed`, and the sibling `Cancelled`, and the sibling is in `changed_node_ids`.
  - `an_iteration_starts_with_its_item`.
  - `a_body_iteration_completes_from_its_effect_and_the_node_runs_on`: the node is put `Waiting` with `wait_node`. After completing, the iteration is `Completed` with its outputs, and the node is `Running`.
  - `a_failed_iteration_fails_the_node_and_the_graph_and_cancels_the_rest`: the iteration `Failed`, not `Cancelled`, and a sibling `Cancelled`.
  - `a_parked_iteration_resumes_on_its_own_next_generation`: the iteration's generation is 1, the node's 0, and the state is stamped 3.
  - `the_old_iteration_completion_is_refused_on_a_body_iterator`.
  - `an_iterator_completes_with_its_collected_outputs`: the node's `output_refs`, and the successor is runnable.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test graph_scheduler`
  Expected: FAIL to compile; the bound test, written against `start_iterator_iteration`, fails on the sibling's status.

- [ ] **Step 3: Implement.**

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test graph_scheduler --test graph_cancellation --test effect_bridge`
  Expected: PASS.

- [ ] **Step 5: Falsify.** Break each guard, run Step 4's command, and restore it:
  - drop the bound's sibling cancellation;
  - bump the node's generation in `resume_parked_iteration`;
  - mark the failed iteration `Cancelled`.

- [ ] **Step 6: Lint and commit** `Run an iterator's iterations from its effects, and cancel the rest of the graph at its bound (issue #71 item 2, #229)`. Then `cargo clean`.

### Task 4: The effect bridge routes by the active iteration

**Files:**
- Modify: `crates/rakka-agent-workflow/src/effect_bridge.rs`:
  - `effect_kind_for_node` (`:2347`), `wait_reason_for_effect_node` (`:2377`);
  - `effect_target_for_node`;
  - `effect_from_node_in_state` (`:803`);
  - `ensure_node_can_schedule_effect` (`:2082`), `record_scheduled_effect` (`:2665`);
  - `apply_effect_completed_command` (`:1818`), `apply_effect_failed_command`, `apply_reconciliation_decision_command`;
  - `reconcile_recovered_effects` (`:880`).
- Create: `crates/rakka-agent-workflow/tests/iterator_body.rs`

**Interfaces:**
- Consumes: Task 3's methods.
- Produces:
  - **An iterator with a body takes its body kind's effect kind and wait reason.** Its effect target carries `node_kind` = the body kind's label. Its default `target_class` is the body kind's label.
  - **`fn expected_iteration_effect_id(plan, node, run_id: &AgentRunId, iteration: &AgentGraphLoopInstanceState) -> AgentGraphEffectBridgeResult<AgentEffectId>`**, crate-private: the id `effect_from_node_for_generation` would mint for loop key `<node>:<index>` at the iteration's generation.
  - **Commands on an iterator with a body:** `EffectCompleted`, `EffectFailed` and `GraphReconciliationDecided` act only when the effect id equals the active iteration's expected id (run id from the command's metadata). Any other id of the node's is a no-op.
  - **Recovery** links an iterator's outbox effect when its `loop_instance_id` attribute and its generation are the active iteration's.

- [ ] **Step 1: Write the failing tests** (`iterator_body.rs`). Fixtures: a body plan (`input → iterate (ToolCall body) → terminal`) and the same with a sibling `ToolCall` beside it. Use an `AgentRunInbox` over an in-memory store, as `effect_bridge.rs` does, and the core for the cancel case.
  - `three_iterations_run_one_effect_each_in_turn`: three iterations, each schedule → complete. The ids are distinct and contain `loop=iterate:<i>`, the dedupe keys are distinct, and the node goes `Waiting` then `Running` each time. Each loop instance holds its item and output. The node completes with collected outputs.
  - `an_iteration_cannot_schedule_while_its_effect_is_out`: a second request for another loop instance while iteration 0's effect is out is refused.
  - `a_repeated_schedule_of_the_active_iteration_is_idempotent` (Review Focus 1).
  - `a_request_naming_another_loop_instance_is_refused`.
  - `scheduling_without_an_active_iteration_is_refused`.
  - `a_duplicate_completion_of_an_earlier_iteration_is_a_no_op`.
  - `a_stale_retry_report_for_an_earlier_iteration_changes_nothing` (Review Focus 2).
  - `an_exhausted_iteration_fails_the_graph_and_settles_its_siblings_entry`: `outcome.settled_entries` lists the sibling.
  - `a_parked_iteration_is_re_offered_under_its_own_generation`:
    - a generation-0 completion after the resume is a no-op;
    - the generation-1 id completes the iteration;
    - iteration 1's first id has no `;gen=` suffix;
    - the state is stamped 3.
  - `a_child_workflow_body_waits_as_a_child_workflow` (Review Focus 4).
  - `recovery_links_an_iterations_effect_lost_before_the_graph_write`: an entry scheduled, its graph write dropped. `reconcile_recovered_effects` links it, and its completion completes the iteration.
  - `recovery_leaves_an_earlier_iterations_entry_alone` (Review Focus 5).
  - `a_cancel_while_an_iteration_is_parked_settles_its_entry` (Review Focus 3, through `AgentRunCore::cancel`).
  - `an_iterator_without_a_body_is_still_refused_as_an_effect_node`.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test iterator_body`
  Expected: FAIL. The first schedule is refused `unsupported-graph-effect-node-kind`, today's behaviour.

- [ ] **Step 3: Implement.**

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test iterator_body --test effect_bridge --test failure_injection --test graph_cancellation --test human_checkpoints`
  Expected: PASS.

- [ ] **Step 5: Falsify.** Break each guard, run Step 4's command, and restore it:
  - keep the old scheduling guard (the three-iteration test);
  - complete the node instead of the iteration;
  - fence by the node's generation (the park test);
  - take the loop key from the request;
  - skip recovery's iterator link.

- [ ] **Step 6: Lint and commit** `Schedule an iterator's body one iteration at a time, and route its outcomes by the active iteration (issue #71 item 2)`. Then `cargo clean`.

### Task 5: The run core drives iterations

**Files:**
- Modify: `crates/rakka-agent-workflow/src/runtime.rs` (two crate-private `AgentGraphRuntime` methods beside `complete_node_settling`)
- Modify: `crates/rakka-agent-workflow/src/run_core.rs` (two operations)
- Test:
  - `crates/rakka-agent-workflow/tests/iterator_body.rs`;
  - `crates/rakka-agent-workflow/tests/run_core.rs:1262` (`every_operation_records_its_errors_under_the_actors_phase_names` gains the two).

**Interfaces:**
- Consumes: Tasks 3 and 4, and `settle_cancelled_nodes`.
- Produces:
  - `AgentRunCore::start_graph_iteration(&mut self, plan, node_id: AgentCompiledNodeId, item_ref: Option<ArtifactRef>, now) -> AgentRunRuntimeResult<AgentGraphRuntimeTransition>`, recorded under `start-graph-iteration`. On the bound's failure it settles the cancelled nodes' entries before persisting.
  - `AgentRunCore::complete_graph_iterator(&mut self, plan, node_id: AgentCompiledNodeId, output_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>, now) -> AgentRunRuntimeResult<AgentGraphRuntimeTransition>`, recorded under `complete-graph-iterator`.
  - No new actor command.

- [ ] **Step 1: Write the failing tests.**
  - `the_core_drives_an_iterator_end_to_end` (`iterator_body.rs`): `start_graph_node`, then for two items `start_graph_iteration`, `schedule_graph_node_effect`, a dispatch pass and the bridge's completion through `parts_mut()`. Then `complete_graph_iterator`. The successor is runnable.
  - `the_bound_through_the_core_settles_the_siblings_entry` (`iterator_body.rs`).
  - Two `fails_under!` lines in the phase-name test.

- [ ] **Step 2: Run them to verify they fail.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test iterator_body --test run_core`
  Expected: FAIL to compile.

- [ ] **Step 3: Implement.**

- [ ] **Step 4: Run.**
  Run: `cargo test -p rakka-agent-workflow --all-features --test iterator_body --test run_core --test runtime_actor`
  Expected: PASS.

- [ ] **Step 5: Falsify.** Skip the settle in `start_graph_iteration`: the bound-through-the-core test must fail. Restore.

- [ ] **Step 6: Lint and commit** `Drive an iterator's iterations from the run core (issue #71 item 2)`. Then `cargo clean`.

### Task 6: Docs and validation

**Files:**
- Modify: `CHANGELOG.md` (`## Unreleased`: `### Added`, `### Changed`, `### Validation`)
- Modify: `docs/rakka-compatibility.md` (a new entry, and the schema table)
- Modify: the compiled-graph docs that describe iterators (`docs/plans/compiled_execution_with_graph_schdlr/`, found by `grep -ril iterator`, read whole)
- Modify: `docs/superpowers/specs/2026-11-28-native-iterator-node-design.md` (section 9, "As built")

- [ ] **Step 1: CHANGELOG.**
  - Under `### Added`: the iterator body, the capability, the cap, and the two core operations.
  - Under `### Changed`, behaviour-breaking for every iterator:
    - the bound cancels the rest of the graph (#229);
    - the graph schema version 3, stamped only on a re-offered iteration;
    - new states stamped 2.
  - Under `### Validation`: the `iterator_body.rs` suite.

- [ ] **Step 2: Compatibility.**
  - **What changes.**
  - **What a host meets:**
    - declare the capability;
    - add the iteration index to its reconciliation checkpoint ids, and read the active iteration's generation;
    - the bound now cancels siblings, so settle them.
  - **Mixed builds:**
    - an older build refuses a plan with a body at registration;
    - an older build refuses a state stamped 3;
    - a state at 2 loses nothing in an older build's writes.
  - **The two-step rollout.**

- [ ] **Step 3: The compiled-graph docs and the design's "As built".**

- [ ] **Step 4: Validate.**
  Run: `scripts/validate.sh > <scratchpad>/validate.txt 2>&1; echo "exit=$?"`
  Expected: `exit=0`, and no warning lines.

- [ ] **Step 5: Commit** `Document the native iterator node (issue #71 item 2)`. Then `cargo clean`.
