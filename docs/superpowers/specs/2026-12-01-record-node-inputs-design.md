# A transition that records a graph node's inputs (issue #71 item 5)

**Status:** the owner chose option 1, "a scheduler transition that records a node's inputs", on 2026-12-01. This short design awaits approval. **Branch:** `record-node-inputs`, off `main` at `976e3ee8`.

## 1. Intent

`AgentGraphNodeState.input_refs` (input artifact refs keyed by input port) is declared in the durable graph state, but no transition writes it. Its only writer is the node state's own builder, `input_ref`. Nothing upstream reads it either.

rakka.host fills it itself. When it opens a human checkpoint, its `record_input_ref` (`rakka-host-workflow/src/driver/substrate.rs`) puts the request's `payload_ref` on the node's `in` port, through that builder, in the same single write. Its events and run views then read `input_refs` to show the value a resolver is asked to approve.

That value is the host's own projection of the predecessor's output, which it writes as an artifact. So deriving inputs from the plan's edges would not give it. The host needs to name the artifact itself, through a transition upstream owns and validates.

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - A scheduler transition that records artifact refs on a node's declared input ports, validated against the compiled plan.
  - A run-core operation that persists it, for an owner that does not compose its own writes.
  - The host can replace `record_input_ref` with the transition, on the same in-memory state, still in one write.
- **Non-goals.**
  - **Filling inputs from predecessors' outputs along edges.** The host's value is not an output.
  - **Recording inputs automatically** from an effect's or checkpoint's `payload_ref` (option 2, not chosen).
  - **Inputs taken at `start_node` or `wait_node`** (option 3, not chosen).
  - **An actor command.** As for issue #71 item 2's iterator operations, the actor gains no arm.
  - **Validating output refs against output ports.** Completion writes them unchecked today, and that stays.
- **Anti-goals.**
  - **No scheduling meaning.** Recording inputs changes no node status, readiness, attempt, wait reason or effect generation, and no graph terminal status.
  - **No durable shape or schema change.** The field exists in every build that reads graph state, so the stamp is left as it is.

## 3. Approaches

- **1. A scheduler transition that records a node's inputs.** Chosen by the owner.
- **2. The bridge records the request's `payload_ref` when it opens a checkpoint or schedules an effect.** Not chosen: it would have to guess the port when a node has several.
- **3. `start_node` / `wait_node` variants that take inputs.** Not chosen: inputs could be set only at that moment.

## 4. Design

### The transition

`AgentGraphScheduler::record_node_inputs(&self, plan, state, node_id: impl Into<AgentCompiledNodeId>, input_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>, now) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition>`.

**It refuses:**
- a terminal graph (`terminal-graph`);
- a node the plan does not hold (`unknown-graph-node`);
- a node the state does not hold (`missing-graph-node-state`);
- under the new `AgentGraphSchedulerError::InvalidNodeInputs { node_id, reason }`, code `invalid-graph-node-inputs`:
  - a port the plan node does not declare as an input port, named in `reason`. Every port is checked before anything is written.
  - a node already `Completed`, `Skipped`, `Failed`, `Cancelled` or `Terminal`. A node's inputs are recorded while it can still use them.

**It allows** a node in any other status, `Pending` included, and any node kind, an iterator with a body included. An iterator's per-item refs stay on its loop instances.

**What it writes:**
- Each given port's ref is recorded. A port already holding a different ref is replaced, so the latest value wins while the node is unresolved. Ports not given are kept.
- When anything changed:
  - the node's `updated_at` becomes `now`;
  - the transition lists the node in `changed_node_ids`;
  - the graph state's `scheduler_revision` and timestamps move as for the scheduler's other node writes.
- **Idempotent.** Recording the refs a node already holds changes nothing and lists no node, so a replayed write is byte-for-byte the same. An empty map is also a no-op.

### The rest

- **The run-core operation.** `AgentRunCore::record_graph_node_inputs(plan, node_id, input_refs, now)`, recorded under `record-graph-node-inputs`. It persists through `update_graph_state` as `start_graph_node` does, and returns what `start_graph_node` returns.
- **Source-breaking.** `AgentGraphSchedulerError` is not `#[non_exhaustive]`, so an exhaustive match needs the new arm. rakka.host matches on none of its variants.

## 5. Proof

- **Records.** On a running node with one declared input port, the ref is recorded. Status, readiness, attempt and effect generation are unchanged, and the node is listed as changed.
- **Merges.** A second port is merged in, and a different ref on the same port replaces the first.
- **Idempotent.** Recording the same refs again lists no changed node and leaves the state equal, and so does an empty map.
- **Refusals:**
  - an undeclared port, and an output port named as an input, are refused `invalid-graph-node-inputs`, with nothing written even when other ports in the call are valid;
  - an ended node is refused the same way;
  - an unknown node is refused `unknown-graph-node`;
  - a terminal graph is refused `terminal-graph`.
- **The core operation** persists the ref (visible after a fresh core recovers) and records its phase.
- **Falsify:** remove each refusal and the idempotence check, and its test fails.

## 6. Docs

- **`docs/rakka-compatibility.md`:** a new issue #71 item 5 entry. It covers what changes, what the host meets (it can replace `record_input_ref`), the source break, and mixed builds: nothing durable changes shape, and an earlier build reads and keeps the refs.
- **`CHANGELOG.md`:** under "Added".
- **After merge,** the #71 item 5 report and the host's migration note go on #71.

## 7. Left to the builder

- The exact `reason` strings.
- How the transition moves `scheduler_revision`, matching the scheduler's other node writes.
- Test layout.

## 8. As built

- **Inputs lock once a node is `Waiting` (owner, 2026-12-01).** The whole-branch review pointed out that "latest wins" let a different ref replace a node's input after a human checkpoint opened on it. rakka.host's decision path reads that port as the gated input (`entity/checkpoint.rs`, `gated_input`), so the swap would change what a person approves. The owner chose option B of three: (A) keep latest wins, (B) lock once `Waiting`, (C) lock only while waiting on a person.
  - A `Waiting` node refuses a different or new ref under `invalid-graph-node-inputs`, with the reason "the node is waiting, so its inputs are locked".
  - The identical replay, and an empty map, are still accepted as no-ops.
  - **My reading, recorded as a ruling.** The lock follows the status, so a node resumed from a park to `Running` accepts refs again. Remembering that a node has waited would need a new durable field.
  - rakka.host records its input while the node is `Running`, just before opening the checkpoint, so the lock never refuses it.
- **§4's idempotence holds only on a node that has not ended.** A replay of the same refs on an ended node, or on a terminal graph, is refused like any write there. The docs now say so.
- **Falsification counts.** With each check removed, only its own tests fail:
  - the ended-node check: `an_ended_node_is_refused`;
  - the port check: `an_undeclared_or_output_port_is_refused` and the core test's refusal;
  - the idempotence early return: `recording_the_same_inputs_again_changes_nothing`;
  - the waiting lock: `a_waiting_node_keeps_its_inputs`.
