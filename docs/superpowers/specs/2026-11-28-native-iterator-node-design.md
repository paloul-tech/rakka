# A native iterator node with an effect body (issue #71 item 2, with #229)

## 1. Why

rakka.host lets a workflow step repeat over an array. Upstream cannot run an
effect per iteration, so the host unrolls every iterated step at compile time
into three synthetic roles (`rakka-host-catalog/src/workflow/iterators.rs`):
- a selector `Branch`;
- up to 32 body copies, each a full effect node with the step's target;
- a collector `Join`.

That unroll costs the host three tables, a sequential policy in its driver's
runnable-node pass (its ruling 6), and two compile-time caps: 32 copies per
iterator and 128 per definition, because every copy is a node in the plan and
a node state in every run.

Upstream's `Iterator` node today is a controller only:
- **An iteration is a loop instance of the node itself**
  (`AgentGraphLoopInstanceState`), and the scheduler runs one at a time:
  `start_iterator_iteration` refuses while one is active
  (`graph_scheduler.rs:441`).
- **Nothing runs an effect per iteration.**
  - The effect bridge refuses an `Iterator` as an effect node
    (`effect_kind_for_node`, `wait_reason_for_effect_node`).
  - Plan validation refuses a target, a credential binding and a retry policy
    on one (`compiled_plan.rs:1636-1660`).
  - A separate body node carries only the first iteration's effect: the
    scheduling guard admits a `Waiting` node only for an effect id it already
    holds (`ensure_node_can_schedule_effect`; the host's spike,
    `docs/specs/2026-09-09-a7-iterator-spike.md`, check 3).

**#229 belongs here.** When an iteration would exceed the bound,
`start_iterator_iteration` fails the graph without cancelling its other
unresolved nodes (`graph_scheduler.rs:470-484`), so their outbox entries stay
due.

## 2. The owner's decisions (2026-11-28)

- **Shape (b): a self-contained iterator.** The `Iterator` node itself carries
  its body's target and effect kind, and schedules one effect per iteration.
  The spike's shape, a controller plus a sibling body node kept `Waiting`, was
  rejected: the host would still pair two nodes by hand, and the plan has no
  link between them.
- **Iterations run one at a time,** as the scheduler and the host's own
  policy do today. Parallel iterations are out.
- **The owner starts each iteration,** with its item reference, and finishes
  the node with its collected result. Upstream never reads payloads, so the
  item count, each item and the collected array are the owner's. Upstream
  advancing on its own was rejected: it needs state for every item up front,
  and saves the host little, since the owner still schedules every effect.
- **The body is declared as a kind on the iterator policy** (approach A,
  section 4). A nested body node, or a target attribute naming the kind, was
  rejected.
- **Each iteration counts its own re-offers** (its effect generation). Every
  iteration's first effect is generation 0, so the host's re-send count stays
  right and no effect id depends on an earlier iteration. A generation shared
  by the whole node, which needs no new saved field, was rejected for that.

## 3. Goals, non-goals, anti-goals

- **Goals:**
  - one `Iterator` node can run an effect per iteration, one iteration at a
    time, under the owner's direction;
  - each iteration's effect has its own derived identity and generation, and
    its completion, failure or reconciliation is routed to that iteration;
  - an iterator that exceeds its bound fails the graph and cancels the
    graph's other unresolved nodes, as every other path that ends a graph
    does, so their entries can be settled (#229);
  - the host can drop its selector, copies and collector.
- **Non-goals:**
  - parallel iterations;
  - partial success, where one iteration fails and the node continues (the
    host's `continueOnError`, deferred there too);
  - a body that is a sub-graph, a human checkpoint, a timer or an audit event;
  - upstream reading items or assembling the collected result;
  - runtime events for iterations (`LoopIterationStarted` and
    `LoopIterationCompleted` exist; upstream emits no runtime events);
  - changing an iterator that declares no body, other than the bound (#229).
- **Anti-goals:**
  - a plan an older build would run differently. A plan that uses the new
    field must fail closed on a build without this change, whatever the body
    kind;
  - a run that an older build, rolled back to, could change into one this
    build mishandles;
  - existing plans or graph states that change their bytes;
  - an iteration's effect that one cancellation, failure or recovery path does
    not cover.

## 4. Approaches considered

| Decision | Options | Chosen |
| --- | --- | --- |
| **Shape** | (a) controller + sibling body node kept `Waiting`; (b) the iterator node is the effect node | (b) |
| **Who advances** | the owner starts each iteration; upstream advances on its own once given every item | the owner |
| **How the body is declared** | A. a `body_kind` on `AgentCompiledIteratorPolicy`, with the body's target and policy refs on the iterator node; B. a full body node nested in the iterator; C. a target attribute naming the effect kind | A |
| **Generation** | per iteration; per node | per iteration |
| **How a command finds its iteration** | store the iteration's effect id on the loop instance; derive the active iteration's expected effect id | derive (section 5.4) |

- **B** needs a node inside a node, with its own id, ports and validation:
  more plan format than the goal needs.
- **C** is a string that validation cannot check the way it checks a real node
  of that kind.
- **A stored effect id** is lost when an older build re-encodes the graph
  state (it keeps no field it does not know), and back on this build the
  active iteration would then match no completion and wait for good. The
  expected id is derived from what every build keeps (my call, from the
  builder check).

## 5. The design

### 5.1 The compiled plan

- **`AgentCompiledIteratorPolicy` gains `body_kind: Option<AgentCompiledNodeKind>`,**
  serialized only when set, so every existing plan keeps its bytes and any
  fingerprint computed over them. It also gets a builder that sets it.
- **The body kind must be an effect kind the bridge can schedule:**
  `ModelCall`, `ToolCall`, `ProcessCall`, `HttpCall`, `GrpcCall`,
  `StreamPublish`, `ArtifactWrite`, `Notification` or `ChildWorkflowCommand`.
  Any other kind is refused. `AuditEvent` is out: it takes no target, and the
  bridge needs one for every effect it mints (`effect_bridge.rs:2441-2447`),
  so such a body could never schedule (my call, from the builder check).
- **An iterator with a body is validated as its body kind is** for the fields
  that kind governs:
  - its `target`, which every allowed body kind requires, including the effect
    target attributes the bridge reads;
  - its `credential_binding_ref`;
  - its retry, timeout and concurrency policy refs.

  Its ports and its `config_ref` follow the iterator's own rules. An iterator
  without a body is validated exactly as today.
- **A plan with a body must declare a new runtime capability**
  (`compatibility.required_capabilities`), which this build's runtime
  advertises. A build without this change refuses the plan at validation with
  `MissingRuntimeCapability` (`compiled_plan.rs:1481-1487`), whatever the body
  kind (my call, from the builder check). The target on the iterator is
  refused by such a build too, but the capability is what the fail-closed
  guarantee rests on.
- **A bound for an iterator with a body:** at most
  `AGENT_GRAPH_ITERATOR_BODY_MAX_ITERATIONS`, set at **128**.
  - Each iteration leaves an effect id on the node state and a loop instance in
    the run's durable record, so `max_iterations` bounds that record's growth.
  - Nothing bounds it today, but no effect rides on one today.
  - 128 matches the host's per-definition total.
  - My call; the owner can move it.
- **No new error code.** A refusal uses `InvalidIteratorPolicy`
  (`invalid_iterator_policy`), `MissingRuntimeCapability`, or the code a node
  of the body kind would get.
- **The plan schema version stays 1.**

### 5.2 The graph state

- **`AgentGraphLoopInstanceState` gains `effect_generation: u32`**: how many
  times reconciliation re-offered this iteration's effect. It is serialized
  only when it is not zero, so every existing graph state, and every iteration
  never re-offered, keeps its bytes.
- **An iterator with a body leaves its node's `effect_generation` at 0.** The
  iteration's own generation suffixes its effect id and dedupe key, as a
  node's does for an effect node.
- **The iterator's node state keeps every iteration's effect id** in
  `scheduled_effect_ids`, as any effect node does. Cancellation's settle
  (`settle_cancelled_nodes`, #71 item 4), `node_id_for_effect` and recovery
  find them there without change.
- **The graph schema version goes to 3, stamped by need.**
  - `CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION` becomes 3. A state is stamped 3
    only when an iteration's generation first goes above 0, the one write that
    stores the new field.
  - Everything else keeps stamping the version its content needs. A new state
    is stamped 2, as every state is stamped today, and a park keeps raising a
    state to 2, not to the current version. So an older build reads every
    run it could read before.
  - A build without this change refuses a state stamped 3 (its runner checks
    the version, `runner.rs:1129-1139`), so it cannot re-encode one and drop
    the generation.
- **What an older build does with a run that has an iterator body, at version
  2** (no iteration re-offered): its bridge refuses every command on the run
  with `invalid-compiled-plan`, because it validates the plan first
  (`effect_bridge.rs:1437-1444`). Its runner and recovery still write the
  state, but there is nothing in it for them to drop. A recovery re-link it
  makes is the same link this build makes (5.4). Back on this build the run
  goes on.

### 5.3 The scheduler

- **Starting an iteration takes an optional item reference,** recorded on the
  new loop instance. The spike had to write `item_ref` by hand (check 8). A
  new method, so `start_iterator_iteration`'s signature is unchanged.
- **The bound (#229, every iterator):** when the next index reaches
  `max_iterations`, the node fails under `iterator-bound-exceeded` and the
  graph fails, as today. The graph's other unresolved nodes and loop instances
  are now also cancelled and listed in the transition's changed nodes, as
  `fail_node` does. A caller settles their entries before persisting
  (`settle_cancelled_nodes`). This applies to iterators without a body too;
  rakka.host compiles no `Iterator` node today (its ruling 12).
- **The iteration transitions an iterator with a body needs:**
  - **wait:** the node goes `Running → Waiting` on the active iteration's
    effect;
  - **complete:** the active iteration is `Completed` with the effect's output
    ref, keyed by the node's first output port, as an effect node's output is
    (`first_output_ref`). The node returns `Waiting → Running` for the owner's
    next iteration;
  - **fail:** the active iteration is `Failed`, and the node and the graph
    fail as `fail_waiting_node` fails them. The graph's other unresolved nodes
    are cancelled, and the failed iteration is marked `Failed`, not
    `Cancelled`;
  - **park and resume:** a park keeps the active iteration `Running`. A
    `NotExecuted` resume bumps the **active iteration's** generation, not the
    node's, and stamps the state 3 (5.2).

  Retry-scheduled failures leave the node waiting, as for any effect node.
- **The old per-iteration transition, `complete_iterator_iteration`,** is
  refused on an iterator with a body: there the iteration completes from its
  effect.
- **Completing the node takes its collected outputs:** the owner's
  output refs, keyed by port. That is what successors read, as they read any
  node's outputs. A new method, so `complete_iterator_node` stays as it is.
  The existing rules hold: no active iteration, and the recorded iterations
  within the bound. Zero iterations is allowed, as today.

### 5.4 The effect bridge

- **Kind and wait reason.** An `Iterator` with a body maps to its body kind's
  effect kind and wait reason (`ChildWorkflow` for `ChildWorkflowCommand`,
  `Effect` otherwise). An `Iterator` without a body is refused as today.
- **The active iteration's expected effect id** is the id the bridge would
  mint for that iteration now: from the run, the plan's fingerprint, the node,
  the loop key `<node>:<i>`, the body's effect kind and target class, and the
  iteration's generation. Every command that names an iterator's effect is
  matched against it. Nothing about it is stored.
- **Scheduling** (`schedule_node_effect` on an iterator with a body):
  - it needs an active iteration *i*; with none it is refused;
  - the loop key is derived, `<node>:<i>`, and the generation is the
    iteration's. A request that names another loop instance is refused;
  - a `Running` node schedules: it waits on the effect, and the id joins the
    node's `scheduled_effect_ids`;
  - a `Waiting` node whose expected id is the one being scheduled is an
    idempotent repeat, as for any effect node. Any other schedule on a
    `Waiting` node is refused: one effect per iteration at a time.
- **`EffectCompleted`, `EffectFailed` and a reconciliation decision on an
  iterator:**
  - the node is found by `node_id_for_effect`, as today;
  - when the effect id is the active iteration's expected id, the command acts
    on that iteration, through 5.3's transitions;
  - any other id of the node's (an earlier iteration, or a superseded
    generation) is a no-op, as a superseded generation is today. This
    replaces the node-generation fence for an iterator with a body.
- **`EffectFailed`:**
  - **retry scheduled:** the node keeps waiting;
  - **exhausted or terminal:** the iteration fails (5.3). The graph's other
    cancelled nodes' entries are settled before the transition is handed back,
    as the bridge's failure paths already do (#71 item 4);
  - **reconcile:** the node parks, as any effect node parks (#110).
    `NotExecuted` resumes it, with the iteration's generation bumped. The
    owner schedules the same iteration's effect again, under its new expected
    id. `Abandon` fails it, as exhaustion does.
- **Recovery** (`reconcile_recovered_effects`). An outbox entry for the
  iterator whose id is the active iteration's expected id, and which the node
  state does not yet hold, is linked to the node: the crash fell between the
  outbox write and the graph write. Any other entry for the iterator is left
  alone, as one for a resolved node is.
- **Human checkpoints and timers** on an iterator stay refused.

### 5.5 The run core

Two operations, each boxed and recorded under its own phase, as every core
operation is:
- **`start_graph_iteration(plan, node_id, item_ref, now)`.** It starts the next
  iteration. On the bound's failure it settles the cancelled nodes' entries
  before persisting, as `complete_graph_node` does.
- **`complete_graph_iterator(plan, node_id, outputs, now)`.** It completes the
  iterator with its collected outputs.

`start_graph_node` and `schedule_graph_node_effect` already serve an iterator.
`complete_graph_node` stays refused for one, by the scheduler. The bridge's
`accept_and_apply_*` paths are composed by the owner, as for any effect node.

### 5.6 Cancellation

Cancelling the graph cancels the iterator node and its running iteration
(`cancel_unresolved_nodes`, `cancel_unresolved_loop_instances`). The node's
`scheduled_effect_ids` hold every iteration's effect id, so the run's `Cancel`
settles the iteration's entry (#71 item 4) with no further change.

### 5.7 What rakka.host meets

- **Compile:** an iterated step becomes one `Iterator` node:
  - `body_kind` is the step's kind;
  - the step's resolved target, credential binding and policy refs go on the
    iterator node;
  - `max_iterations` is at most 128;
  - the plan declares the new runtime capability.

  The selector, copies and collector go, with their three tables and
  `ITERATOR_MAX_COPIES`.
- **Drive:**
  1. start the node;
  2. for each item: check the count against the bound first (as the host's
     `iterator_bound_exceeded` does), call `start_graph_iteration` with the
     item's ref, then `schedule_graph_node_effect`, then dispatch;
  3. the bridge completes each iteration from its `EffectCompleted`;
  4. after the last iteration, write the collected array and call
     `complete_graph_iterator` with it.
- **Reconciliation:** the host's checkpoint id is built from node, attempt and
  generation (`reconciliation_checkpoint_id`), and its re-send count from the
  effect id's generation. For an iterator, all iterations share the node id
  and the attempt, so the checkpoint id must add the iteration index, and the
  generation it reads is the active iteration's, not the node's (which stays
  0). The re-send count read from the effect id stays right.
- **Narration:** a copy's events become the iterator node's, with the
  iteration index, which `AgentGraphLoopInstanceState` carries.
- **Rollout:** publish plans with a body only after every node runs this
  build.

## 6. Proof

| Case | Asserted |
| --- | --- |
| **A plan with a body** | a `ToolCall` body with a target and the capability registers. Without its target it is refused, as a `ToolCall` node is. An `AuditEvent` or `Branch` body, or `max_iterations` over 128, is refused under `invalid_iterator_policy`. An iterator without a body validates and encodes exactly as before |
| **The fail-closed registration** | a catalog that does not advertise the new capability (an older build's) refuses a plan with a body, under `missing-runtime-capability`, for a `ToolCall` body |
| **Three iterations, one at a time** (the spike's check 3, which failed) | each iteration schedules under `<node>:<i>`, generation 0, with a distinct effect id and dedupe key. The node goes `Waiting`, then `Running`, each time. Each loop instance holds its item and its output. `complete_graph_iterator` makes the successor runnable, with the collected output |
| **Scheduling while an iteration's effect is out** | refused |
| **A request naming another loop instance** | refused |
| **A duplicate `EffectCompleted` for iteration 0, after iteration 1 started** | a no-op |
| **An exhausted failure in iteration 1** | iteration 1 `Failed`, the node and the graph `Failed`. A sibling is `Cancelled` and its entry settled, before the owner persists |
| **A reconciliation park in iteration 0** | `NotExecuted` re-offers iteration 0 under its generation 1 and stamps the state 3. A completion of the generation-0 id is a no-op, and the generation-1 completion completes it. Iteration 1's first effect is then generation 0 |
| **A crash between an iteration's outbox write and its graph write** | recovery links the effect to the node; its completion completes the iteration |
| **The bound (#229), through `start_graph_iteration`** | the node and the graph fail, a sibling is `Cancelled`, and its entry is settled |
| **The bound, through the scheduler alone, on an iterator without a body** | the same cancellation in the transition's changed nodes |
| **A cancel during an iteration** | the iteration's entry is settled, and the loop instance is `Cancelled` |
| **Byte stability** | a graph state with no iterator body, and one whose iterations were never re-offered, encodes to the bytes it had and stays stamped 2. A new state and a park are stamped 2 |
| **An older build's view** | a state stamped 3 is refused by a runner capped at version 2 |

**Falsification.** Each guard is broken in turn, and its own test must fail:
- keep the old scheduling guard (the three-iteration case);
- complete the node instead of the iteration;
- match a command against the node's generation instead of the iteration's (the park case);
- drop the derived loop key's check;
- drop the capability requirement (the fail-closed case);
- stamp a new state with the current version (byte stability);
- drop the sibling cancellation at the bound;
- skip the settle in `start_graph_iteration`;
- skip the expected-id link in recovery.

## 7. Docs

- **`CHANGELOG.md` (Unreleased):** the iterator body, the bound's
  cancellation (behaviour-breaking for every iterator), the graph schema
  version 3, and the two core operations.
- **`docs/rakka-compatibility.md`:**
  - the plan field and the capability, and the fail-closed registration on an
    older build;
  - the graph-state field, the schema version 3 stamped only on a re-offered
    iteration, and byte stability;
  - the bound's behaviour change;
  - the two-step rollout: every node on this build, then plans with a body.
- **The compiled-graph docs** that describe iterator semantics
  (`docs/plans/compiled_execution_with_graph_schdlr/`, wherever iterators are
  described) say what a body does. The builder finds them.
- **The durable-record and schema tables** (for example the compatibility
  doc's schema-version table and its claim that the version gate is what an
  additive bump relies on) list graph schema version 3.

## 8. Left to the builder

- The names of the new scheduler and bridge functions, the field builders, the
  capability label, and the cap constant, within section 5.
- Which existing error answers each refusal in 5.4. A new code only if none
  fits, named in the compatibility doc.
- Whether the iteration transitions in 5.3 are public scheduler methods or
  bridge-internal, given that an owner composing its own writes may need them.
- The `node_kind` and `target_class` attributes an iteration's effect carries.
- Whether the actor gains commands for the two new core operations.
- Where the tests live: a new file for the iterator body, plus additions to
  the scheduler, plan-contract, graph-state and run-core suites.
