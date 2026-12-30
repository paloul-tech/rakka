//! A transition that records a graph node's inputs (issue #71 item 5).
//!
//! `AgentGraphNodeState.input_refs` had no writer but the node state's own
//! builder. `AgentGraphScheduler::record_node_inputs` records artifact refs
//! on a node's declared input ports, validated against the compiled plan,
//! and changes nothing about what the graph schedules next.

use std::collections::BTreeMap;

use rakka_agent_workflow::{
    AgentCompiledExecutionPlan, AgentCompiledNodeId, AgentCompiledNodeKind, AgentCompiledPlanEdge,
    AgentCompiledPlanFingerprint, AgentCompiledPlanId, AgentCompiledPlanNode,
    AgentCompiledPlanPort, AgentCompiledPortDirection, AgentCompiledPortId, AgentGraphNodeState,
    AgentGraphNodeStatus, AgentGraphRunState, AgentGraphScheduler, AgentGraphSchedulerError,
    AgentGraphWaitReason, AgentTimestampMillis, AgentWorkflowId, ArtifactKind, ArtifactRef,
    RedactionStatus, WorkflowDefinitionVersion, CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
    CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION,
};

#[test]
fn inputs_are_recorded_on_a_declared_input_port() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let state = running_transform(&scheduler, &plan);
    // Below the version this build writes, so a restamp would show.
    assert!(state.graph_schema_version < CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION);
    let mut expected = state.clone();
    expected.scheduler_revision += 1;
    let transform = expected
        .node_states
        .get_mut(&AgentCompiledNodeId::new("transform"))
        .expect("the node state exists");
    transform.input_refs = inputs(&[("payload", "a")]);
    transform.updated_at = ts(200);

    let transition = scheduler
        .record_node_inputs(
            &plan,
            state,
            "transform",
            inputs(&[("payload", "a")]),
            ts(200),
        )
        .expect("a declared input port records");

    assert_eq!(
        transition.state, expected,
        "the node's inputs, its time and the revision change, and nothing else"
    );
    assert_eq!(
        transition.changed_node_ids,
        vec![AgentCompiledNodeId::new("transform")]
    );
    assert!(transition.runnable_node_ids.is_empty());
}

#[test]
fn a_second_port_is_merged_and_a_new_ref_replaces_the_old() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let mut state = running_transform(&scheduler, &plan);
    for (port, artifact) in [("payload", "a"), ("context", "c"), ("payload", "b")] {
        state = scheduler
            .record_node_inputs(
                &plan,
                state,
                "transform",
                inputs(&[(port, artifact)]),
                ts(200),
            )
            .expect("the inputs record")
            .state;
    }

    assert_eq!(
        node_state(&state, "transform").input_refs,
        inputs(&[("context", "c"), ("payload", "b")])
    );
}

#[test]
fn recording_the_same_inputs_again_changes_nothing() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let state = running_transform(&scheduler, &plan);
    let once = scheduler
        .record_node_inputs(
            &plan,
            state,
            "transform",
            inputs(&[("payload", "a")]),
            ts(200),
        )
        .expect("the inputs record")
        .state;

    let again = scheduler
        .record_node_inputs(
            &plan,
            once.clone(),
            "transform",
            inputs(&[("payload", "a")]),
            ts(210),
        )
        .expect("the same inputs record again");
    assert!(again.changed_node_ids.is_empty());
    assert_eq!(again.state, once, "a replay is byte-for-byte the same");

    let empty = scheduler
        .record_node_inputs(&plan, once.clone(), "transform", BTreeMap::new(), ts(220))
        .expect("an empty map records nothing");
    assert!(empty.changed_node_ids.is_empty());
    assert_eq!(empty.state, once);
}

#[test]
fn an_undeclared_or_output_port_is_refused() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let state = running_transform(&scheduler, &plan);

    for refused in [
        inputs(&[("payload", "a"), ("nope", "x")]),
        // `result` is the node's output port.
        inputs(&[("result", "x")]),
    ] {
        let error = scheduler
            .record_node_inputs(&plan, state.clone(), "transform", refused, ts(200))
            .expect_err("a port the node does not declare as an input is refused");
        assert!(
            matches!(
                &error,
                AgentGraphSchedulerError::InvalidNodeInputs { node_id, .. }
                    if node_id.as_str() == "transform"
            ),
            "{error:?}"
        );
        assert_eq!(error.code(), "invalid-graph-node-inputs");
    }
}

#[test]
fn an_ended_node_is_refused() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let running = running_transform(&scheduler, &plan);

    // Set directly: the check reads only the node's own status. The scheduler
    // ends the graph as it fails or cancels a node, so of these only a
    // completed or a skipped node is met in a graph that is still open; the
    // others are refused here all the same, not by the graph's end alone.
    for ended in [
        AgentGraphNodeStatus::Completed,
        AgentGraphNodeStatus::Failed,
        AgentGraphNodeStatus::Cancelled,
        AgentGraphNodeStatus::Skipped,
        AgentGraphNodeStatus::Terminal,
    ] {
        let mut state = running.clone();
        state
            .node_states
            .get_mut(&AgentCompiledNodeId::new("transform"))
            .expect("the node state exists")
            .status = ended;

        let error = scheduler
            .record_node_inputs(
                &plan,
                state,
                "transform",
                inputs(&[("payload", "a")]),
                ts(200),
            )
            .expect_err("an ended node records no inputs");

        assert!(
            matches!(
                &error,
                AgentGraphSchedulerError::InvalidNodeInputs { reason, .. }
                    if reason == "the node has already ended"
            ),
            "{ended:?}: {error:?}"
        );
    }
}

/// A waiting node's inputs are locked: what it is waiting on (a person's
/// decision, an effect, a timer) was given those inputs, so a different or
/// a new ref is refused. The identical replay still records nothing and is
/// accepted.
#[test]
fn a_waiting_node_keeps_its_inputs() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let state = running_transform(&scheduler, &plan);
    let state = scheduler
        .record_node_inputs(
            &plan,
            state,
            "transform",
            inputs(&[("payload", "a")]),
            ts(200),
        )
        .expect("the inputs record while running")
        .state;
    let waiting = scheduler
        .wait_node(
            &plan,
            state,
            "transform",
            AgentGraphWaitReason::Human,
            ts(210),
        )
        .expect("transform waits on a person")
        .state;

    for refused in [inputs(&[("payload", "b")]), inputs(&[("context", "c")])] {
        let error = scheduler
            .record_node_inputs(&plan, waiting.clone(), "transform", refused, ts(220))
            .expect_err("a waiting node's inputs are locked");
        assert!(
            matches!(
                &error,
                AgentGraphSchedulerError::InvalidNodeInputs { reason, .. }
                    if reason == "the node is waiting, so its inputs are locked"
            ),
            "{error:?}"
        );
    }

    let replay = scheduler
        .record_node_inputs(
            &plan,
            waiting.clone(),
            "transform",
            inputs(&[("payload", "a")]),
            ts(230),
        )
        .expect("the identical replay is accepted");
    assert!(replay.changed_node_ids.is_empty());
    assert_eq!(replay.state, waiting);
}

#[test]
fn a_pending_node_records_inputs_and_stays_pending() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let state = running_transform(&scheduler, &plan);
    let before = node_state(&state, "terminal").clone();
    assert_eq!(before.status, AgentGraphNodeStatus::Pending);
    let others = other_nodes(&state, "terminal");

    let transition = scheduler
        .record_node_inputs(
            &plan,
            state,
            "terminal",
            inputs(&[("result", "r")]),
            ts(200),
        )
        .expect("a pending node records its inputs");

    let after = node_state(&transition.state, "terminal");
    assert_eq!(after.input_refs, inputs(&[("result", "r")]));
    assert_eq!(after.status, AgentGraphNodeStatus::Pending);
    assert_eq!(after.dependencies_ready, before.dependencies_ready);
    assert!(transition.runnable_node_ids.is_empty());
    assert_eq!(other_nodes(&transition.state, "terminal"), others);
}

#[test]
fn an_unknown_node_and_a_terminal_graph_are_refused() {
    let scheduler = AgentGraphScheduler::new();
    let plan = inputs_plan();
    let state = running_transform(&scheduler, &plan);

    let unknown = scheduler
        .record_node_inputs(
            &plan,
            state.clone(),
            "ghost",
            inputs(&[("payload", "a")]),
            ts(200),
        )
        .expect_err("an unknown node is refused");
    assert_eq!(unknown.code(), "unknown-graph-node", "{unknown:?}");

    let cancelled = scheduler
        .cancel_graph_run(&plan, state, ts(300))
        .expect("the graph cancels")
        .state;
    let terminal = scheduler
        .record_node_inputs(
            &plan,
            cancelled,
            "transform",
            inputs(&[("payload", "a")]),
            ts(310),
        )
        .expect_err("a terminal graph is refused");
    assert_eq!(terminal.code(), "terminal-graph", "{terminal:?}");
}

// --- Fixtures ---

/// `input` → `transform` → `terminal`, where `transform` takes `payload`
/// from `input` and an optional `context` no edge feeds.
fn inputs_plan() -> AgentCompiledExecutionPlan {
    let input = AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "input"),
    );
    let transform = AgentCompiledPlanNode::new("transform", AgentCompiledNodeKind::Transform)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "input",
        ))
        .input_port(
            AgentCompiledPlanPort::new("context", AgentCompiledPortDirection::Input, "context")
                .optional(),
        )
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            "result",
        ));
    let terminal =
        AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal).input_port(
            AgentCompiledPlanPort::new("result", AgentCompiledPortDirection::Input, "result"),
        );

    AgentCompiledExecutionPlan::new(
        AgentCompiledPlanId::new("plan-node-inputs-v1"),
        AgentWorkflowId::new("workflow-node-inputs"),
        "node-inputs",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new("sha256:node-inputs"),
    )
    .entry_node("input")
    .node(input)
    .node(transform)
    .node(terminal)
    .edge(AgentCompiledPlanEdge::new(
        "edge-input-transform",
        "input",
        "payload",
        "transform",
        "payload",
    ))
    .edge(AgentCompiledPlanEdge::new(
        "edge-transform-terminal",
        "transform",
        "result",
        "terminal",
        "result",
    ))
}

/// The graph with `input` completed and `transform` running.
fn running_transform(
    scheduler: &AgentGraphScheduler,
    plan: &AgentCompiledExecutionPlan,
) -> AgentGraphRunState {
    let state = scheduler
        .initialize_state(plan, ts(100))
        .expect("the graph initializes");
    let state = scheduler
        .mark_ready_nodes_runnable(plan, state, ts(110))
        .expect("input is ready")
        .state;
    let state = scheduler
        .start_node(plan, state, "input", ts(120))
        .expect("input starts")
        .state;
    let state = scheduler
        .complete_node(plan, state, "input", ts(130))
        .expect("input completes")
        .state;
    let state = scheduler
        .mark_ready_nodes_runnable(plan, state, ts(140))
        .expect("transform is ready")
        .state;
    scheduler
        .start_node(plan, state, "transform", ts(150))
        .expect("transform starts")
        .state
}

fn inputs(pairs: &[(&str, &str)]) -> BTreeMap<AgentCompiledPortId, ArtifactRef> {
    pairs
        .iter()
        .map(|(port, artifact)| (AgentCompiledPortId::new(*port), artifact_ref(artifact)))
        .collect()
}

fn artifact_ref(id: &str) -> ArtifactRef {
    ArtifactRef {
        artifact_id: id.to_string(),
        kind: ArtifactKind::ToolOutput,
        uri: format!("memory://node-inputs-tests/{id}"),
        checksum: None,
        content_type: None,
        byte_len: None,
        retention_class: None,
        encryption: None,
        redaction: RedactionStatus::ReferenceOnly,
        created_at: ts(90),
        metadata: BTreeMap::new(),
    }
}

/// Every node state but `node_id`'s.
fn other_nodes(
    state: &AgentGraphRunState,
    node_id: &str,
) -> BTreeMap<AgentCompiledNodeId, AgentGraphNodeState> {
    let mut others = state.node_states.clone();
    others.remove(&AgentCompiledNodeId::new(node_id));
    others
}

fn node_state<'a>(state: &'a AgentGraphRunState, node_id: &str) -> &'a AgentGraphNodeState {
    state
        .node_states
        .get(&AgentCompiledNodeId::new(node_id))
        .expect("the node state exists")
}

const fn ts(millis: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(millis)
}
