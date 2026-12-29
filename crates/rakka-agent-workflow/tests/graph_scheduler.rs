//! Compiled graph scheduler core tests.

use std::collections::BTreeMap;

use rakka_agent_workflow::{
    AgentCompiledEdgeId, AgentCompiledEdgeMergeBehavior, AgentCompiledExecutionPlan,
    AgentCompiledIteratorPolicy, AgentCompiledNodeId, AgentCompiledNodeKind,
    AgentCompiledNodeTarget, AgentCompiledPlanCompatibility, AgentCompiledPlanEdge,
    AgentCompiledPlanFingerprint, AgentCompiledPlanId, AgentCompiledPlanNode,
    AgentCompiledPlanPort, AgentCompiledPortDirection, AgentCompiledPortId, AgentGraphNodeState,
    AgentGraphNodeStatus, AgentGraphRunState, AgentGraphScheduler, AgentGraphSchedulerError,
    AgentGraphStateSchemaVersion, AgentGraphTerminalStatus, AgentGraphWaitReason,
    AgentTimestampMillis, AgentWorkflowId, ArtifactKind, ArtifactRef, RedactionStatus,
    WorkflowDefinitionVersion, COMPILED_GRAPH_ITERATOR_BODY_CAPABILITY,
    CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION, CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION,
    INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION,
};

#[test]
fn scheduler_runs_linear_graph_in_deterministic_order() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let mut state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");

    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should compute");
    assert_eq!(node_ids(&ready), vec!["input"]);

    let transition = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable");
    assert_eq!(node_ids(&transition.changed_node_ids), vec!["input"]);
    assert_eq!(node_ids(&transition.runnable_node_ids), vec!["input"]);
    state = transition.state;

    state = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    state = scheduler
        .complete_node(&plan, state, "input", ts(130))
        .expect("input should complete")
        .state;

    let transition = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(140))
        .expect("transform should become runnable");
    assert_eq!(node_ids(&transition.runnable_node_ids), vec!["transform"]);
    state = transition.state;

    state = scheduler
        .start_node(&plan, state, "transform", ts(150))
        .expect("transform should start")
        .state;
    state = scheduler
        .complete_node(&plan, state, "transform", ts(160))
        .expect("transform should complete")
        .state;

    let transition = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(170))
        .expect("terminal should become runnable");
    assert_eq!(node_ids(&transition.runnable_node_ids), vec!["terminal"]);
    state = transition.state;

    state = scheduler
        .start_node(&plan, state, "terminal", ts(180))
        .expect("terminal should start")
        .state;
    state = scheduler
        .complete_node(&plan, state, "terminal", ts(190))
        .expect("terminal should complete graph")
        .state;

    assert_eq!(
        node_state(&state, "terminal").status,
        AgentGraphNodeStatus::Terminal
    );
    assert!(state.terminal_status.is_some());
    assert_eq!(state.scheduler_revision, 9);
}

#[test]
fn scheduler_runs_node_reachable_only_through_optional_input() {
    // Regression: a non-entry node whose only incoming edge targets an optional
    // input port has no *required* incoming edges. It must still become runnable
    // once that optional upstream settles, rather than stalling forever in
    // Pending (which previously left the graph with no runnable nodes and no
    // terminal status).
    let scheduler = AgentGraphScheduler::new();
    let plan = optional_input_terminal_plan();
    let mut state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");

    let transition = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable");
    assert_eq!(node_ids(&transition.runnable_node_ids), vec!["input"]);
    state = transition.state;
    state = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    state = scheduler
        .complete_node(&plan, state, "input", ts(130))
        .expect("input should complete")
        .state;

    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should compute");
    assert_eq!(node_ids(&ready), vec!["terminal"]);

    let transition = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(140))
        .expect("terminal should become runnable through its optional input");
    assert_eq!(node_ids(&transition.runnable_node_ids), vec!["terminal"]);
    state = transition.state;
    state = scheduler
        .start_node(&plan, state, "terminal", ts(150))
        .expect("terminal should start")
        .state;
    state = scheduler
        .complete_node(&plan, state, "terminal", ts(160))
        .expect("terminal should complete graph")
        .state;

    assert_eq!(
        node_state(&state, "terminal").status,
        AgentGraphNodeStatus::Terminal
    );
    assert!(state.terminal_status.is_some());
}

#[test]
fn scheduler_recomputes_ready_set_after_command_acceptance_crash() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");

    let first = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should compute");
    let recovered = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should recompute after recovery");

    assert_eq!(node_ids(&first), vec!["input"]);
    assert_eq!(first, recovered);
    assert_eq!(state.scheduler_revision, 0);
}

#[test]
fn scheduler_recovers_same_runnable_nodes_after_runnable_persisted() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let persisted = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable")
        .state;

    assert_eq!(
        node_ids(&scheduler.runnable_nodes(&persisted)),
        vec!["input"]
    );
    let recovered_transition = scheduler
        .mark_ready_nodes_runnable(&plan, persisted.clone(), ts(120))
        .expect("marking ready again should be idempotent");
    assert!(recovered_transition.changed_node_ids.is_empty());
    assert_eq!(
        node_ids(&recovered_transition.runnable_node_ids),
        vec!["input"]
    );
    assert_eq!(recovered_transition.state.scheduler_revision, 1);
}

#[test]
fn scheduler_transitions_expose_stable_error_codes() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");

    let error = scheduler
        .start_node(&plan, state, "transform", ts(110))
        .expect_err("pending transform cannot start");

    assert_eq!(error.code(), "invalid-graph-node-transition");

    let mismatched_state = AgentGraphRunState::new(
        AgentCompiledPlanId::new("plan-other"),
        plan.plan_fingerprint.clone(),
    );
    let error = scheduler
        .start_node(&plan, mismatched_state, "input", ts(120))
        .expect_err("state from another plan should fail");

    assert_eq!(error.code(), "graph-plan-state-mismatch");
}

#[test]
fn scheduler_can_move_running_node_to_waiting() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    let state = scheduler
        .wait_node(&plan, state, "input", AgentGraphWaitReason::Signal, ts(130))
        .expect("running input can wait")
        .state;

    assert_eq!(
        node_state(&state, "input").status,
        AgentGraphNodeStatus::Waiting
    );
    assert_eq!(
        node_state(&state, "input").wait_reason,
        Some(AgentGraphWaitReason::Signal)
    );
}

#[test]
fn scheduler_fan_out_marks_independent_downstream_nodes_runnable() {
    let scheduler = AgentGraphScheduler::new();
    let plan = fan_out_join_plan(AgentCompiledEdgeMergeBehavior::WaitForAll);
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));

    let transition = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("fan-out nodes should become runnable");

    assert_eq!(
        node_ids(&transition.changed_node_ids),
        vec!["left", "right"]
    );
    assert_eq!(
        node_ids(&transition.runnable_node_ids),
        vec!["left", "right"]
    );
}

#[test]
fn scheduler_fan_in_waits_for_all_required_upstream_nodes() {
    let scheduler = AgentGraphScheduler::new();
    let plan = fan_out_join_plan(AgentCompiledEdgeMergeBehavior::WaitForAll);
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("fan-out nodes should become runnable")
        .state;
    let state = run_node(&scheduler, &plan, state, "left", ts(160));

    assert!(
        scheduler
            .compute_ready_nodes(&plan, &state)
            .expect("ready set should compute")
            .is_empty(),
        "join should wait for right node"
    );

    let state = run_node(&scheduler, &plan, state, "right", ts(200));
    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should compute");

    assert_eq!(node_ids(&ready), vec!["join"]);
}

#[test]
fn scheduler_wait_for_any_join_runs_after_first_completed_upstream() {
    let scheduler = AgentGraphScheduler::new();
    let plan = fan_out_join_plan(AgentCompiledEdgeMergeBehavior::WaitForAny);
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("fan-out nodes should become runnable")
        .state;
    let state = run_node(&scheduler, &plan, state, "left", ts(160));

    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should compute");

    assert_eq!(node_ids(&ready), vec!["join"]);
}

#[test]
fn scheduler_branch_selection_skips_unselected_path_and_unblocks_join() {
    let scheduler = AgentGraphScheduler::new();
    let plan = branch_join_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("branch should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "branch", ts(160))
        .expect("branch should start")
        .state;
    let transition = scheduler
        .complete_branch_node(
            &plan,
            state,
            "branch",
            vec![AgentCompiledEdgeId::new("edge-branch-left")],
            ts(170),
        )
        .expect("branch selection should persist and propagate skips");
    let state = transition.state;

    assert_eq!(
        state
            .selected_branch_paths
            .get(&AgentCompiledNodeId::new("branch"))
            .cloned(),
        Some(vec![AgentCompiledEdgeId::new("edge-branch-left")])
    );
    assert_eq!(
        node_state(&state, "right").status,
        AgentGraphNodeStatus::Skipped
    );

    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should compute");
    assert_eq!(node_ids(&ready), vec!["left"]);

    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(180))
        .expect("selected path should become runnable")
        .state;
    let state = run_node(&scheduler, &plan, state, "left", ts(190));
    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set should compute");

    assert_eq!(node_ids(&ready), vec!["join"]);
}

#[test]
fn scheduler_rejects_branch_completion_without_selected_outgoing_edge() {
    let scheduler = AgentGraphScheduler::new();
    let plan = branch_join_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("branch should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "branch", ts(160))
        .expect("branch should start")
        .state;

    let error = scheduler
        .complete_branch_node(
            &plan,
            state,
            "branch",
            Vec::<AgentCompiledEdgeId>::new(),
            ts(170),
        )
        .expect_err("empty branch selection should fail");

    assert_eq!(error.code(), "invalid-branch-selection");
}

#[test]
fn scheduler_completes_zero_iteration_iterator() {
    let scheduler = AgentGraphScheduler::new();
    let plan = iterator_plan(3);
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("iterator should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "iterate", ts(160))
        .expect("iterator should start")
        .state;
    let state = scheduler
        .complete_iterator_node(&plan, state, "iterate", ts(170))
        .expect("iterator can complete with zero actual iterations")
        .state;

    assert!(state.loop_instances.is_empty());
    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(
        node_ids(
            &scheduler
                .compute_ready_nodes(&plan, &state)
                .expect("ready set should compute")
        ),
        vec!["terminal"]
    );
}

#[test]
fn scheduler_runs_multiple_bounded_iterator_iterations() {
    let scheduler = AgentGraphScheduler::new();
    let plan = iterator_plan(3);
    let state = start_iterator(&scheduler, &plan);
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;
    assert_eq!(
        scheduler.current_iterator_iteration_index(&state, "iterate"),
        Some(0)
    );
    let state = scheduler
        .complete_iterator_iteration(&plan, state, "iterate", 0, ts(180))
        .expect("iteration 0 should complete")
        .state;
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(190))
        .expect("iteration 1 should start")
        .state;
    assert_eq!(
        scheduler.current_iterator_iteration_index(&state, "iterate"),
        Some(1)
    );
    let state = scheduler
        .complete_iterator_iteration(&plan, state, "iterate", 1, ts(200))
        .expect("iteration 1 should complete")
        .state;
    let state = scheduler
        .complete_iterator_node(&plan, state, "iterate", ts(210))
        .expect("iterator should complete after iterations")
        .state;

    let iterations: Vec<_> = state
        .loop_instances
        .iter()
        .map(|instance| {
            (
                instance.node_id.as_str(),
                instance.iteration_index,
                instance.status,
            )
        })
        .collect();
    assert_eq!(
        iterations,
        vec![
            ("iterate", 0, AgentGraphNodeStatus::Completed),
            ("iterate", 1, AgentGraphNodeStatus::Completed),
        ]
    );
    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Completed
    );
}

#[test]
fn scheduler_fails_iterator_when_iteration_bound_is_exceeded() {
    let scheduler = AgentGraphScheduler::new();
    let plan = iterator_plan(2);
    let state = start_iterator(&scheduler, &plan);
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;
    let state = scheduler
        .complete_iterator_iteration(&plan, state, "iterate", 0, ts(180))
        .expect("iteration 0 should complete")
        .state;
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(190))
        .expect("iteration 1 should start")
        .state;
    let state = scheduler
        .complete_iterator_iteration(&plan, state, "iterate", 1, ts(200))
        .expect("iteration 1 should complete")
        .state;
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(210))
        .expect("exceeding the bound should produce a durable failure")
        .state;

    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Failed
    );
    assert_eq!(
        node_state(&state, "iterate").error_code.as_deref(),
        Some("iterator-bound-exceeded")
    );
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    assert_eq!(state.loop_instances.len(), 2);
}

#[test]
fn scheduler_recovers_active_iterator_iteration_after_crash() {
    let scheduler = AgentGraphScheduler::new();
    let plan = iterator_plan(2);
    let state = start_iterator(&scheduler, &plan);
    let persisted = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;

    let recovered = persisted.clone();
    assert_eq!(
        scheduler.current_iterator_iteration_index(&recovered, "iterate"),
        Some(0)
    );
    assert_eq!(recovered.loop_instances[0].node_id.as_str(), "iterate");
    assert_eq!(recovered.loop_instances[0].iteration_index, 0);
    assert_eq!(
        recovered.loop_instances[0].status,
        AgentGraphNodeStatus::Running
    );

    let error = scheduler
        .start_iterator_iteration(&plan, recovered.clone(), "iterate", ts(180))
        .expect_err("recovery should resume the active iteration");
    assert_eq!(error.code(), "invalid-iterator-transition");

    let state = scheduler
        .complete_iterator_iteration(&plan, recovered, "iterate", 0, ts(190))
        .expect("recovered iteration should complete")
        .state;
    assert_eq!(
        scheduler.current_iterator_iteration_index(&state, "iterate"),
        None
    );
}

#[test]
fn scheduler_cancels_graph_before_start() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let transition = scheduler
        .cancel_graph_run(&plan, state, ts(110))
        .expect("graph should cancel before start");
    let cancelled = transition.state;

    assert_eq!(
        node_ids(&transition.changed_node_ids),
        vec!["input", "terminal", "transform"]
    );
    assert_eq!(
        cancelled.terminal_status,
        Some(AgentGraphTerminalStatus::Cancelled)
    );
    assert!(cancelled
        .node_states
        .values()
        .all(|node| node.status == AgentGraphNodeStatus::Cancelled));
    assert!(scheduler.runnable_nodes(&cancelled).is_empty());
    assert!(scheduler
        .compute_ready_nodes(&plan, &cancelled)
        .expect("terminal graph ready set should compute")
        .is_empty());

    let cancelled_revision = cancelled.scheduler_revision;
    let idempotent = scheduler
        .cancel_graph_run(&plan, cancelled, ts(120))
        .expect("repeated cancellation should be idempotent");
    assert!(idempotent.changed_node_ids.is_empty());
    assert_eq!(idempotent.state.scheduler_revision, cancelled_revision);
}

#[test]
fn scheduler_cancels_graph_while_node_is_running() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    let state = scheduler
        .cancel_graph_run(&plan, state, ts(130))
        .expect("graph should cancel while running")
        .state;

    assert_eq!(
        node_state(&state, "input").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        node_state(&state, "transform").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        node_state(&state, "terminal").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Cancelled)
    );
    assert!(scheduler.runnable_nodes(&state).is_empty());
}

#[test]
fn scheduler_cancels_graph_while_waiting_for_effect() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    let state = scheduler
        .wait_node(&plan, state, "input", AgentGraphWaitReason::Effect, ts(130))
        .expect("input should wait for effect")
        .state;
    let state = scheduler
        .cancel_graph_run(&plan, state, ts(140))
        .expect("graph should cancel while waiting")
        .state;

    assert_eq!(
        node_state(&state, "input").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(node_state(&state, "input").wait_reason, None);
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Cancelled)
    );
}

#[test]
fn scheduler_terminal_failure_stops_downstream_scheduling() {
    let scheduler = AgentGraphScheduler::new();
    let plan = fan_out_join_plan(AgentCompiledEdgeMergeBehavior::WaitForAll);
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("fan-out nodes should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "left", ts(160))
        .expect("left should start")
        .state;
    let state = scheduler
        .fail_node(&plan, state, "left", "left-failed", ts(170))
        .expect("left failure should fail graph")
        .state;

    assert_eq!(
        node_state(&state, "left").status,
        AgentGraphNodeStatus::Failed
    );
    assert_eq!(
        node_state(&state, "right").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        node_state(&state, "join").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        node_state(&state, "terminal").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    assert!(scheduler.runnable_nodes(&state).is_empty());
    assert!(scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("terminal graph ready set should compute")
        .is_empty());
}

#[test]
fn scheduler_terminal_success_cancels_unresolved_parallel_work() {
    let scheduler = AgentGraphScheduler::new();
    let plan = fan_out_join_plan(AgentCompiledEdgeMergeBehavior::WaitForAny);
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("fan-out nodes should become runnable")
        .state;
    let state = run_node(&scheduler, &plan, state, "left", ts(160));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(200))
        .expect("join should become runnable")
        .state;
    let state = run_node(&scheduler, &plan, state, "join", ts(210));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(250))
        .expect("terminal should become runnable")
        .state;
    let state = run_node(&scheduler, &plan, state, "terminal", ts(260));

    assert_eq!(
        node_state(&state, "terminal").status,
        AgentGraphNodeStatus::Terminal
    );
    assert_eq!(
        node_state(&state, "right").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Completed)
    );
    assert!(scheduler.runnable_nodes(&state).is_empty());
}

fn linear_plan() -> AgentCompiledExecutionPlan {
    let input = AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "input"),
    );
    let transform = AgentCompiledPlanNode::new("transform", AgentCompiledNodeKind::Transform)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "input",
        ))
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
        AgentCompiledPlanId::new("plan-linear-v1"),
        AgentWorkflowId::new("workflow-linear"),
        "linear",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new("sha256:linear"),
    )
    .entry_node("input")
    .node(terminal)
    .node(transform)
    .node(input)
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

fn optional_input_terminal_plan() -> AgentCompiledExecutionPlan {
    let input = AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "input"),
    );
    let terminal = AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal)
        .input_port(
            AgentCompiledPlanPort::new("result", AgentCompiledPortDirection::Input, "input")
                .optional(),
        );

    AgentCompiledExecutionPlan::new(
        AgentCompiledPlanId::new("plan-optional-terminal-v1"),
        AgentWorkflowId::new("workflow-optional-terminal"),
        "optional-terminal",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new("sha256:optional-terminal"),
    )
    .entry_node("input")
    .node(terminal)
    .node(input)
    .edge(AgentCompiledPlanEdge::new(
        "edge-input-terminal",
        "input",
        "payload",
        "terminal",
        "result",
    ))
}

fn fan_out_join_plan(merge_behavior: AgentCompiledEdgeMergeBehavior) -> AgentCompiledExecutionPlan {
    let input = AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "input"),
    );
    let left = AgentCompiledPlanNode::new("left", AgentCompiledNodeKind::Transform)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "input",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            "left-result",
        ));
    let right = AgentCompiledPlanNode::new("right", AgentCompiledNodeKind::Transform)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "input",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            "right-result",
        ));
    let join = AgentCompiledPlanNode::new("join", AgentCompiledNodeKind::Join)
        .input_port(AgentCompiledPlanPort::new(
            "left",
            AgentCompiledPortDirection::Input,
            "left-result",
        ))
        .input_port(AgentCompiledPlanPort::new(
            "right",
            AgentCompiledPortDirection::Input,
            "right-result",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "joined",
            AgentCompiledPortDirection::Output,
            "joined",
        ));
    let terminal =
        AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal).input_port(
            AgentCompiledPlanPort::new("result", AgentCompiledPortDirection::Input, "joined"),
        );

    AgentCompiledExecutionPlan::new(
        AgentCompiledPlanId::new("plan-fan-out-join-v1"),
        AgentWorkflowId::new("workflow-fan-out-join"),
        "fan-out-join",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new(format!(
            "sha256:fan-out-join-{}",
            merge_behavior.as_label()
        )),
    )
    .entry_node("input")
    .node(input)
    .node(left)
    .node(right)
    .node(join)
    .node(terminal)
    .edge(AgentCompiledPlanEdge::new(
        "edge-input-left",
        "input",
        "payload",
        "left",
        "payload",
    ))
    .edge(AgentCompiledPlanEdge::new(
        "edge-input-right",
        "input",
        "payload",
        "right",
        "payload",
    ))
    .edge(
        AgentCompiledPlanEdge::new("edge-left-join", "left", "result", "join", "left")
            .merge_behavior(merge_behavior),
    )
    .edge(
        AgentCompiledPlanEdge::new("edge-right-join", "right", "result", "join", "right")
            .merge_behavior(merge_behavior),
    )
    .edge(AgentCompiledPlanEdge::new(
        "edge-join-terminal",
        "join",
        "joined",
        "terminal",
        "result",
    ))
}

fn branch_join_plan() -> AgentCompiledExecutionPlan {
    let input = AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "input"),
    );
    let branch = AgentCompiledPlanNode::new("branch", AgentCompiledNodeKind::Branch)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "input",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "left",
            AgentCompiledPortDirection::Output,
            "branch-left",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "right",
            AgentCompiledPortDirection::Output,
            "branch-right",
        ));
    let left = AgentCompiledPlanNode::new("left", AgentCompiledNodeKind::Transform)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "branch-left",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            "left-result",
        ));
    let right = AgentCompiledPlanNode::new("right", AgentCompiledNodeKind::Transform)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "branch-right",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            "right-result",
        ));
    let join = AgentCompiledPlanNode::new("join", AgentCompiledNodeKind::Join)
        .input_port(AgentCompiledPlanPort::new(
            "left",
            AgentCompiledPortDirection::Input,
            "left-result",
        ))
        .input_port(AgentCompiledPlanPort::new(
            "right",
            AgentCompiledPortDirection::Input,
            "right-result",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "joined",
            AgentCompiledPortDirection::Output,
            "joined",
        ));
    let terminal =
        AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal).input_port(
            AgentCompiledPlanPort::new("result", AgentCompiledPortDirection::Input, "joined"),
        );

    AgentCompiledExecutionPlan::new(
        AgentCompiledPlanId::new("plan-branch-join-v1"),
        AgentWorkflowId::new("workflow-branch-join"),
        "branch-join",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new("sha256:branch-join"),
    )
    .entry_node("input")
    .node(input)
    .node(branch)
    .node(left)
    .node(right)
    .node(join)
    .node(terminal)
    .edge(AgentCompiledPlanEdge::new(
        "edge-input-branch",
        "input",
        "payload",
        "branch",
        "payload",
    ))
    .edge(AgentCompiledPlanEdge::new(
        "edge-branch-left",
        "branch",
        "left",
        "left",
        "payload",
    ))
    .edge(AgentCompiledPlanEdge::new(
        "edge-branch-right",
        "branch",
        "right",
        "right",
        "payload",
    ))
    .edge(
        AgentCompiledPlanEdge::new("edge-left-join", "left", "result", "join", "left")
            .merge_behavior(AgentCompiledEdgeMergeBehavior::WaitForAll),
    )
    .edge(
        AgentCompiledPlanEdge::new("edge-right-join", "right", "result", "join", "right")
            .merge_behavior(AgentCompiledEdgeMergeBehavior::WaitForAll),
    )
    .edge(AgentCompiledPlanEdge::new(
        "edge-join-terminal",
        "join",
        "joined",
        "terminal",
        "result",
    ))
}

fn iterator_plan(max_iterations: u32) -> AgentCompiledExecutionPlan {
    let input = AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "items"),
    );
    let iterator = AgentCompiledPlanNode::new("iterate", AgentCompiledNodeKind::Iterator)
        .input_port(AgentCompiledPlanPort::new(
            "items",
            AgentCompiledPortDirection::Input,
            "items",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "item",
            AgentCompiledPortDirection::Output,
            "item",
        ))
        .iterator_policy(AgentCompiledIteratorPolicy::new(max_iterations));
    let terminal =
        AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal).input_port(
            AgentCompiledPlanPort::new("result", AgentCompiledPortDirection::Input, "item"),
        );

    AgentCompiledExecutionPlan::new(
        AgentCompiledPlanId::new(format!("plan-iterator-{max_iterations}-v1")),
        AgentWorkflowId::new("workflow-iterator"),
        "iterator",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new(format!("sha256:iterator-{max_iterations}")),
    )
    .entry_node("input")
    .node(input)
    .node(iterator)
    .node(terminal)
    .edge(AgentCompiledPlanEdge::new(
        "edge-input-iterator",
        "input",
        "payload",
        "iterate",
        "items",
    ))
    .edge(AgentCompiledPlanEdge::new(
        "edge-iterator-terminal",
        "iterate",
        "item",
        "terminal",
        "result",
    ))
}

fn start_iterator(
    scheduler: &AgentGraphScheduler,
    plan: &AgentCompiledExecutionPlan,
) -> AgentGraphRunState {
    let state = scheduler
        .initialize_state(plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(scheduler, plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(plan, state, ts(150))
        .expect("iterator should become runnable")
        .state;
    scheduler
        .start_node(plan, state, "iterate", ts(160))
        .expect("iterator should start")
        .state
}

fn run_node(
    scheduler: &AgentGraphScheduler,
    plan: &AgentCompiledExecutionPlan,
    mut state: AgentGraphRunState,
    node_id: &str,
    at: AgentTimestampMillis,
) -> AgentGraphRunState {
    if node_state(&state, node_id).status == AgentGraphNodeStatus::Pending {
        state = scheduler
            .mark_ready_nodes_runnable(plan, state, at)
            .expect("node should become runnable")
            .state;
    }
    let started_at = AgentTimestampMillis::new(at.as_millis() + 1);
    let completed_at = AgentTimestampMillis::new(at.as_millis() + 2);
    let state = scheduler
        .start_node(plan, state, node_id, started_at)
        .expect("node should start")
        .state;
    scheduler
        .complete_node(plan, state, node_id, completed_at)
        .expect("node should complete")
        .state
}

fn node_state<'a>(state: &'a AgentGraphRunState, node_id: &str) -> &'a AgentGraphNodeState {
    state
        .node_states
        .get(&AgentCompiledNodeId::new(node_id))
        .expect("node state should exist")
}

fn node_ids(node_ids: &[AgentCompiledNodeId]) -> Vec<&str> {
    node_ids.iter().map(|node_id| node_id.as_str()).collect()
}

const fn ts(millis: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(millis)
}

#[test]
fn scheduler_refuses_a_graph_state_from_a_newer_schema() {
    let plan = linear_plan();
    let scheduler = AgentGraphScheduler::new();
    let mut state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    state.graph_schema_version =
        AgentGraphStateSchemaVersion::new(CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION.get() + 1);

    let error = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect_err("a newer schema version should be refused");
    assert!(
        matches!(
                &error,
                AgentGraphSchedulerError::UnsupportedSchemaVersion { found, supported }
                    if *found == AgentGraphStateSchemaVersion::new(
            CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION.get() + 1,
        )
                        && *supported == CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION
            ),
        "{error:?}"
    );
    assert_eq!(error.code(), "graph-state-schema-unsupported");
}

#[test]
fn cancel_graph_run_cancels_a_parked_node() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    let state = scheduler
        .wait_node(&plan, state, "input", AgentGraphWaitReason::Effect, ts(130))
        .expect("input should wait for effect")
        .state;
    let waiting_revision = state.scheduler_revision;

    let parked = scheduler
        .park_waiting_node(
            &plan,
            state,
            "input",
            AgentGraphWaitReason::Effect,
            "effect-outcome-unknown",
            ts(140),
        )
        .expect("input should park");
    assert_eq!(
        parked.changed_node_ids,
        vec![AgentCompiledNodeId::new("input")]
    );
    let node = node_state(&parked.state, "input");
    assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
    assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::Reconciliation));
    assert_eq!(node.error_code.as_deref(), Some("effect-outcome-unknown"));
    assert_eq!(node.updated_at, ts(140));
    assert_eq!(parked.state.scheduler_revision, waiting_revision + 1);
    assert_eq!(
        parked.state.graph_schema_version,
        INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );
    assert!(parked.runnable_node_ids.is_empty());

    let state = scheduler
        .cancel_graph_run(&plan, parked.state, ts(150))
        .expect("graph should cancel while parked")
        .state;
    assert_eq!(
        node_state(&state, "input").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(node_state(&state, "input").wait_reason, None);
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Cancelled)
    );
}

#[test]
fn a_park_and_a_node_resume_stamp_the_initial_version() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let waiting = |version: AgentGraphStateSchemaVersion| {
        let state = scheduler
            .initialize_state(&plan, ts(100))
            .expect("graph state should initialize");
        let state = scheduler
            .mark_ready_nodes_runnable(&plan, state, ts(110))
            .expect("input should become runnable")
            .state;
        let state = scheduler
            .start_node(&plan, state, "input", ts(120))
            .expect("input should start")
            .state;
        let mut state = scheduler
            .wait_node(&plan, state, "input", AgentGraphWaitReason::Effect, ts(130))
            .expect("input should wait for effect")
            .state;
        state.graph_schema_version = version;
        state
    };
    let park = |state| {
        scheduler
            .park_waiting_node(
                &plan,
                state,
                "input",
                AgentGraphWaitReason::Effect,
                "effect-outcome-unknown",
                ts(140),
            )
            .expect("input should park")
            .state
    };

    // A version-1 state is raised to the initial version, not to current.
    let parked = park(waiting(AgentGraphStateSchemaVersion::new(1)));
    assert_eq!(
        parked.graph_schema_version,
        INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );
    let resumed = scheduler
        .resume_parked_node(&plan, parked, "input", ts(150))
        .expect("input should resume")
        .state;
    assert_eq!(
        resumed.graph_schema_version,
        INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );

    // A higher version is never lowered.
    let parked = park(waiting(CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION));
    assert_eq!(
        parked.graph_schema_version,
        CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );
    let resumed = scheduler
        .resume_parked_node(&plan, parked, "input", ts(150))
        .expect("input should resume")
        .state;
    assert_eq!(
        resumed.graph_schema_version,
        CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );
}

/// Every transition that records a caller's code on a node cuts one over 512
/// bytes, at the last whole character, and keeps a shorter one as given.
#[test]
fn a_node_code_over_the_limit_is_cut_by_every_transition_that_records_one() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable")
        .state;
    let running = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    let waiting = scheduler
        .wait_node(
            &plan,
            running.clone(),
            "input",
            AgentGraphWaitReason::Timer,
            ts(130),
        )
        .expect("input should wait for a timer")
        .state;
    let (body_plan, iterating) = body_iteration_waiting(&scheduler);

    let at_limit = "c".repeat(512);
    for (code, stored) in [
        (at_limit.clone(), at_limit.clone()),
        ("c".repeat(513), at_limit),
        (
            format!("x{}", "é".repeat(400)),
            format!("x{}", "é".repeat(255)),
        ),
    ] {
        let failed = scheduler
            .fail_node(&plan, running.clone(), "input", code.clone(), ts(140))
            .expect("a running node should fail")
            .state;
        let failed_waiting = scheduler
            .fail_waiting_node(
                &plan,
                waiting.clone(),
                "input",
                AgentGraphWaitReason::Timer,
                code.clone(),
                ts(140),
            )
            .expect("a waiting node should fail")
            .state;
        let parked = scheduler
            .park_waiting_node(
                &plan,
                waiting.clone(),
                "input",
                AgentGraphWaitReason::Timer,
                code.clone(),
                ts(140),
            )
            .expect("a waiting node should park")
            .state;
        for state in [failed, failed_waiting, parked] {
            assert_eq!(
                node_state(&state, "input").error_code.as_ref(),
                Some(&stored)
            );
        }
        let failed_iteration = scheduler
            .fail_iterator_iteration(
                &body_plan,
                iterating.clone(),
                "iterate",
                AgentGraphWaitReason::Effect,
                0,
                code,
                ts(190),
            )
            .expect("the iteration should fail")
            .state;
        assert_eq!(
            node_state(&failed_iteration, "iterate").error_code.as_ref(),
            Some(&stored)
        );
    }
}

#[test]
fn park_waiting_node_requires_a_cause_code() {
    let scheduler = AgentGraphScheduler::new();
    let plan = linear_plan();
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(110))
        .expect("input should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "input", ts(120))
        .expect("input should start")
        .state;
    let state = scheduler
        .wait_node(&plan, state, "input", AgentGraphWaitReason::Timer, ts(130))
        .expect("input should wait for a timer")
        .state;

    let error = scheduler
        .park_waiting_node(
            &plan,
            state.clone(),
            "input",
            AgentGraphWaitReason::Timer,
            "  ",
            ts(140),
        )
        .expect_err("a blank cause should be refused");
    assert!(
        matches!(
            &error,
            AgentGraphSchedulerError::EmptyCauseCode { node_id }
                if node_id == &AgentCompiledNodeId::new("input")
        ),
        "{error:?}"
    );
    assert_eq!(error.code(), "empty-reconciliation-cause");

    let error = scheduler
        .park_waiting_node(
            &plan,
            state,
            "input",
            AgentGraphWaitReason::Effect,
            "effect-outcome-unknown",
            ts(140),
        )
        .expect_err("a node waiting on a timer is not waiting on an effect");
    assert!(
        matches!(
            &error,
            AgentGraphSchedulerError::InvalidNodeTransition { node_id, from, .. }
                if node_id == &AgentCompiledNodeId::new("input")
                    && *from == AgentGraphNodeStatus::Waiting
        ),
        "{error:?}"
    );
}

/// The state-only cancel a run's cancel uses (issue #71 item 4) answers
/// exactly what the plan's cancel answers: over a node waiting on an effect,
/// over a running loop iteration, over a graph already cancelled, and in what
/// it refuses.
#[test]
fn cancel_graph_state_matches_cancel_graph_run() {
    let scheduler = AgentGraphScheduler::new();
    let linear = linear_plan();
    let waiting = {
        let state = scheduler
            .initialize_state(&linear, ts(100))
            .expect("graph state should initialize");
        let state = scheduler
            .mark_ready_nodes_runnable(&linear, state, ts(110))
            .expect("input should become runnable")
            .state;
        let state = scheduler
            .start_node(&linear, state, "input", ts(120))
            .expect("input should start")
            .state;
        scheduler
            .wait_node(
                &linear,
                state,
                "input",
                AgentGraphWaitReason::Effect,
                ts(130),
            )
            .expect("input should wait for effect")
            .state
    };
    let iterator = iterator_plan(3);
    let iterating = scheduler
        .start_iterator_iteration(
            &iterator,
            start_iterator(&scheduler, &iterator),
            "iterate",
            ts(170),
        )
        .expect("iteration 0 should start")
        .state;
    assert_eq!(iterating.loop_instances.len(), 1);

    for (plan, state) in [(&linear, waiting), (&iterator, iterating)] {
        let from_plan = scheduler
            .cancel_graph_run(plan, state.clone(), ts(300))
            .expect("the plan's cancel cancels");
        let from_state = scheduler
            .cancel_graph_state(state, ts(300))
            .expect("the state's cancel cancels");
        assert_eq!(from_state, from_plan);
        assert!(!from_state.changed_node_ids.is_empty());

        let again = scheduler
            .cancel_graph_state(from_state.state.clone(), ts(310))
            .expect("a cancelled graph is answered unchanged");
        assert_eq!(again.state, from_state.state);
        assert!(again.changed_node_ids.is_empty());
    }

    let mut completed = scheduler
        .initialize_state(&linear, ts(100))
        .expect("graph state should initialize");
    for (offset, node) in (0u64..).zip(["input", "transform", "terminal"]) {
        completed = run_node(&scheduler, &linear, completed, node, ts(110 + offset * 10));
    }
    assert_eq!(
        completed.terminal_status,
        Some(AgentGraphTerminalStatus::Completed)
    );
    let refused = scheduler
        .cancel_graph_state(completed.clone(), ts(300))
        .expect_err("a completed graph is refused");
    assert_eq!(
        refused,
        AgentGraphSchedulerError::TerminalGraph {
            status: AgentGraphTerminalStatus::Completed
        }
    );
    assert_eq!(
        Err(refused),
        scheduler.cancel_graph_run(&linear, completed, ts(300))
    );

    let mut newer = scheduler
        .initialize_state(&linear, ts(100))
        .expect("graph state should initialize");
    newer.graph_schema_version =
        AgentGraphStateSchemaVersion::new(CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION.get() + 1);
    let refused = scheduler
        .cancel_graph_state(newer.clone(), ts(300))
        .expect_err("a newer schema is refused");
    assert_eq!(refused.code(), "graph-state-schema-unsupported");
    assert_eq!(
        Err(refused),
        scheduler.cancel_graph_run(&linear, newer, ts(300))
    );
}

fn body_iterator_plan(max_iterations: u32) -> AgentCompiledExecutionPlan {
    let mut plan = iterator_plan(max_iterations);
    let iterator = plan
        .nodes
        .iter_mut()
        .find(|node| node.node_id.as_str() == "iterate")
        .expect("iterator node");
    iterator.iterator_policy = Some(
        AgentCompiledIteratorPolicy::new(max_iterations).body(AgentCompiledNodeKind::ToolCall),
    );
    iterator.target = Some(AgentCompiledNodeTarget::new("tool", "search.items"));
    plan.compatibility = AgentCompiledPlanCompatibility::new()
        .min_runtime_version("0.1.0")
        .required_capability("compiled-graph-v1")
        .required_capability(COMPILED_GRAPH_ITERATOR_BODY_CAPABILITY);
    plan
}

fn artifact_ref(id: &str) -> ArtifactRef {
    ArtifactRef {
        artifact_id: id.to_string(),
        kind: ArtifactKind::ToolOutput,
        uri: format!("memory://scheduler-tests/{id}"),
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

fn outputs(id: &str) -> BTreeMap<AgentCompiledPortId, ArtifactRef> {
    BTreeMap::from([(AgentCompiledPortId::new("item"), artifact_ref(id))])
}

/// A body-iterator graph with iteration 0 started and the node `Waiting`.
fn body_iteration_waiting(
    scheduler: &AgentGraphScheduler,
) -> (AgentCompiledExecutionPlan, AgentGraphRunState) {
    let plan = body_iterator_plan(3);
    let state = start_iterator(scheduler, &plan);
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;
    let state = scheduler
        .wait_node(
            &plan,
            state,
            "iterate",
            AgentGraphWaitReason::Effect,
            ts(180),
        )
        .expect("the node should wait on the iteration's effect")
        .state;
    (plan, state)
}

/// `input` feeds both `iterate` and `alpha`; both feed `join`, then `terminal`.
///
/// The sibling's id, `alpha`, sorts before the iterator's, so a transition that
/// lists both shows whether it sorts its changed nodes.
fn iterator_with_sibling_plan(max_iterations: u32) -> AgentCompiledExecutionPlan {
    let mut plan = iterator_plan(max_iterations);
    plan.nodes[0].output_ports.push(AgentCompiledPlanPort::new(
        "side",
        AgentCompiledPortDirection::Output,
        "side-in",
    ));
    let sibling = AgentCompiledPlanNode::new("alpha", AgentCompiledNodeKind::Transform)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "side-in",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            "side-result",
        ));
    let join = AgentCompiledPlanNode::new("join", AgentCompiledNodeKind::Join)
        .input_port(AgentCompiledPlanPort::new(
            "left",
            AgentCompiledPortDirection::Input,
            "item",
        ))
        .input_port(AgentCompiledPlanPort::new(
            "right",
            AgentCompiledPortDirection::Input,
            "side-result",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "joined",
            AgentCompiledPortDirection::Output,
            "joined",
        ));
    plan.edges
        .retain(|edge| edge.edge_id.as_str() != "edge-iterator-terminal");
    for node in &mut plan.nodes {
        if node.node_id.as_str() == "terminal" {
            node.input_ports[0].payload_type = "joined".to_string();
        }
    }
    plan.node(sibling)
        .node(join)
        .edge(AgentCompiledPlanEdge::new(
            "edge-input-alpha",
            "input",
            "side",
            "alpha",
            "payload",
        ))
        .edge(
            AgentCompiledPlanEdge::new("edge-iterator-join", "iterate", "item", "join", "left")
                .merge_behavior(AgentCompiledEdgeMergeBehavior::WaitForAll),
        )
        .edge(
            AgentCompiledPlanEdge::new("edge-alpha-join", "alpha", "result", "join", "right")
                .merge_behavior(AgentCompiledEdgeMergeBehavior::WaitForAll),
        )
        .edge(AgentCompiledPlanEdge::new(
            "edge-join-terminal",
            "join",
            "joined",
            "terminal",
            "result",
        ))
}

#[test]
fn the_bound_cancels_the_graphs_other_unresolved_nodes() {
    let scheduler = AgentGraphScheduler::new();
    let plan = iterator_with_sibling_plan(1);
    let state = scheduler
        .initialize_state(&plan, ts(100))
        .expect("graph state should initialize");
    let state = run_node(&scheduler, &plan, state, "input", ts(110));
    let state = scheduler
        .mark_ready_nodes_runnable(&plan, state, ts(150))
        .expect("the fan-out should become runnable")
        .state;
    let state = scheduler
        .start_node(&plan, state, "iterate", ts(160))
        .expect("iterator should start")
        .state;
    let state = scheduler
        .start_node(&plan, state, "alpha", ts(161))
        .expect("sibling should start")
        .state;
    assert_eq!(
        node_state(&state, "alpha").status,
        AgentGraphNodeStatus::Running
    );
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;
    let state = scheduler
        .complete_iterator_iteration(&plan, state, "iterate", 0, ts(180))
        .expect("iteration 0 should complete")
        .state;
    let transition = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(190))
        .expect("the bound is a durable failure");
    let state = transition.state;

    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Failed
    );
    assert_eq!(
        node_state(&state, "iterate").error_code.as_deref(),
        Some("iterator-bound-exceeded")
    );
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    assert_eq!(
        node_state(&state, "alpha").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        node_state(&state, "terminal").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        node_ids(&transition.changed_node_ids),
        vec!["alpha", "iterate", "join", "terminal"],
        "the changed nodes are sorted by stable node id"
    );
}

#[test]
fn an_iteration_starts_with_its_item() {
    let scheduler = AgentGraphScheduler::new();
    let plan = iterator_plan(2);
    let state = start_iterator(&scheduler, &plan);
    let state = scheduler
        .start_iterator_iteration_with_item(
            &plan,
            state,
            "iterate",
            Some(artifact_ref("item-0")),
            ts(170),
        )
        .expect("iteration should start with its item")
        .state;
    let active = scheduler
        .active_iteration(&state, "iterate")
        .expect("an active iteration");
    assert_eq!(active.iteration_index, 0);
    assert_eq!(active.item_ref, Some(artifact_ref("item-0")));
}

#[test]
fn a_body_iteration_completes_from_its_effect_and_the_node_runs_on() {
    let scheduler = AgentGraphScheduler::new();
    let (plan, state) = body_iteration_waiting(&scheduler);
    let transition = scheduler
        .complete_iterator_iteration_from_effect(
            &plan,
            state,
            "iterate",
            AgentGraphWaitReason::Effect,
            0,
            outputs("out-0"),
            ts(190),
        )
        .expect("the iteration should complete from its effect");
    let state = transition.state;
    assert_eq!(node_ids(&transition.changed_node_ids), vec!["iterate"]);
    let node = node_state(&state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Running);
    assert_eq!(node.wait_reason, None);
    assert_eq!(node.error_code, None);
    assert_eq!(state.loop_instances.len(), 1);
    let iteration = &state.loop_instances[0];
    assert_eq!(iteration.status, AgentGraphNodeStatus::Completed);
    assert_eq!(iteration.completed_at, Some(ts(190)));
    assert_eq!(iteration.output_refs, outputs("out-0"));
    assert_eq!(scheduler.active_iteration(&state, "iterate"), None);

    // Only the active iteration completes, and only on the right reason.
    let (plan, waiting) = body_iteration_waiting(&scheduler);
    let error = scheduler
        .complete_iterator_iteration_from_effect(
            &plan,
            waiting.clone(),
            "iterate",
            AgentGraphWaitReason::Effect,
            1,
            outputs("x"),
            ts(190),
        )
        .expect_err("a wrong index is refused");
    assert_eq!(error.code(), "invalid-iterator-transition");
    let error = scheduler
        .complete_iterator_iteration_from_effect(
            &plan,
            waiting,
            "iterate",
            AgentGraphWaitReason::Reconciliation,
            0,
            outputs("x"),
            ts(190),
        )
        .expect_err("a wrong wait reason is refused");
    assert_eq!(error.code(), "invalid-graph-node-transition");
}

#[test]
fn a_failed_iteration_fails_the_node_and_the_graph_and_cancels_the_rest() {
    let scheduler = AgentGraphScheduler::new();
    let (plan, state) = body_iteration_waiting(&scheduler);
    let transition = scheduler
        .fail_iterator_iteration(
            &plan,
            state,
            "iterate",
            AgentGraphWaitReason::Effect,
            0,
            "tool-failed",
            ts(190),
        )
        .expect("the iteration should fail");
    let state = transition.state;
    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Failed
    );
    assert_eq!(
        node_state(&state, "iterate").error_code.as_deref(),
        Some("tool-failed")
    );
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    assert_eq!(state.loop_instances[0].status, AgentGraphNodeStatus::Failed);
    assert_eq!(state.loop_instances[0].completed_at, Some(ts(190)));
    assert_eq!(
        node_state(&state, "terminal").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert!(node_ids(&transition.changed_node_ids).contains(&"terminal"));
}

/// A wrong wait reason, or a node that is not waiting, is refused under
/// `invalid-graph-node-transition`; a wrong iteration index under
/// `invalid-iterator-transition`. None of them changes the state.
#[test]
fn a_failed_iteration_is_refused_on_a_wrong_reason_or_index() {
    let scheduler = AgentGraphScheduler::new();
    let (plan, waiting) = body_iteration_waiting(&scheduler);
    let fail = |state, reason, index| {
        scheduler.fail_iterator_iteration(&plan, state, "iterate", reason, index, "x", ts(190))
    };

    let error = fail(waiting.clone(), AgentGraphWaitReason::Reconciliation, 0)
        .expect_err("a wrong wait reason is refused");
    assert_eq!(error.code(), "invalid-graph-node-transition", "{error}");

    let error = fail(waiting.clone(), AgentGraphWaitReason::Effect, 1)
        .expect_err("a wrong index is refused");
    assert_eq!(error.code(), "invalid-iterator-transition", "{error}");

    let running = scheduler
        .start_iterator_iteration(&plan, start_iterator(&scheduler, &plan), "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;
    let error = fail(running, AgentGraphWaitReason::Effect, 0)
        .expect_err("a node that is not waiting is refused");
    assert_eq!(error.code(), "invalid-graph-node-transition", "{error}");

    let state = fail(waiting.clone(), AgentGraphWaitReason::Effect, 0)
        .expect("the right reason and index fail the iteration")
        .state;
    assert_eq!(state.loop_instances[0].status, AgentGraphNodeStatus::Failed);
}

#[test]
fn a_parked_iteration_resumes_on_its_own_next_generation() {
    let scheduler = AgentGraphScheduler::new();
    let (plan, state) = body_iteration_waiting(&scheduler);
    let state = scheduler
        .park_waiting_node(
            &plan,
            state,
            "iterate",
            AgentGraphWaitReason::Effect,
            "outcome-unknown",
            ts(190),
        )
        .expect("the node parks")
        .state;
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Running
    );
    let state = scheduler
        .resume_parked_iteration(&plan, state, "iterate", ts(200))
        .expect("the iteration resumes")
        .state;
    assert_eq!(state.loop_instances[0].effect_generation, 1);
    assert_eq!(node_state(&state, "iterate").effect_generation, 0);
    let node = node_state(&state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Running);
    assert_eq!(node.wait_reason, None);
    assert_eq!(node.error_code, None);
    assert_eq!(
        state.graph_schema_version,
        CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );
}

#[test]
fn the_old_iteration_completion_is_refused_on_a_body_iterator() {
    let scheduler = AgentGraphScheduler::new();
    let plan = body_iterator_plan(3);
    let state = start_iterator(&scheduler, &plan);
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;
    let error = scheduler
        .complete_iterator_iteration(&plan, state, "iterate", 0, ts(180))
        .expect_err("a body iteration completes from its effect");
    assert_eq!(error.code(), "invalid-iterator-transition");

    // And the reverse: the effect transitions refuse a body-less iterator.
    let plan = iterator_plan(3);
    let state = start_iterator(&scheduler, &plan);
    let state = scheduler
        .start_iterator_iteration(&plan, state, "iterate", ts(170))
        .expect("iteration 0 should start")
        .state;
    let state = scheduler
        .wait_node(
            &plan,
            state,
            "iterate",
            AgentGraphWaitReason::Effect,
            ts(175),
        )
        .expect("waits")
        .state;
    let error = scheduler
        .complete_iterator_iteration_from_effect(
            &plan,
            state.clone(),
            "iterate",
            AgentGraphWaitReason::Effect,
            0,
            BTreeMap::new(),
            ts(180),
        )
        .expect_err("a body-less iterator has no effect to complete from");
    assert_eq!(error.code(), "invalid-iterator-transition");
    let error = scheduler
        .fail_iterator_iteration(
            &plan,
            state,
            "iterate",
            AgentGraphWaitReason::Effect,
            0,
            "x",
            ts(180),
        )
        .expect_err("a body-less iterator has no effect to fail from");
    assert_eq!(error.code(), "invalid-iterator-transition");
}

#[test]
fn node_level_waiting_transitions_refuse_a_body_iterator() {
    let scheduler = AgentGraphScheduler::new();
    let (plan, state) = body_iteration_waiting(&scheduler);
    let error = scheduler
        .complete_waiting_node(
            &plan,
            state.clone(),
            "iterate",
            AgentGraphWaitReason::Effect,
            BTreeMap::new(),
            ts(190),
        )
        .expect_err("the node does not complete from its effect");
    assert_eq!(error.code(), "invalid-iterator-transition");
    let error = scheduler
        .fail_waiting_node(
            &plan,
            state.clone(),
            "iterate",
            AgentGraphWaitReason::Effect,
            "x",
            ts(190),
        )
        .expect_err("the node does not fail from its effect");
    assert_eq!(error.code(), "invalid-iterator-transition");
    let parked = scheduler
        .park_waiting_node(
            &plan,
            state,
            "iterate",
            AgentGraphWaitReason::Effect,
            "outcome-unknown",
            ts(190),
        )
        .expect("parking stays open to a body iterator")
        .state;
    let error = scheduler
        .resume_parked_node(&plan, parked, "iterate", ts(200))
        .expect_err("the node does not resume; its iteration does");
    assert_eq!(error.code(), "invalid-iterator-transition");
}

#[test]
fn an_iterator_completes_with_its_collected_outputs() {
    let scheduler = AgentGraphScheduler::new();
    let plan = iterator_plan(2);
    let state = start_iterator(&scheduler, &plan);
    let state = scheduler
        .complete_iterator_node_with_outputs(&plan, state, "iterate", outputs("all"), ts(170))
        .expect("the iterator completes with its outputs")
        .state;
    assert_eq!(node_state(&state, "iterate").output_refs, outputs("all"));
    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("ready set computes");
    assert_eq!(node_ids(&ready), vec!["terminal"]);
}
