//! An iterator with an effect body runs one effect per iteration through the
//! graph effect bridge (issue #71 item 2).
//!
//! Each iteration's effect is minted under the derived loop key
//! `<node>:<index>` and the iteration's own effect generation. Every command
//! that names one of the iterator's effects acts only when it names the
//! active iteration's expected id; any other id of the node's is a no-op.

use std::collections::{BTreeMap, BTreeSet};

use rakka_agent_workflow::{
    AgentCausationId, AgentCommand, AgentCommandId, AgentCommandMetadata,
    AgentCompiledExecutionPlan, AgentCompiledIteratorPolicy, AgentCompiledNodeId,
    AgentCompiledNodeKind, AgentCompiledNodeTarget, AgentCompiledPlanCompatibility,
    AgentCompiledPlanEdge, AgentCompiledPlanFingerprint, AgentCompiledPlanId,
    AgentCompiledPlanNode, AgentCompiledPlanPort, AgentCompiledPortDirection, AgentCompiledPortId,
    AgentCorrelationId, AgentDeduplicationKey, AgentDurabilityMetadata, AgentEffectId,
    AgentEffectKind, AgentGraphEffectBridge, AgentGraphEffectBridgeError,
    AgentGraphEffectFailureDisposition, AgentGraphEffectScheduleOutcome,
    AgentGraphEffectScheduleRequest, AgentGraphNodeState, AgentGraphNodeStatus,
    AgentGraphReconciliationDecision, AgentGraphRunState, AgentGraphScheduler,
    AgentGraphTerminalStatus, AgentGraphWaitReason, AgentOutboxSettlement, AgentRunCore,
    AgentRunEngineError, AgentRunId, AgentRunInbox, AgentRunRuntimeError, AgentRunState,
    AgentRunStatus, AgentStatePayload, AgentStep, AgentStepId, AgentStepKind, AgentStepRunner,
    AgentTenantId, AgentTimestampMillis, AgentWorkflow, AgentWorkflowId, ArtifactKind, ArtifactRef,
    RedactionStatus, StateSchemaVersion, WorkflowDefinitionVersion,
    COMPILED_GRAPH_ITERATOR_BODY_CAPABILITY, CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
    CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION, INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION,
};
use rakka_persistence::{InMemoryDurableStateStore, Revision};
use rakka_workflow::{
    ManualWorkflowClock, OutboxDispatchFuture, OutboxDispatchResult, OutboxDispatcher, OutboxEntry,
    OutboxMessageId, OutboxStatus, WorkflowState, WorkflowTimestamp,
};

type TestStore = InMemoryDurableStateStore<WorkflowState>;
type TestInbox = AgentRunInbox<TestStore, ManualWorkflowClock>;
type TestRunStore = InMemoryDurableStateStore<AgentRunState>;
type TestCore = AgentRunCore<TestRunStore, TestStore, ManualWorkflowClock>;

const WORKFLOW: &str = "workflow-iterator-body";

// ---- one effect per iteration ----

/// Three iterations, each scheduled and completed in turn: each mints its own
/// id under `loop=iterate:<i>` at generation 0, the node waits on it and runs
/// again, and the loop instance keeps its item and its output.
#[tokio::test]
async fn three_iterations_run_one_effect_each_in_turn() {
    let bridge = AgentGraphEffectBridge::new();
    let scheduler = AgentGraphScheduler::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-three");
    let mut inbox = recovered_inbox(&run_id).await;
    let mut state = running(&plan, &["iterate"]);
    let mut effect_ids = BTreeSet::new();
    let mut dedupe_keys = BTreeSet::new();

    for index in 0..3u32 {
        state = start_iteration(&plan, state, index);
        let scheduled = schedule(
            &bridge,
            &plan,
            state,
            request(&run_id, at(index, 10)),
            &mut inbox,
        )
        .await
        .unwrap_or_else(|error| panic!("iteration {index} schedules: {error:?}"));
        assert!(scheduled.acceptance.is_scheduled(), "iteration {index}");
        let effect = &scheduled.effect;
        let loop_key = format!("iterate:{index}");
        assert!(
            effect
                .effect_id
                .as_str()
                .contains(&format!(";loop={loop_key};")),
            "{}",
            effect.effect_id
        );
        assert!(
            !effect.effect_id.as_str().contains(";gen="),
            "{}",
            effect.effect_id
        );
        assert_eq!(effect.kind, AgentEffectKind::ToolCall);
        assert_eq!(attribute(effect, "loop_instance_id"), loop_key);
        assert_eq!(attribute(effect, "node_kind"), "tool-call");
        assert_eq!(attribute(effect, "target_class"), "tool:tool-call");
        assert_eq!(attribute(effect, "compiled_node_id"), "iterate");
        effect_ids.insert(effect.effect_id.clone());
        dedupe_keys.insert(effect.deduplication_key.clone());

        let node = node_state(&scheduled.transition.state, "iterate");
        assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
        assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::Effect));
        assert_eq!(node.scheduled_effect_ids.len(), index as usize + 1);
        assert_eq!(node.scheduled_effect_ids.last(), Some(&effect.effect_id));

        let effect_id = effect.effect_id.clone();
        let outcome = bridge
            .accept_and_apply_effect_completed(
                &plan,
                scheduled.transition.state,
                completed(
                    &bridge,
                    &plan,
                    &run_id,
                    &format!("cmd-complete-{index}"),
                    &effect_id,
                    &format!("out-{index}"),
                ),
                &mut inbox,
            )
            .await
            .unwrap_or_else(|error| panic!("iteration {index} completes: {error:?}"));
        assert_eq!(
            outcome.transition.changed_node_ids,
            vec![node_id("iterate")]
        );
        state = outcome.transition.state;
        let node = node_state(&state, "iterate");
        assert_eq!(node.status, AgentGraphNodeStatus::Running);
        assert_eq!(node.wait_reason, None);
        assert_eq!(scheduler.active_iteration(&state, "iterate"), None);
    }

    assert_eq!(effect_ids.len(), 3, "the ids are distinct");
    assert_eq!(dedupe_keys.len(), 3, "the dedupe keys are distinct");
    assert_eq!(state.loop_instances.len(), 3);
    for (index, iteration) in (0u32..).zip(&state.loop_instances) {
        assert_eq!(iteration.iteration_index, index);
        assert_eq!(iteration.status, AgentGraphNodeStatus::Completed);
        assert_eq!(iteration.item_ref, Some(artifact(&format!("item-{index}"))));
        assert_eq!(iteration.output_refs, item_output(&format!("out-{index}")));
        assert_eq!(iteration.effect_generation, 0);
    }
    assert_eq!(node_state(&state, "iterate").effect_generation, 0);
    assert_eq!(
        state.graph_schema_version,
        INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );

    let state = scheduler
        .complete_iterator_node_with_outputs(
            &plan,
            state,
            "iterate",
            item_output("collected"),
            ts(900),
        )
        .expect("the iterator completes with its collected outputs")
        .state;
    let node = node_state(&state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Completed);
    assert_eq!(node.output_refs, item_output("collected"));
    let ready = scheduler
        .compute_ready_nodes(&plan, &state)
        .expect("the ready set computes");
    assert_eq!(ready, vec![node_id("terminal")]);
}

/// While iteration 0's effect is out, a schedule for another loop instance is
/// refused, the scheduler refuses to start the next iteration, and the outbox
/// still holds iteration 0's entry alone.
#[tokio::test]
async fn an_iteration_cannot_schedule_while_its_effect_is_out() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-one-at-a-time");
    let mut inbox = recovered_inbox(&run_id).await;
    let state = start_iteration(&plan, running(&plan, &["iterate"]), 0);
    let first = schedule(&bridge, &plan, state, request(&run_id, 210), &mut inbox)
        .await
        .expect("iteration 0 schedules");
    let waiting = first.transition.state;

    let error = schedule(
        &bridge,
        &plan,
        waiting.clone(),
        request(&run_id, 220).loop_instance_id("iterate:1"),
        &mut inbox,
    )
    .await
    .expect_err("another loop instance cannot schedule while iteration 0's effect is out");
    assert_eq!(error.code(), "invalid-iterator-transition", "{error:?}");

    let error = AgentGraphScheduler::new()
        .start_iterator_iteration(&plan, waiting, "iterate", ts(230))
        .expect_err("the next iteration cannot start while the node waits");
    assert_eq!(error.code(), "invalid-graph-node-transition", "{error:?}");

    let due = inbox.due_effects().expect("due effects read");
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].effect.effect_id, first.effect.effect_id);
}

/// A repeat of the active iteration's schedule is the dedupe hit an effect
/// node's is: from the waiting state it changes nothing, and from the state
/// before the graph write it records the same id.
#[tokio::test]
async fn a_repeated_schedule_of_the_active_iteration_is_idempotent() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-repeat");
    let mut inbox = recovered_inbox(&run_id).await;
    let running_state = start_iteration(&plan, running(&plan, &["iterate"]), 0);
    let first = schedule(
        &bridge,
        &plan,
        running_state.clone(),
        request(&run_id, 210),
        &mut inbox,
    )
    .await
    .expect("iteration 0 schedules");
    assert!(first.acceptance.is_scheduled());
    let waiting = first.transition.state.clone();

    for repeat in [
        request(&run_id, 210),
        request(&run_id, 210).loop_instance_id("iterate:0"),
    ] {
        let again = schedule(&bridge, &plan, waiting.clone(), repeat, &mut inbox)
            .await
            .expect("a repeat from the waiting state is a duplicate");
        assert!(again.acceptance.is_duplicate());
        assert_eq!(again.effect.effect_id, first.effect.effect_id);
        assert!(again.transition.changed_node_ids.is_empty());
        assert_eq!(again.transition.state, waiting);
    }

    // The graph write was lost: the repeat from the running state records the
    // same entry's id.
    let again = schedule(
        &bridge,
        &plan,
        running_state,
        request(&run_id, 210),
        &mut inbox,
    )
    .await
    .expect("a repeat before the graph write is a duplicate");
    assert!(again.acceptance.is_duplicate());
    assert_eq!(again.effect.effect_id, first.effect.effect_id);
    assert_eq!(again.transition.state, waiting);
    assert_eq!(inbox.due_effects().expect("due effects read").len(), 1);
}

/// A request that names a loop instance other than the active iteration's is
/// refused before anything is written; the active one's own key is accepted.
#[tokio::test]
async fn a_request_naming_another_loop_instance_is_refused() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-named-loop");
    let mut inbox = recovered_inbox(&run_id).await;
    let state = start_iteration(&plan, running(&plan, &["iterate"]), 0);

    for named in ["iterate:1", "root", "other:0"] {
        let error = schedule(
            &bridge,
            &plan,
            state.clone(),
            request(&run_id, 210).loop_instance_id(named),
            &mut inbox,
        )
        .await
        .expect_err("a request naming another loop instance is refused");
        assert_eq!(
            error.code(),
            "invalid-iterator-transition",
            "{named}: {error:?}"
        );
    }
    assert!(inbox.due_effects().expect("due effects read").is_empty());

    let scheduled = schedule(
        &bridge,
        &plan,
        state,
        request(&run_id, 210).loop_instance_id("iterate:0"),
        &mut inbox,
    )
    .await
    .expect("the active iteration's own key schedules");
    assert_eq!(
        attribute(&scheduled.effect, "loop_instance_id"),
        "iterate:0"
    );
}

/// No iteration active, before the first one starts or after one completes:
/// the schedule is refused, and so is the stateless mapping, which has no
/// iteration to mint for.
#[tokio::test]
async fn scheduling_without_an_active_iteration_is_refused() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-no-iteration");
    let mut inbox = recovered_inbox(&run_id).await;
    let state = running(&plan, &["iterate"]);

    let error = schedule(
        &bridge,
        &plan,
        state.clone(),
        request(&run_id, 200),
        &mut inbox,
    )
    .await
    .expect_err("no iteration is active");
    assert_eq!(error.code(), "invalid-iterator-transition", "{error:?}");
    let error = bridge
        .effect_from_node(&plan, &request(&run_id, 200))
        .expect_err("the stateless mapping has no iteration");
    assert_eq!(error.code(), "invalid-iterator-transition", "{error:?}");
    assert!(inbox.due_effects().expect("due effects read").is_empty());

    let (_, state) = run_iteration(&bridge, &plan, &run_id, &mut inbox, state, 0).await;
    let error = schedule(&bridge, &plan, state, request(&run_id, 300), &mut inbox)
        .await
        .expect_err("the completed iteration is no longer active");
    assert_eq!(error.code(), "invalid-iterator-transition", "{error:?}");
    assert_eq!(inbox.due_effects().expect("due effects read").len(), 1);
}

// ---- commands act on the active iteration only ----

/// A second `EffectCompleted` for iteration 0, after iteration 1 started,
/// changes nothing: before iteration 1's effect is out and while it is.
#[tokio::test]
async fn a_duplicate_completion_of_an_earlier_iteration_is_a_no_op() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-duplicate-completion");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, state) = run_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    let started = start_iteration(&plan, state, 1);

    let duplicate = completed(&bridge, &plan, &run_id, "cmd-dup-0", &first_id, "late");
    let outcome = bridge
        .accept_and_apply_effect_completed(&plan, started.clone(), duplicate, &mut inbox)
        .await
        .expect("a duplicate before iteration 1's effect is a no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());
    assert_eq!(outcome.transition.state, started);

    let waiting = schedule(&bridge, &plan, started, request(&run_id, 310), &mut inbox)
        .await
        .expect("iteration 1 schedules")
        .transition
        .state;
    for command_id in ["cmd-complete-0", "cmd-dup-1"] {
        let duplicate = completed(&bridge, &plan, &run_id, command_id, &first_id, "late");
        let outcome = bridge
            .accept_and_apply_effect_completed(&plan, waiting.clone(), duplicate, &mut inbox)
            .await
            .expect("a duplicate while iteration 1's effect is out is a no-op");
        assert!(
            outcome.transition.changed_node_ids.is_empty(),
            "{command_id}"
        );
        assert_eq!(outcome.transition.state, waiting, "{command_id}");
    }
    let node = node_state(&waiting, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
    assert_eq!(waiting.loop_instances[0].output_refs, item_output("out-0"));
    assert_eq!(
        waiting.loop_instances[1].status,
        AgentGraphNodeStatus::Running
    );
}

/// A retry report, or an exhaustion, for iteration 0's effect while
/// iteration 1's is out leaves the state as it was: it neither records the
/// error on the node nor fails the graph.
#[tokio::test]
async fn a_stale_retry_report_for_an_earlier_iteration_changes_nothing() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-stale-retry");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, state) = run_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    let waiting = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, state, 1),
        request(&run_id, 310),
        &mut inbox,
    )
    .await
    .expect("iteration 1 schedules")
    .transition
    .state;

    for (command_id, disposition) in [
        (
            "cmd-stale-retry",
            AgentGraphEffectFailureDisposition::RetryScheduled,
        ),
        (
            "cmd-stale-exhausted",
            AgentGraphEffectFailureDisposition::Exhausted,
        ),
        (
            "cmd-stale-terminal",
            AgentGraphEffectFailureDisposition::Terminal,
        ),
    ] {
        let command = failed(
            &bridge,
            &plan,
            &run_id,
            command_id,
            &first_id,
            "tool-timeout",
            disposition,
        );
        let outcome = bridge
            .accept_and_apply_effect_failed(&plan, waiting.clone(), command, &mut inbox)
            .await
            .expect("a stale failure report is a no-op");
        assert!(
            outcome.transition.changed_node_ids.is_empty(),
            "{command_id}"
        );
        assert_eq!(outcome.transition.state, waiting, "{command_id}");
        assert!(outcome.settled_entries.is_empty(), "{command_id}");
    }
    assert_eq!(node_state(&waiting, "iterate").error_code, None);
}

/// An exhausted failure of iteration 1 fails it, the node and the graph; the
/// sibling is cancelled and its entry settled before the transition is handed
/// back. Iteration 0 stays completed.
#[tokio::test]
async fn an_exhausted_iteration_fails_the_graph_and_settles_its_siblings_entry() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = sibling_plan();
    let run_id = AgentRunId::new("run-iterator-exhausted");
    let mut inbox = recovered_inbox(&run_id).await;
    let sibling = schedule(
        &bridge,
        &plan,
        running(&plan, &["iterate", "sibling"]),
        request_for(&run_id, "sibling", 160),
        &mut inbox,
    )
    .await
    .expect("the sibling's effect schedules");
    let sibling_id = sibling.effect.effect_id.clone();
    let (first_id, state) = run_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        sibling.transition.state,
        0,
    )
    .await;
    let second = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, state, 1),
        request(&run_id, 310),
        &mut inbox,
    )
    .await
    .expect("iteration 1 schedules");
    let second_id = second.effect.effect_id.clone();

    let outcome = bridge
        .accept_and_apply_effect_failed(
            &plan,
            second.transition.state,
            failed(
                &bridge,
                &plan,
                &run_id,
                "cmd-exhausted-1",
                &second_id,
                "retry-budget-exhausted",
                AgentGraphEffectFailureDisposition::Exhausted,
            ),
            &mut inbox,
        )
        .await
        .expect("the exhausted iteration fails the graph");

    let state = &outcome.transition.state;
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    let node = node_state(state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Failed);
    assert_eq!(node.error_code.as_deref(), Some("retry-budget-exhausted"));
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(state.loop_instances[1].status, AgentGraphNodeStatus::Failed);
    assert_eq!(
        node_state(state, "sibling").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        settled_pairs(&outcome),
        vec![(sibling_id.clone(), AgentOutboxSettlement::Cancelled)]
    );
    assert_eq!(entry(&inbox, &sibling_id).status(), OutboxStatus::Cancelled);
    assert_eq!(entry(&inbox, &second_id).status(), OutboxStatus::Pending);
    assert_eq!(entry(&inbox, &first_id).status(), OutboxStatus::Pending);
}

/// A reconciliation park in iteration 0: `NotExecuted` re-offers iteration 0
/// under its own generation 1 and stamps the state 3, a generation-0
/// completion after the resume is a no-op, the generation-1 completion
/// completes the iteration, and iteration 1's first effect is generation 0.
#[tokio::test]
async fn a_parked_iteration_is_re_offered_under_its_own_generation() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-re-offer");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    assert_eq!(
        parked.graph_schema_version,
        INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );
    assert_eq!(
        parked.loop_instances[0].status,
        AgentGraphNodeStatus::Running
    );

    // A schedule is refused while the node is parked.
    let error = schedule(
        &bridge,
        &plan,
        parked.clone(),
        request(&run_id, 260),
        &mut inbox,
    )
    .await
    .expect_err("a parked node refuses a schedule until it is resumed");
    assert_eq!(
        error.code(),
        "invalid-graph-effect-node-status",
        "{error:?}"
    );

    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            parked,
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-not-executed-0",
                &first_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            &mut inbox,
        )
        .await
        .expect("not-executed resumes the iteration")
        .transition
        .state;
    let node = node_state(&resumed, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Running);
    assert_eq!(node.wait_reason, None);
    assert_eq!(node.effect_generation, 0, "the node's generation stays 0");
    assert_eq!(resumed.loop_instances[0].effect_generation, 1);
    assert_eq!(
        resumed.loop_instances[0].status,
        AgentGraphNodeStatus::Running
    );
    assert_eq!(
        resumed.graph_schema_version,
        CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );

    // Generation 0's outcomes no longer act, before or after the re-offer.
    let stale = completed(&bridge, &plan, &run_id, "cmd-stale-0", &first_id, "stale");
    let outcome = bridge
        .accept_and_apply_effect_completed(&plan, resumed.clone(), stale, &mut inbox)
        .await
        .expect("a generation-0 completion after the resume is a no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());
    assert_eq!(outcome.transition.state, resumed);

    let re_offer = schedule(&bridge, &plan, resumed, request(&run_id, 300), &mut inbox)
        .await
        .expect("generation 1 schedules");
    assert!(re_offer.acceptance.is_scheduled());
    let second_id = re_offer.effect.effect_id.clone();
    assert_eq!(second_id.as_str(), format!("{};gen=1", first_id.as_str()));
    assert_eq!(entry(&inbox, &second_id).status(), OutboxStatus::Pending);
    let waiting = re_offer.transition.state;
    let stale = completed(&bridge, &plan, &run_id, "cmd-stale-0b", &first_id, "stale");
    let outcome = bridge
        .accept_and_apply_effect_completed(&plan, waiting.clone(), stale, &mut inbox)
        .await
        .expect("a generation-0 completion while generation 1 is out is a no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());
    assert_eq!(outcome.transition.state, waiting);
    let stale_decision = decided(
        &bridge,
        &plan,
        &run_id,
        "cmd-stale-decision",
        &first_id,
        AgentGraphReconciliationDecision::NotExecuted,
    );
    let outcome = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            waiting.clone(),
            stale_decision,
            &mut inbox,
        )
        .await
        .expect("a generation-0 decision is a no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());

    let state = bridge
        .accept_and_apply_effect_completed(
            &plan,
            waiting,
            completed(&bridge, &plan, &run_id, "cmd-gen-1", &second_id, "out-0"),
            &mut inbox,
        )
        .await
        .expect("the generation-1 completion completes iteration 0")
        .transition
        .state;
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(state.loop_instances[0].output_refs, item_output("out-0"));
    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Running
    );

    let next = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, state, 1),
        request(&run_id, 400),
        &mut inbox,
    )
    .await
    .expect("iteration 1 schedules");
    let next_id = next.effect.effect_id.as_str();
    assert!(next_id.contains(";loop=iterate:1;"), "{next_id}");
    assert!(!next_id.contains(";gen="), "{next_id}");
    assert_eq!(
        next.transition.state.graph_schema_version,
        CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION
    );
}

/// An abandon decision on a parked iteration fails it, the node and the graph.
#[tokio::test]
async fn an_abandoned_iteration_fails_the_graph() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-abandon");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;

    let state = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            parked,
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-abandon-0",
                &first_id,
                AgentGraphReconciliationDecision::Abandon {
                    error_code: "reconciliation-abandoned".to_string(),
                },
            ),
            &mut inbox,
        )
        .await
        .expect("abandon fails the iteration")
        .transition
        .state;
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    let node = node_state(&state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Failed);
    assert_eq!(node.error_code.as_deref(), Some("reconciliation-abandoned"));
    assert_eq!(state.loop_instances[0].status, AgentGraphNodeStatus::Failed);
}

/// A late `EffectCompleted` of a parked iteration's own id completes the
/// iteration from the park: the node runs again with its wait reason and
/// error code cleared, and a `NotExecuted` on that id after it is a no-op.
#[tokio::test]
async fn a_late_completion_of_a_parked_iteration_completes_it() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-late-completion");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    assert_eq!(
        node_state(&parked, "iterate").error_code.as_deref(),
        Some("effect-outcome-unknown")
    );

    let transition = bridge
        .accept_and_apply_effect_completed(
            &plan,
            parked,
            completed(&bridge, &plan, &run_id, "cmd-late-0", &first_id, "late-0"),
            &mut inbox,
        )
        .await
        .expect("a late completion completes the parked iteration")
        .transition;
    assert_eq!(transition.changed_node_ids, vec![node_id("iterate")]);
    let state = transition.state;
    let node = node_state(&state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Running);
    assert_eq!(node.wait_reason, None);
    assert_eq!(node.error_code, None);
    assert_eq!(node.effect_generation, 0);
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(state.loop_instances[0].output_refs, item_output("late-0"));
    assert_eq!(state.terminal_status, None);

    let outcome = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            state.clone(),
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-not-executed-after-late-0",
                &first_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            &mut inbox,
        )
        .await
        .expect("a decision after the late completion is a no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());
    assert_eq!(outcome.transition.state, state);
}

/// A late exhausted failure of a parked iteration's own id fails the
/// iteration, the node and the graph from the park.
#[tokio::test]
async fn a_late_exhaustion_of_a_parked_iteration_fails_it() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-late-exhaustion");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;

    let state = bridge
        .accept_and_apply_effect_failed(
            &plan,
            parked,
            failed(
                &bridge,
                &plan,
                &run_id,
                "cmd-late-exhausted-0",
                &first_id,
                "retry-budget-exhausted",
                AgentGraphEffectFailureDisposition::Exhausted,
            ),
            &mut inbox,
        )
        .await
        .expect("a late exhaustion fails the parked iteration")
        .transition
        .state;
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    let node = node_state(&state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Failed);
    assert_eq!(node.wait_reason, None);
    assert_eq!(node.error_code.as_deref(), Some("retry-budget-exhausted"));
    assert_eq!(state.loop_instances[0].status, AgentGraphNodeStatus::Failed);
    assert!(state.loop_instances[0].completed_at.is_some());
}

/// A retry report naming a parked iteration's own id is stale (its entry was
/// terminal when the park was accepted) and changes nothing.
#[tokio::test]
async fn a_retry_report_for_a_parked_iteration_is_a_no_op() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-parked-retry");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;

    let outcome = bridge
        .accept_and_apply_effect_failed(
            &plan,
            parked.clone(),
            failed(
                &bridge,
                &plan,
                &run_id,
                "cmd-parked-retry-0",
                &first_id,
                "tool-timeout",
                AgentGraphEffectFailureDisposition::RetryScheduled,
            ),
            &mut inbox,
        )
        .await
        .expect("a retry report for a parked iteration is a no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());
    assert_eq!(outcome.transition.state, parked);
    assert!(outcome.settled_entries.is_empty());
    let node = node_state(&parked, "iterate");
    assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::Reconciliation));
    assert_eq!(node.error_code.as_deref(), Some("effect-outcome-unknown"));
}

/// A retry report naming the active iteration's own id keeps the node
/// waiting on the effect with the error recorded; the later completion
/// completes the iteration and clears the error.
#[tokio::test]
async fn a_retry_report_for_the_active_iteration_keeps_it_waiting() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-active-retry");
    let mut inbox = recovered_inbox(&run_id).await;
    let scheduled = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, running(&plan, &["iterate"]), 0),
        request(&run_id, at(0, 10)),
        &mut inbox,
    )
    .await
    .expect("iteration 0 schedules");
    let effect_id = scheduled.effect.effect_id.clone();

    let transition = bridge
        .accept_and_apply_effect_failed(
            &plan,
            scheduled.transition.state,
            failed(
                &bridge,
                &plan,
                &run_id,
                "cmd-active-retry-0",
                &effect_id,
                "tool-timeout",
                AgentGraphEffectFailureDisposition::RetryScheduled,
            ),
            &mut inbox,
        )
        .await
        .expect("a retry report for the active iteration applies")
        .transition;
    assert_eq!(transition.changed_node_ids, vec![node_id("iterate")]);
    let retrying = transition.state;
    let node = node_state(&retrying, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
    assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::Effect));
    assert_eq!(node.error_code.as_deref(), Some("tool-timeout"));
    assert_eq!(
        retrying.loop_instances[0].status,
        AgentGraphNodeStatus::Running
    );
    assert_eq!(retrying.terminal_status, None);

    let state = bridge
        .accept_and_apply_effect_completed(
            &plan,
            retrying,
            completed(
                &bridge,
                &plan,
                &run_id,
                "cmd-retried-0",
                &effect_id,
                "out-0",
            ),
            &mut inbox,
        )
        .await
        .expect("the completion after the retry completes the iteration")
        .transition
        .state;
    let node = node_state(&state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Running);
    assert_eq!(node.wait_reason, None);
    assert_eq!(node.error_code, None);
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(state.loop_instances[0].output_refs, item_output("out-0"));
}

/// A child-workflow body waits as a child-workflow node does, and its
/// iterations complete and fail from that wait.
#[tokio::test]
async fn a_child_workflow_body_waits_as_a_child_workflow() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ChildWorkflowCommand, 3);
    let run_id = AgentRunId::new("run-iterator-child-workflow");
    let mut inbox = recovered_inbox(&run_id).await;
    let state = start_iteration(&plan, running(&plan, &["iterate"]), 0);
    let scheduled = schedule(&bridge, &plan, state, request(&run_id, 210), &mut inbox)
        .await
        .expect("a child-workflow iteration schedules");
    assert_eq!(scheduled.effect.kind, AgentEffectKind::ChildWorkflowCommand);
    assert_eq!(
        attribute(&scheduled.effect, "node_kind"),
        "child-workflow-command"
    );
    assert_eq!(
        attribute(&scheduled.effect, "target_class"),
        "workflow:child-workflow-command"
    );
    let node = node_state(&scheduled.transition.state, "iterate");
    assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::ChildWorkflow));

    let first_id = scheduled.effect.effect_id.clone();
    let state = bridge
        .accept_and_apply_effect_completed(
            &plan,
            scheduled.transition.state,
            completed(&bridge, &plan, &run_id, "cmd-child-0", &first_id, "child-0"),
            &mut inbox,
        )
        .await
        .expect("the child workflow's completion completes the iteration")
        .transition
        .state;
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Running
    );

    let second = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, state, 1),
        request(&run_id, 310),
        &mut inbox,
    )
    .await
    .expect("iteration 1 schedules");
    let second_id = second.effect.effect_id.clone();
    let state = bridge
        .accept_and_apply_effect_failed(
            &plan,
            second.transition.state,
            failed(
                &bridge,
                &plan,
                &run_id,
                "cmd-child-1",
                &second_id,
                "child-workflow-failed",
                AgentGraphEffectFailureDisposition::Terminal,
            ),
            &mut inbox,
        )
        .await
        .expect("a terminal child failure fails the iteration")
        .transition
        .state;
    assert_eq!(state.loop_instances[1].status, AgentGraphNodeStatus::Failed);
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
}

// ---- recovery ----

/// An iteration's effect whose graph write was lost is linked back to the
/// node by recovery, and its completion completes the iteration.
#[tokio::test]
async fn recovery_links_an_iterations_effect_lost_before_the_graph_write() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-recovery");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, state) = run_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    let before_write = start_iteration(&plan, state, 1);
    let lost = schedule(
        &bridge,
        &plan,
        before_write.clone(),
        request(&run_id, 310),
        &mut inbox,
    )
    .await
    .expect("iteration 1 schedules");
    let lost_id = lost.effect.effect_id.clone();

    let effects = unlisted_effects(&inbox, &before_write);
    assert_eq!(
        effects
            .iter()
            .map(|effect| effect.effect_id.clone())
            .collect::<Vec<_>>(),
        vec![lost_id.clone()]
    );
    let transition = bridge.reconcile_recovered_effects(before_write, &effects);
    assert_eq!(transition.changed_node_ids, vec![node_id("iterate")]);
    let node = node_state(&transition.state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
    assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::Effect));
    assert_eq!(node.scheduled_effect_ids, vec![first_id, lost_id.clone()]);

    let again = bridge.reconcile_recovered_effects(transition.state.clone(), &effects);
    assert!(again.changed_node_ids.is_empty(), "the link is idempotent");

    let state = bridge
        .accept_and_apply_effect_completed(
            &plan,
            transition.state,
            completed(
                &bridge,
                &plan,
                &run_id,
                "cmd-recovered-1",
                &lost_id,
                "out-1",
            ),
            &mut inbox,
        )
        .await
        .expect("the recovered effect's completion completes iteration 1")
        .transition
        .state;
    assert_eq!(
        state.loop_instances[1].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(state.loop_instances[1].output_refs, item_output("out-1"));
}

/// An unlisted entry of an earlier iteration, or of a superseded generation
/// of the active one, is left alone by recovery; the active iteration's own
/// entry beside it is still linked.
#[tokio::test]
async fn recovery_leaves_an_earlier_iterations_entry_alone() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-recovery-earlier");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, state) = run_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    let mut before_write = start_iteration(&plan, state, 1);
    let lost_id = schedule(
        &bridge,
        &plan,
        before_write.clone(),
        request(&run_id, 310),
        &mut inbox,
    )
    .await
    .expect("iteration 1 schedules")
    .effect
    .effect_id;
    // Iteration 0's entry is one no node lists.
    before_write
        .node_states
        .get_mut(&node_id("iterate"))
        .expect("the iterator's state")
        .scheduled_effect_ids
        .clear();

    let effects = unlisted_effects(&inbox, &before_write);
    assert_eq!(effects.len(), 2);
    let transition = bridge.reconcile_recovered_effects(before_write.clone(), &effects);
    let node = node_state(&transition.state, "iterate");
    assert_eq!(
        node.scheduled_effect_ids,
        vec![lost_id.clone()],
        "only the active iteration's entry is linked"
    );
    assert!(!node.scheduled_effect_ids.contains(&first_id));

    // Iteration 0's entry alone links nothing.
    let earlier: Vec<_> = effects
        .iter()
        .filter(|effect| effect.effect_id == first_id)
        .cloned()
        .collect();
    let transition = bridge.reconcile_recovered_effects(before_write.clone(), &earlier);
    assert!(transition.changed_node_ids.is_empty());
    assert_eq!(transition.state, before_write);

    // A superseded generation of the active iteration links nothing either.
    let mut re_offered = before_write;
    re_offered.loop_instances[1].effect_generation = 1;
    let active: Vec<_> = effects
        .iter()
        .filter(|effect| effect.effect_id == lost_id)
        .cloned()
        .collect();
    let transition = bridge.reconcile_recovered_effects(re_offered.clone(), &active);
    assert!(transition.changed_node_ids.is_empty());
    assert_eq!(transition.state, re_offered);
}

/// An iteration's entry whose iteration start was never persisted (the
/// state has no loop instances) is left alone by recovery: the node stays
/// running with nothing linked. Once the iteration starts, the same
/// schedule dedupes onto that entry and its completion completes the
/// iteration.
#[tokio::test]
async fn recovery_leaves_an_iteration_entry_alone_when_its_start_was_never_persisted() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-recovery-unstarted");
    let mut inbox = recovered_inbox(&run_id).await;
    let never_started = running(&plan, &["iterate"]);
    let lost = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, never_started.clone(), 0),
        request(&run_id, 210),
        &mut inbox,
    )
    .await
    .expect("iteration 0 schedules");
    let lost_id = lost.effect.effect_id.clone();
    assert!(never_started.loop_instances.is_empty());

    let effects = unlisted_effects(&inbox, &never_started);
    assert_eq!(
        effects
            .iter()
            .map(|effect| effect.effect_id.clone())
            .collect::<Vec<_>>(),
        vec![lost_id.clone()]
    );
    let transition = bridge.reconcile_recovered_effects(never_started.clone(), &effects);
    assert!(transition.changed_node_ids.is_empty());
    assert_eq!(transition.state, never_started);
    let node = node_state(&transition.state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Running);
    assert!(node.scheduled_effect_ids.is_empty());

    let again = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, transition.state, 0),
        request(&run_id, 210),
        &mut inbox,
    )
    .await
    .expect("the started iteration schedules again");
    assert!(again.acceptance.is_duplicate());
    assert_eq!(again.effect.effect_id, lost_id);
    let node = node_state(&again.transition.state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
    assert_eq!(node.scheduled_effect_ids, vec![lost_id.clone()]);

    let state = bridge
        .accept_and_apply_effect_completed(
            &plan,
            again.transition.state,
            completed(
                &bridge,
                &plan,
                &run_id,
                "cmd-unstarted-0",
                &lost_id,
                "out-0",
            ),
            &mut inbox,
        )
        .await
        .expect("the completion completes iteration 0")
        .transition
        .state;
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(state.loop_instances[0].output_refs, item_output("out-0"));
    assert_eq!(
        node_state(&state, "iterate").status,
        AgentGraphNodeStatus::Running
    );
}

/// After a persisted `NotExecuted` resume, the re-offered iteration's
/// generation-1 entry whose graph write was lost is linked by recovery, and
/// its completion completes the iteration.
#[tokio::test]
async fn recovery_links_a_re_offered_iterations_effect_lost_before_the_graph_write() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-recovery-re-offer");
    let mut inbox = recovered_inbox(&run_id).await;
    let (first_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            parked,
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-not-executed-0",
                &first_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            &mut inbox,
        )
        .await
        .expect("not-executed resumes the iteration")
        .transition
        .state;
    assert_eq!(resumed.loop_instances[0].effect_generation, 1);
    let lost_id = schedule(
        &bridge,
        &plan,
        resumed.clone(),
        request(&run_id, 300),
        &mut inbox,
    )
    .await
    .expect("generation 1 schedules")
    .effect
    .effect_id;
    assert!(lost_id.as_str().ends_with(";gen=1"), "{lost_id}");

    let effects = unlisted_effects(&inbox, &resumed);
    assert_eq!(
        effects
            .iter()
            .map(|effect| effect.effect_id.clone())
            .collect::<Vec<_>>(),
        vec![lost_id.clone()]
    );
    let transition = bridge.reconcile_recovered_effects(resumed, &effects);
    assert_eq!(transition.changed_node_ids, vec![node_id("iterate")]);
    let node = node_state(&transition.state, "iterate");
    assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
    assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::Effect));
    assert_eq!(node.scheduled_effect_ids, vec![first_id, lost_id.clone()]);

    let state = bridge
        .accept_and_apply_effect_completed(
            &plan,
            transition.state,
            completed(&bridge, &plan, &run_id, "cmd-re-offer-1", &lost_id, "out-0"),
            &mut inbox,
        )
        .await
        .expect("the generation-1 completion completes iteration 0")
        .transition
        .state;
    assert_eq!(
        state.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(state.loop_instances[0].output_refs, item_output("out-0"));
}

// ---- cancellation ----

/// The run's cancel, through [`AgentRunCore::cancel`], while an
/// iteration's effect is out: the iteration's pending entry is settled and
/// its loop instance cancelled, and the earlier iteration's dispatched entry
/// and completed loop instance are left alone.
#[tokio::test]
async fn a_cancel_while_an_iterations_effect_is_out_settles_its_entry() {
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-cancel-out");
    let mut core = core_with_iterator_started(&run_id, &plan).await;
    let first_id = core_schedule_iteration(&mut core, &plan, &run_id, 0).await;
    dispatch_all(&mut core).await;
    core_apply_completion(&mut core, &plan, &run_id, &first_id).await;
    let second_id = core_schedule_iteration(&mut core, &plan, &run_id, 1).await;
    request_cancellation(&mut core).await;

    let cancellation = core.cancel(ts(600)).await.expect("the run cancels");

    assert_eq!(
        cancellation.cancelled_node_ids,
        vec![node_id("iterate"), node_id("terminal")]
    );
    assert_eq!(
        cancellation
            .settled_entries
            .iter()
            .map(|settled| (settled.effect_id.clone(), settled.settlement))
            .collect::<Vec<_>>(),
        vec![(second_id.clone(), AgentOutboxSettlement::Cancelled)]
    );
    let graph = cancellation
        .transition
        .state
        .graph_state
        .as_ref()
        .expect("the run has its graph");
    assert_eq!(
        graph.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    assert_eq!(
        graph.loop_instances[1].status,
        AgentGraphNodeStatus::Cancelled
    );
    let inbox = core.parts_mut().inbox;
    assert_eq!(entry(inbox, &second_id).status(), OutboxStatus::Cancelled);
    assert_eq!(entry(inbox, &first_id).status(), OutboxStatus::Dispatched);
}

/// The run's cancel, through [`AgentRunCore::cancel`], while an iteration is
/// parked: the node and its loop instance are cancelled. The park needed the
/// iteration's entry exhausted, so the settle finds it finished, leaves it
/// exhausted and reports nothing, and nothing of the run is left due.
#[tokio::test]
async fn a_cancel_while_an_iteration_is_parked_cancels_it_and_leaves_its_exhausted_entry() {
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-cancel-parked");
    let mut core = core_with_iterator_started(&run_id, &plan).await;
    let parked_id = core_schedule_iteration(&mut core, &plan, &run_id, 0).await;
    core_park(&mut core, &plan, &run_id, &parked_id).await;
    request_cancellation(&mut core).await;

    let cancellation = core.cancel(ts(600)).await.expect("the parked run cancels");

    assert_eq!(
        cancellation.cancelled_node_ids,
        vec![node_id("iterate"), node_id("terminal")]
    );
    assert!(cancellation.settled_entries.is_empty());
    assert_eq!(
        cancellation.transition.next_status,
        AgentRunStatus::Cancelled
    );
    let graph = cancellation
        .transition
        .state
        .graph_state
        .as_ref()
        .expect("the run has its graph");
    assert_eq!(
        graph.terminal_status,
        Some(AgentGraphTerminalStatus::Cancelled)
    );
    assert_eq!(
        node_state(graph, "iterate").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        graph.loop_instances[0].status,
        AgentGraphNodeStatus::Cancelled
    );
    let inbox = core.parts_mut().inbox;
    assert_eq!(entry(inbox, &parked_id).status(), OutboxStatus::Exhausted);
    assert!(inbox.due_effects().expect("due effects read").is_empty());
}

// ---- an iterator without a body ----

/// An iterator without a body is no effect node, with an iteration active or
/// not.
#[tokio::test]
async fn an_iterator_without_a_body_is_still_refused_as_an_effect_node() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_less_plan();
    let run_id = AgentRunId::new("run-iterator-no-body");
    let mut inbox = recovered_inbox(&run_id).await;
    let state = running(&plan, &["iterate"]);

    let error = schedule(
        &bridge,
        &plan,
        state.clone(),
        request(&run_id, 200),
        &mut inbox,
    )
    .await
    .expect_err("an iterator without a body schedules no effect");
    assert_eq!(
        error.code(),
        "unsupported-graph-effect-node-kind",
        "{error:?}"
    );

    let state = AgentGraphScheduler::new()
        .start_iterator_iteration(&plan, state, "iterate", ts(210))
        .expect("iteration 0 starts")
        .state;
    let error = schedule(&bridge, &plan, state, request(&run_id, 220), &mut inbox)
        .await
        .expect_err("an active iteration gives it no effect either");
    assert_eq!(
        error.code(),
        "unsupported-graph-effect-node-kind",
        "{error:?}"
    );
    let error = bridge
        .effect_from_node(&plan, &request(&run_id, 220))
        .expect_err("nor does the stateless mapping");
    assert_eq!(
        error.code(),
        "unsupported-graph-effect-node-kind",
        "{error:?}"
    );
    assert!(inbox.due_effects().expect("due effects read").is_empty());
}

// ---- the run core ----

/// The run core drives a body iterator end to end: start the node, then per
/// item start the iteration, schedule its effect, dispatch and apply the
/// completion; then complete the iterator with its collected outputs and the
/// successor is runnable.
#[tokio::test]
async fn the_core_drives_an_iterator_end_to_end() {
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-core-end-to-end");
    let mut core = core_with_iterator_started(&run_id, &plan).await;

    for index in 0..2 {
        core.start_graph_iteration(
            &plan,
            node_id("iterate"),
            Some(artifact(&format!("item-{index}"))),
            ts(at(index, 0)),
        )
        .await
        .expect("the iteration starts");
        let effect_id = core
            .schedule_graph_node_effect(&plan, request(&run_id, at(index, 10)))
            .await
            .expect("the iteration's effect schedules")
            .effect_outcome
            .effect
            .effect_id;
        dispatch_all(&mut core).await;
        core_apply_completion(&mut core, &plan, &run_id, &effect_id).await;
    }

    let transition = core
        .complete_graph_iterator(&plan, node_id("iterate"), item_output("collected"), ts(900))
        .await
        .expect("the iterator completes");

    assert_eq!(
        node_state(&transition.graph_transition.state, "iterate").status,
        AgentGraphNodeStatus::Completed
    );
    let ready = core
        .mark_graph_ready(&plan, ts(910))
        .await
        .expect("the successor is marked ready");
    assert_eq!(
        ready.graph_transition.runnable_node_ids,
        vec![node_id("terminal")]
    );
}

/// The bound reached through the core fails the graph and settles the
/// running sibling's entry before the graph is persisted.
#[tokio::test]
async fn the_bound_through_the_core_settles_the_siblings_entry() {
    let plan = sibling_plan();
    let run_id = AgentRunId::new("run-iterator-core-bound");
    let mut core = core_with_iterator_started(&run_id, &plan).await;
    core.start_graph_node(&plan, node_id("sibling"), ts(155))
        .await
        .expect("the sibling starts");
    let sibling_id = core
        .schedule_graph_node_effect(&plan, request_for(&run_id, "sibling", 160))
        .await
        .expect("the sibling's effect schedules")
        .effect_outcome
        .effect
        .effect_id;
    for index in 0..3 {
        core.start_graph_iteration(&plan, node_id("iterate"), None, ts(at(index, 0)))
            .await
            .expect("the iteration starts");
        let effect_id = core
            .schedule_graph_node_effect(&plan, request(&run_id, at(index, 10)))
            .await
            .expect("the iteration's effect schedules")
            .effect_outcome
            .effect
            .effect_id;
        core_apply_completion(&mut core, &plan, &run_id, &effect_id).await;
    }

    let transition = core
        .start_graph_iteration(&plan, node_id("iterate"), None, ts(2_000))
        .await
        .expect("the bound fails the graph, not the call");

    let state = &transition.graph_transition.state;
    assert_eq!(
        state.terminal_status,
        Some(AgentGraphTerminalStatus::Failed)
    );
    assert_eq!(
        node_state(state, "sibling").status,
        AgentGraphNodeStatus::Cancelled
    );
    assert_eq!(
        entry(core.parts_mut().inbox, &sibling_id).status(),
        OutboxStatus::Cancelled
    );
}

/// The bound reached on a run `fail_run` ended is refused before the
/// settle (issue #290): the running sibling's entry is left as it was.
#[tokio::test]
async fn the_bound_on_an_ended_run_settles_nothing() {
    let plan = sibling_plan();
    let run_id = AgentRunId::new("run-iterator-ended-bound");
    let mut core = core_with_iterator_started(&run_id, &plan).await;
    core.start_graph_node(&plan, node_id("sibling"), ts(155))
        .await
        .expect("the sibling starts");
    let sibling_id = core
        .schedule_graph_node_effect(&plan, request_for(&run_id, "sibling", 160))
        .await
        .expect("the sibling's effect schedules")
        .effect_outcome
        .effect
        .effect_id;
    for index in 0..3 {
        core.start_graph_iteration(&plan, node_id("iterate"), None, ts(at(index, 0)))
            .await
            .expect("the iteration starts");
        let effect_id = core
            .schedule_graph_node_effect(&plan, request(&run_id, at(index, 10)))
            .await
            .expect("the iteration's effect schedules")
            .effect_outcome
            .effect
            .effect_id;
        core_apply_completion(&mut core, &plan, &run_id, &effect_id).await;
    }
    core.fail_run("deadline".to_string(), ts(1_900))
        .await
        .expect("the run fails");

    let refused = core
        .start_graph_iteration(&plan, node_id("iterate"), None, ts(2_000))
        .await
        .expect_err("an ended run refuses the iteration's start");

    assert!(
        matches!(
            &refused,
            AgentRunRuntimeError::RunEngine {
                error: AgentRunEngineError::InvalidTransition {
                    from: AgentRunStatus::Failed,
                    ..
                }
            }
        ),
        "{refused:?}"
    );
    assert_eq!(
        entry(core.parts_mut().inbox, &sibling_id).status(),
        OutboxStatus::Pending
    );
}

// ---- a lost generation (issue #234) ----
//
// A build from before issue #71 item 2, rolled back to after plans with a body
// are registered, can drop a re-offered iteration's generation when it
// re-encodes the graph state (the issue #71 item 2 entry in
// `docs/rakka-compatibility.md`, "Not covered"). The states that leaves are
// refused, not waited on silently. A plain effect node keeps today's answers.

/// A completion of the re-offered generation, after the iteration was
/// dropped back to generation 0, is refused before the inbox accepts it.
#[tokio::test]
async fn a_completion_of_a_dropped_generation_is_refused_and_writes_nothing() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-complete");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(waiting, 0);

    let before = revision(&inbox);
    let error = bridge
        .accept_and_apply_effect_completed(
            &plan,
            dropped,
            completed(
                &bridge,
                &plan,
                &run_id,
                "cmd-ahead-complete",
                &gen1_id,
                "late",
            ),
            &mut inbox,
        )
        .await
        .expect_err("a completion ahead of the iteration is refused");
    assert_ahead(&error, &gen1_id);
    assert_eq!(revision(&inbox), before, "the refusal writes nothing");
}

/// A failure of the re-offered generation, after the drop, is refused too.
#[tokio::test]
async fn a_failure_of_a_dropped_generation_is_refused() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-fail");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(waiting, 0);

    let before = revision(&inbox);
    let error = bridge
        .accept_and_apply_effect_failed(
            &plan,
            dropped,
            failed(
                &bridge,
                &plan,
                &run_id,
                "cmd-ahead-fail",
                &gen1_id,
                "tool-exhausted",
                AgentGraphEffectFailureDisposition::Exhausted,
            ),
            &mut inbox,
        )
        .await
        .expect_err("a failure ahead of the iteration is refused");
    assert_ahead(&error, &gen1_id);
    assert_eq!(revision(&inbox), before, "the refusal writes nothing");
}

/// The re-offered generation parks too; after the drop, a decision naming
/// it is refused, `abandon` as well as `not-executed`.
#[tokio::test]
async fn a_decision_on_a_dropped_generation_is_refused() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-decision");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(
        park_on(&bridge, &plan, &run_id, &mut inbox, waiting, &gen1_id).await,
        0,
    );

    for (command_id, decision) in [
        (
            "cmd-ahead-not-executed",
            AgentGraphReconciliationDecision::NotExecuted,
        ),
        (
            "cmd-ahead-abandon",
            AgentGraphReconciliationDecision::Abandon {
                error_code: "abandoned-by-operator".to_string(),
            },
        ),
    ] {
        let before = revision(&inbox);
        let error = bridge
            .accept_and_apply_reconciliation_decision(
                &plan,
                dropped.clone(),
                decided(&bridge, &plan, &run_id, command_id, &gen1_id, decision),
                &mut inbox,
            )
            .await
            .expect_err("a decision ahead of the iteration is refused");
        assert_ahead(&error, &gen1_id);
        assert_eq!(revision(&inbox), before, "the refusal writes nothing");
    }
}

/// An `abandon` with a blank cause is refused for the cause even when it also
/// names a generation ahead of the iteration's: the sender can put the cause
/// right, and only then learns that the generation is gone.
#[tokio::test]
async fn a_blank_abandon_on_a_dropped_generation_is_refused_for_its_cause() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-blank-abandon");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(
        park_on(&bridge, &plan, &run_id, &mut inbox, waiting, &gen1_id).await,
        0,
    );
    let before = revision(&inbox);

    let error = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            dropped,
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-ahead-blank-abandon",
                &gen1_id,
                AgentGraphReconciliationDecision::Abandon {
                    error_code: "  ".to_string(),
                },
            ),
            &mut inbox,
        )
        .await
        .expect_err("a blank cause is refused");

    assert_eq!(error.code(), "empty-reconciliation-cause", "{error:?}");
    assert_eq!(revision(&inbox), before, "the refusal writes nothing");
}

/// A `reconcile` failure needs a finished entry before anything else is
/// asked of it: ahead of the iteration with its entry still live, it is
/// answered as it was before issue #234.
#[tokio::test]
async fn a_reconcile_failure_ahead_of_a_live_entry_answers_not_terminal_first() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-live-reconcile");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(waiting, 0);
    assert_eq!(entry(&inbox, &gen1_id).status(), OutboxStatus::Pending);

    let error = bridge
        .accept_and_apply_effect_failed(
            &plan,
            dropped,
            failed(
                &bridge,
                &plan,
                &run_id,
                "cmd-ahead-reconcile",
                &gen1_id,
                "effect-outcome-unknown",
                AgentGraphEffectFailureDisposition::Reconcile,
            ),
            &mut inbox,
        )
        .await
        .expect_err("a reconcile on a live entry is refused");
    assert_eq!(error.code(), "graph-effect-not-terminal", "{error:?}");
}

/// Reachable on this build: iteration 0's re-offered completion arrives
/// again while iteration 1 runs on generation 0. Its generation is higher,
/// but it is not the active iteration's, so it is still a no-op.
#[tokio::test]
async fn a_late_duplicate_of_an_earlier_iterations_re_offered_effect_stays_a_no_op() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-late-re-offer");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let done = bridge
        .accept_and_apply_effect_completed(
            &plan,
            waiting,
            completed(&bridge, &plan, &run_id, "cmd-gen1", &gen1_id, "out-0"),
            &mut inbox,
        )
        .await
        .expect("generation 1 completes iteration 0")
        .transition
        .state;
    assert_eq!(
        done.loop_instances[0].status,
        AgentGraphNodeStatus::Completed
    );
    let next = schedule(
        &bridge,
        &plan,
        start_iteration(&plan, done, 1),
        request(&run_id, at(1, 10)),
        &mut inbox,
    )
    .await
    .expect("iteration 1 schedules")
    .transition
    .state;
    assert_eq!(next.loop_instances[1].effect_generation, 0);

    let outcome = bridge
        .accept_and_apply_effect_completed(
            &plan,
            next.clone(),
            completed(&bridge, &plan, &run_id, "cmd-gen1-late", &gen1_id, "late"),
            &mut inbox,
        )
        .await
        .expect("a late duplicate of an earlier iteration is a no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());
    assert_eq!(outcome.transition.state, next);
}

/// A command sent with a plan the state was not built from is answered as
/// before issue #234, by the plan check after acceptance.
#[tokio::test]
async fn a_dropped_generation_under_another_plan_answers_the_plan_mismatch() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-other-plan");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(waiting, 0);
    let mut other = plan.clone();
    other.plan_fingerprint = AgentCompiledPlanFingerprint::new("sha256:other");

    let error = bridge
        .accept_and_apply_effect_completed(
            &other,
            dropped,
            completed(&bridge, &other, &run_id, "cmd-other-plan", &gen1_id, "late"),
            &mut inbox,
        )
        .await
        .expect_err("another plan is refused");
    assert_eq!(error.code(), "graph-plan-state-mismatch", "{error:?}");
}

/// The same with a plan that keeps the state's fingerprint and differs only
/// in its id: the effect id the check mints still matches the command's, so
/// only the plan check stands between it and a refusal answered first.
#[tokio::test]
async fn a_dropped_generation_under_another_plan_id_answers_the_plan_mismatch() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-other-plan-id");
    let mut inbox = recovered_inbox(&run_id).await;
    let (_, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(waiting, 0);
    let mut other = plan.clone();
    other.plan_id = AgentCompiledPlanId::new("plan-iterator-body-other");
    assert_eq!(other.plan_fingerprint, plan.plan_fingerprint);

    let error = bridge
        .accept_and_apply_effect_completed(
            &other,
            dropped,
            completed(
                &bridge,
                &other,
                &run_id,
                "cmd-other-plan-id",
                &gen1_id,
                "late",
            ),
            &mut inbox,
        )
        .await
        .expect_err("another plan is refused");
    assert_eq!(error.code(), "graph-plan-state-mismatch", "{error:?}");
}

/// Scope: a plain effect node whose node generation an older build dropped
/// keeps today's no-op for the re-offered generation's completion.
#[tokio::test]
async fn a_plain_node_with_a_dropped_generation_keeps_todays_no_op() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = sibling_plan();
    let run_id = AgentRunId::new("run-plain-dropped-complete");
    let mut inbox = recovered_inbox(&run_id).await;
    let (gen0_id, resumed) = plain_resumed(&bridge, &plan, &run_id, &mut inbox).await;
    let scheduled = schedule(
        &bridge,
        &plan,
        resumed,
        request_for(&run_id, "sibling", 300),
        &mut inbox,
    )
    .await
    .expect("the sibling's generation 1 schedules");
    let gen1_id = scheduled.effect.effect_id.clone();
    assert_eq!(gen1_id.as_str(), format!("{};gen=1", gen0_id.as_str()));
    let dropped = drop_node_generation(scheduled.transition.state, "sibling");

    let outcome = bridge
        .accept_and_apply_effect_completed(
            &plan,
            dropped.clone(),
            completed(&bridge, &plan, &run_id, "cmd-plain-late", &gen1_id, "late"),
            &mut inbox,
        )
        .await
        .expect("a plain node keeps today's no-op");
    assert!(outcome.transition.changed_node_ids.is_empty());
    assert_eq!(outcome.transition.state, dropped);
}

/// After the resume, and before the re-schedule, the drop puts the iteration
/// back on generation 0: the schedule would mint the generation-0 id, which
/// the node already lists on an `Exhausted` entry. It is refused before the
/// outbox write.
#[tokio::test]
async fn a_schedule_onto_a_dropped_generation_is_refused_and_writes_nothing() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-schedule");
    let mut inbox = recovered_inbox(&run_id).await;
    let (gen0_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            parked,
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-not-executed-0",
                &gen0_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            &mut inbox,
        )
        .await
        .expect("not-executed resumes iteration 0")
        .transition
        .state;
    let dropped = drop_iteration_generation(resumed, 0);

    let before = revision(&inbox);
    let error = schedule(&bridge, &plan, dropped, request(&run_id, 300), &mut inbox)
        .await
        .expect_err("a schedule onto a listed id is refused");
    assert_already_scheduled(&error, &gen0_id);
    assert_eq!(revision(&inbox), before, "the refusal writes nothing");
}

/// The same schedule once retention has removed the generation-0 entry and
/// its dedupe key (`WorkflowState::compact` removes an `Exhausted` entry):
/// the outbox would take the id as new and run the generation-0 call again.
/// The refusal comes before the outbox write, so no entry is written. An
/// inbox that never held the entry stands for that outbox.
#[tokio::test]
async fn a_schedule_onto_a_dropped_generation_writes_no_entry_once_its_entry_is_gone() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-compacted");
    let mut inbox = recovered_inbox(&run_id).await;
    let (gen0_id, parked) = park_iteration(
        &bridge,
        &plan,
        &run_id,
        &mut inbox,
        running(&plan, &["iterate"]),
        0,
    )
    .await;
    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            parked,
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-not-executed-0",
                &gen0_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            &mut inbox,
        )
        .await
        .expect("not-executed resumes iteration 0")
        .transition
        .state;
    let dropped = drop_iteration_generation(resumed, 0);
    let mut compacted = recovered_inbox(&run_id).await;

    let before = revision(&compacted);
    let error = schedule(
        &bridge,
        &plan,
        dropped,
        request(&run_id, 300),
        &mut compacted,
    )
    .await
    .expect_err("a schedule onto a listed id is refused");
    assert_already_scheduled(&error, &gen0_id);
    assert_eq!(revision(&compacted), before, "the refusal writes nothing");
    assert!(
        compacted
            .inner()
            .state()
            .expect("the inbox is recovered")
            .outbox_entry(&message_id(&gen0_id))
            .is_none(),
        "no generation-0 entry is written again"
    );
}

/// The drop while generation 1 is parked: a decision naming the id the
/// dropped state expects (generation 0's) applies and re-offers generation
/// 1, whose id the node already lists, so its schedule is refused.
#[tokio::test]
async fn a_decision_on_the_dropped_state_applies_and_its_re_schedule_is_refused() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-dropped-re-decided");
    let mut inbox = recovered_inbox(&run_id).await;
    let (gen0_id, gen1_id, waiting) = reoffered(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_iteration_generation(
        park_on(&bridge, &plan, &run_id, &mut inbox, waiting, &gen1_id).await,
        0,
    );
    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            dropped,
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-not-executed-dropped",
                &gen0_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            &mut inbox,
        )
        .await
        .expect("a decision naming the dropped state's own id applies")
        .transition
        .state;
    assert_eq!(
        node_state(&resumed, "iterate").status,
        AgentGraphNodeStatus::Running
    );
    assert_eq!(resumed.loop_instances[0].effect_generation, 1);

    let before = revision(&inbox);
    let error = schedule(&bridge, &plan, resumed, request(&run_id, 400), &mut inbox)
        .await
        .expect_err("a schedule onto a listed id is refused");
    assert_already_scheduled(&error, &gen1_id);
    assert_eq!(revision(&inbox), before, "the refusal writes nothing");
}

/// Scope: a plain effect node whose node generation an older build dropped
/// keeps today's schedule, a duplicate of its generation-0 entry it waits on.
#[tokio::test]
async fn a_plain_node_with_a_dropped_generation_keeps_todays_wait() {
    let bridge = AgentGraphEffectBridge::new();
    let plan = sibling_plan();
    let run_id = AgentRunId::new("run-plain-dropped-schedule");
    let mut inbox = recovered_inbox(&run_id).await;
    let (gen0_id, resumed) = plain_resumed(&bridge, &plan, &run_id, &mut inbox).await;
    let dropped = drop_node_generation(resumed, "sibling");

    let outcome = schedule(
        &bridge,
        &plan,
        dropped,
        request_for(&run_id, "sibling", 300),
        &mut inbox,
    )
    .await
    .expect("a plain node keeps today's schedule");
    assert!(outcome.acceptance.is_duplicate());
    assert_eq!(outcome.effect.effect_id, gen0_id);
    let node = node_state(&outcome.transition.state, "sibling");
    assert_eq!(node.status, AgentGraphNodeStatus::Waiting);
    assert_eq!(node.scheduled_effect_ids, vec![gen0_id]);
}

/// The refusal reaches a caller that schedules through the run core.
#[tokio::test]
async fn the_core_surfaces_a_schedule_onto_a_dropped_generation() {
    let plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    let run_id = AgentRunId::new("run-iterator-core-dropped");
    let mut core = core_with_iterator_started(&run_id, &plan).await;
    let gen0_id = core_schedule_iteration(&mut core, &plan, &run_id, 0).await;
    core_park(&mut core, &plan, &run_id, &gen0_id).await;

    let bridge = AgentGraphEffectBridge::new();
    core.refresh_if_stale().await.expect("the core is fresh");
    let parts = core.parts_mut();
    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            &plan,
            graph_of(parts.runner),
            decided(
                &bridge,
                &plan,
                &run_id,
                "cmd-core-not-executed",
                &gen0_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            &mut *parts.inbox,
        )
        .await
        .expect("not-executed resumes iteration 0")
        .transition
        .state;
    persist(&mut core, resumed, 460).await;
    let dropped = drop_iteration_generation(graph_of(core.parts_mut().runner), 0);
    persist(&mut core, dropped, 470).await;

    let error = core
        .schedule_graph_node_effect(&plan, request(&run_id, 480))
        .await
        .expect_err("the core refuses a schedule onto a listed id");
    assert_eq!(error.code(), "effect-already-scheduled", "{error:?}");
}

/// `error` refuses the schedule of `effect_id` for iteration 0 of `iterate`.
fn assert_already_scheduled(error: &AgentGraphEffectBridgeError, effect_id: &AgentEffectId) {
    assert_eq!(error.code(), "effect-already-scheduled", "{error:?}");
    assert!(
        matches!(
            error,
            AgentGraphEffectBridgeError::EffectAlreadyScheduled {
                node_id: refused_node,
                effect_id: refused,
                iteration_index: 0,
            } if *refused_node == node_id("iterate") && refused == effect_id
        ),
        "{error:?}"
    );
}

/// `error` refuses `effect_id`, generation 1 of iteration 0 of `iterate`,
/// which the state holds on generation 0.
fn assert_ahead(error: &AgentGraphEffectBridgeError, effect_id: &AgentEffectId) {
    assert_eq!(error.code(), "effect-generation-ahead", "{error:?}");
    assert!(
        matches!(
            error,
            AgentGraphEffectBridgeError::EffectGenerationAhead {
                node_id: refused_node,
                effect_id: refused,
                iteration_index: 0,
                generation: 1,
                current: 0,
            } if *refused_node == node_id("iterate") && refused == effect_id
        ),
        "{error:?}"
    );
}

fn revision(inbox: &TestInbox) -> Revision {
    inbox.inner().revision().expect("the inbox is recovered")
}

/// `state` with iteration `index` of `iterate` back on generation 0, as the
/// re-encode of a build that does not know the field leaves it.
fn drop_iteration_generation(mut state: AgentGraphRunState, index: u32) -> AgentGraphRunState {
    let iteration = state
        .loop_instances
        .iter_mut()
        .find(|instance| {
            instance.node_id == node_id("iterate") && instance.iteration_index == index
        })
        .expect("the iteration exists");
    assert_ne!(
        iteration.effect_generation, 0,
        "the fixture drops a re-offered generation"
    );
    iteration.effect_generation = 0;
    state
}

/// `state` with `node`'s own generation back on 0, as the re-encode of a
/// build from before issue #110 leaves it.
fn drop_node_generation(mut state: AgentGraphRunState, node: &str) -> AgentGraphRunState {
    let node_state = state
        .node_states
        .get_mut(&node_id(node))
        .expect("the node exists");
    assert_ne!(
        node_state.effect_generation, 0,
        "the fixture drops a re-offered generation"
    );
    node_state.effect_generation = 0;
    state
}

/// Parks iteration 0, re-offers it (`not-executed`) and schedules its
/// generation 1: the generation-0 id, the generation-1 id, and the state
/// waiting on generation 1, nothing dropped.
async fn reoffered(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    inbox: &mut TestInbox,
) -> (AgentEffectId, AgentEffectId, AgentGraphRunState) {
    let (gen0_id, parked) =
        park_iteration(bridge, plan, run_id, inbox, running(plan, &["iterate"]), 0).await;
    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            plan,
            parked,
            decided(
                bridge,
                plan,
                run_id,
                "cmd-not-executed-0",
                &gen0_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            inbox,
        )
        .await
        .expect("not-executed resumes iteration 0")
        .transition
        .state;
    let scheduled = schedule(bridge, plan, resumed, request(run_id, 300), inbox)
        .await
        .expect("generation 1 schedules");
    let gen1_id = scheduled.effect.effect_id.clone();
    assert_eq!(gen1_id.as_str(), format!("{};gen=1", gen0_id.as_str()));
    (gen0_id, gen1_id, scheduled.transition.state)
}

/// Exhausts `effect_id`'s entry and parks the node on it with a `reconcile`
/// failure: the parked state.
async fn park_on(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    inbox: &mut TestInbox,
    state: AgentGraphRunState,
    effect_id: &AgentEffectId,
) -> AgentGraphRunState {
    exhaust(inbox, effect_id).await;
    bridge
        .accept_and_apply_effect_failed(
            plan,
            state,
            failed(
                bridge,
                plan,
                run_id,
                &format!("cmd-reconcile:{}", effect_id.as_str()),
                effect_id,
                "effect-outcome-unknown",
                AgentGraphEffectFailureDisposition::Reconcile,
            ),
            inbox,
        )
        .await
        .expect("the reconcile parks the node")
        .transition
        .state
}

/// On `sibling_plan()`: schedules the plain `sibling` node, parks it and
/// re-offers it (`not-executed`): its generation-0 id, and the state with
/// the node running on generation 1.
async fn plain_resumed(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    inbox: &mut TestInbox,
) -> (AgentEffectId, AgentGraphRunState) {
    let scheduled = schedule(
        bridge,
        plan,
        running(plan, &["iterate", "sibling"]),
        request_for(run_id, "sibling", 200),
        inbox,
    )
    .await
    .expect("the sibling schedules");
    let gen0_id = scheduled.effect.effect_id.clone();
    let parked = park_on(
        bridge,
        plan,
        run_id,
        inbox,
        scheduled.transition.state,
        &gen0_id,
    )
    .await;
    let resumed = bridge
        .accept_and_apply_reconciliation_decision(
            plan,
            parked,
            decided(
                bridge,
                plan,
                run_id,
                "cmd-plain-not-executed",
                &gen0_id,
                AgentGraphReconciliationDecision::NotExecuted,
            ),
            inbox,
        )
        .await
        .expect("not-executed resumes the sibling")
        .transition
        .state;
    let node = node_state(&resumed, "sibling");
    assert_eq!(node.status, AgentGraphNodeStatus::Running);
    assert_eq!(node.effect_generation, 1);
    (gen0_id, resumed)
}

// ---- fixtures ----

fn node_id(id: &str) -> AgentCompiledNodeId {
    AgentCompiledNodeId::new(id)
}

const fn ts(millis: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(millis)
}

/// The millisecond `offset` into iteration `index`'s slot.
const fn at(index: u32, offset: u64) -> u64 {
    200 + 100 * index as u64 + offset
}

fn artifact(id: &str) -> ArtifactRef {
    ArtifactRef {
        artifact_id: id.to_string(),
        kind: ArtifactKind::ToolOutput,
        uri: format!("memory://iterator-body/{id}"),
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

/// `output` keyed by the iterator's one output port, `item`.
fn item_output(id: &str) -> BTreeMap<AgentCompiledPortId, ArtifactRef> {
    BTreeMap::from([(AgentCompiledPortId::new("item"), artifact(id))])
}

fn node_state<'a>(state: &'a AgentGraphRunState, id: &str) -> &'a AgentGraphNodeState {
    state
        .node_states
        .get(&node_id(id))
        .expect("the node state exists")
}

fn attribute<'a>(effect: &'a rakka_agent_workflow::AgentEffect, key: &str) -> &'a str {
    effect
        .target
        .attributes
        .get(key)
        .map_or("<absent>", String::as_str)
}

fn plan_shell(id: &str) -> AgentCompiledExecutionPlan {
    let mut plan = AgentCompiledExecutionPlan::new(
        AgentCompiledPlanId::new(id),
        AgentWorkflowId::new(WORKFLOW),
        "iterator-body",
        WorkflowDefinitionVersion::new("v1"),
        CURRENT_AGENT_COMPILED_PLAN_SCHEMA_VERSION,
        AgentCompiledPlanFingerprint::new(format!("sha256:{id}")),
    )
    .entry_node("input");
    plan.compatibility = AgentCompiledPlanCompatibility::new()
        .min_runtime_version("0.1.0")
        .required_capability("compiled-graph-v1")
        .required_capability(COMPILED_GRAPH_ITERATOR_BODY_CAPABILITY);
    plan
}

fn input_node() -> AgentCompiledPlanNode {
    AgentCompiledPlanNode::new("input", AgentCompiledNodeKind::Input).output_port(
        AgentCompiledPlanPort::new("payload", AgentCompiledPortDirection::Output, "items"),
    )
}

/// `iterate`, an iterator reading `items` and writing `item`, with `policy`.
fn iterator_node(policy: AgentCompiledIteratorPolicy) -> AgentCompiledPlanNode {
    AgentCompiledPlanNode::new("iterate", AgentCompiledNodeKind::Iterator)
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
        .iterator_policy(policy)
}

/// `iterate` with an effect body of `kind`, its target declaring no target
/// class, so the bridge's default applies.
fn body_iterator_node(kind: AgentCompiledNodeKind, max_iterations: u32) -> AgentCompiledPlanNode {
    let target = if kind == AgentCompiledNodeKind::ChildWorkflowCommand {
        AgentCompiledNodeTarget::new("workflow", "enrich.item")
    } else {
        AgentCompiledNodeTarget::new("tool", "search.items")
    };
    iterator_node(AgentCompiledIteratorPolicy::new(max_iterations).body(kind)).target(target)
}

fn input_edge(target: &str, port: &str) -> AgentCompiledPlanEdge {
    AgentCompiledPlanEdge::new(
        format!("edge-input-{target}"),
        "input",
        "payload",
        target,
        port,
    )
}

/// `input → iterate (a body of kind) → terminal`.
fn body_plan(kind: AgentCompiledNodeKind, max_iterations: u32) -> AgentCompiledExecutionPlan {
    let terminal =
        AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal).input_port(
            AgentCompiledPlanPort::new("result", AgentCompiledPortDirection::Input, "item"),
        );
    plan_shell(&format!("plan-iterator-body-{}", kind.as_label()))
        .node(input_node())
        .node(body_iterator_node(kind, max_iterations))
        .node(terminal)
        .edge(input_edge("iterate", "items"))
        .edge(AgentCompiledPlanEdge::new(
            "edge-iterate-terminal",
            "iterate",
            "item",
            "terminal",
            "result",
        ))
}

/// [`body_plan`]'s shape for an iterator without a body.
fn body_less_plan() -> AgentCompiledExecutionPlan {
    let mut plan = body_plan(AgentCompiledNodeKind::ToolCall, 3);
    plan.plan_id = AgentCompiledPlanId::new("plan-iterator-no-body");
    plan.plan_fingerprint = AgentCompiledPlanFingerprint::new("sha256:plan-iterator-no-body");
    plan.nodes[1] = iterator_node(AgentCompiledIteratorPolicy::new(3));
    plan
}

/// `input → iterate (a tool body)` and `input → sibling (a tool call)`, both
/// into `terminal`.
fn sibling_plan() -> AgentCompiledExecutionPlan {
    let sibling = AgentCompiledPlanNode::new("sibling", AgentCompiledNodeKind::ToolCall)
        .input_port(AgentCompiledPlanPort::new(
            "payload",
            AgentCompiledPortDirection::Input,
            "items",
        ))
        .output_port(AgentCompiledPlanPort::new(
            "result",
            AgentCompiledPortDirection::Output,
            "sibling-result",
        ))
        .target(
            AgentCompiledNodeTarget::new("tool", "payments.charge")
                .address("tool://payments.charge")
                .attribute("target_class", "payments"),
        );
    let terminal = AgentCompiledPlanNode::new("terminal", AgentCompiledNodeKind::Terminal)
        .input_port(AgentCompiledPlanPort::new(
            "left",
            AgentCompiledPortDirection::Input,
            "item",
        ))
        .input_port(AgentCompiledPlanPort::new(
            "right",
            AgentCompiledPortDirection::Input,
            "sibling-result",
        ));
    plan_shell("plan-iterator-body-sibling")
        .node(input_node())
        .node(body_iterator_node(AgentCompiledNodeKind::ToolCall, 3))
        .node(sibling)
        .node(terminal)
        .edge(input_edge("iterate", "items"))
        .edge(input_edge("sibling", "payload"))
        .edge(AgentCompiledPlanEdge::new(
            "edge-iterate-terminal",
            "iterate",
            "item",
            "terminal",
            "left",
        ))
        .edge(AgentCompiledPlanEdge::new(
            "edge-sibling-terminal",
            "sibling",
            "result",
            "terminal",
            "right",
        ))
}

/// The plan's `input` completed and each of `started` running.
fn running(plan: &AgentCompiledExecutionPlan, started: &[&str]) -> AgentGraphRunState {
    let scheduler = AgentGraphScheduler::new();
    let mut state = scheduler
        .initialize_state(plan, ts(100))
        .expect("the graph initializes");
    state = scheduler
        .mark_ready_nodes_runnable(plan, state, ts(110))
        .expect("input is runnable")
        .state;
    state = scheduler
        .start_node(plan, state, "input", ts(120))
        .expect("input starts")
        .state;
    state = scheduler
        .complete_node(plan, state, "input", ts(130))
        .expect("input completes")
        .state;
    state = scheduler
        .mark_ready_nodes_runnable(plan, state, ts(140))
        .expect("the next nodes are runnable")
        .state;
    for (offset, id) in (0u64..).zip(started) {
        state = scheduler
            .start_node(plan, state, *id, ts(150 + offset))
            .expect("the node starts")
            .state;
    }
    state
}

/// Starts iteration `index` with its item `item-<index>`.
fn start_iteration(
    plan: &AgentCompiledExecutionPlan,
    state: AgentGraphRunState,
    index: u32,
) -> AgentGraphRunState {
    AgentGraphScheduler::new()
        .start_iterator_iteration_with_item(
            plan,
            state,
            "iterate",
            Some(artifact(&format!("item-{index}"))),
            ts(at(index, 0)),
        )
        .unwrap_or_else(|error| panic!("iteration {index} starts: {error:?}"))
        .state
}

async fn recovered_inbox(run_id: &AgentRunId) -> TestInbox {
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let mut inbox = AgentRunInbox::with_clock(run_id.clone(), TestStore::new(), clock);
    inbox.recover().await.expect("the inbox recovers");
    inbox
}

/// A schedule request for `iterate`, naming no loop instance.
fn request(run_id: &AgentRunId, created_at: u64) -> AgentGraphEffectScheduleRequest {
    request_for(run_id, "iterate", created_at)
}

fn request_for(
    run_id: &AgentRunId,
    node: &str,
    created_at: u64,
) -> AgentGraphEffectScheduleRequest {
    AgentGraphEffectScheduleRequest::new(
        run_id.clone(),
        node,
        ts(created_at),
        AgentCausationId::new("cause:iterate"),
        AgentCorrelationId::new("correlation:iterator-body"),
    )
    .timeout_ms(2_000)
}

async fn schedule(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    state: AgentGraphRunState,
    request: AgentGraphEffectScheduleRequest,
    inbox: &mut TestInbox,
) -> Result<AgentGraphEffectScheduleOutcome, rakka_agent_workflow::AgentGraphEffectBridgeError> {
    bridge
        .schedule_node_effect(plan, state, request, inbox)
        .await
}

fn metadata(
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    command_id: &str,
) -> AgentCommandMetadata {
    let durability = AgentDurabilityMetadata::new(
        AgentDeduplicationKey::new(format!("dedupe-{command_id}")),
        AgentCausationId::new(format!("cause-{command_id}")),
        AgentCorrelationId::new("correlation:iterator-body"),
    );
    AgentCommandMetadata::new(
        plan.workflow_id.clone(),
        run_id.clone(),
        AgentCommandId::new(command_id),
        durability,
        AgentTenantId::new("tenant-a"),
        ts(500),
    )
    .expect("the command metadata validates")
}

fn completed(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    command_id: &str,
    effect_id: &AgentEffectId,
    result: &str,
) -> AgentCommand {
    bridge
        .effect_completed_command(
            metadata(plan, run_id, command_id),
            effect_id.clone(),
            Some(artifact(result)),
        )
        .expect("the completion command builds")
}

fn failed(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    command_id: &str,
    effect_id: &AgentEffectId,
    error_code: &str,
    disposition: AgentGraphEffectFailureDisposition,
) -> AgentCommand {
    bridge
        .effect_failed_command(
            metadata(plan, run_id, command_id),
            effect_id.clone(),
            error_code,
            disposition,
        )
        .expect("the failure command builds")
}

fn decided(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    command_id: &str,
    effect_id: &AgentEffectId,
    decision: AgentGraphReconciliationDecision,
) -> AgentCommand {
    bridge
        .reconciliation_decision_command(
            metadata(plan, run_id, command_id),
            effect_id.clone(),
            decision,
        )
        .expect("the decision command builds")
}

/// Starts iteration `index`, schedules its effect and completes it with
/// `out-<index>`: its effect id, and the state with the node running again.
async fn run_iteration(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    inbox: &mut TestInbox,
    state: AgentGraphRunState,
    index: u32,
) -> (AgentEffectId, AgentGraphRunState) {
    let scheduled = schedule(
        bridge,
        plan,
        start_iteration(plan, state, index),
        request(run_id, at(index, 10)),
        inbox,
    )
    .await
    .unwrap_or_else(|error| panic!("iteration {index} schedules: {error:?}"));
    let effect_id = scheduled.effect.effect_id.clone();
    let outcome = bridge
        .accept_and_apply_effect_completed(
            plan,
            scheduled.transition.state,
            completed(
                bridge,
                plan,
                run_id,
                &format!("cmd-complete-{index}"),
                &effect_id,
                &format!("out-{index}"),
            ),
            inbox,
        )
        .await
        .unwrap_or_else(|error| panic!("iteration {index} completes: {error:?}"));
    (effect_id, outcome.transition.state)
}

fn message_id(effect_id: &AgentEffectId) -> OutboxMessageId {
    OutboxMessageId::new(effect_id.as_str())
}

fn entry(inbox: &TestInbox, effect_id: &AgentEffectId) -> OutboxEntry {
    inbox
        .inner()
        .state()
        .expect("the inbox is recovered")
        .outbox_entry(&message_id(effect_id))
        .expect("the outbox entry exists")
        .clone()
}

async fn exhaust(inbox: &mut TestInbox, effect_id: &AgentEffectId) {
    inbox
        .inner_mut()
        .record_outbox_exhausted(&message_id(effect_id), "effect-outcome-unknown")
        .await
        .expect("the entry exhausts");
}

/// Starts iteration `index`, schedules its effect, exhausts its entry and
/// parks the node with the cause `effect-outcome-unknown`.
async fn park_iteration(
    bridge: &AgentGraphEffectBridge,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    inbox: &mut TestInbox,
    state: AgentGraphRunState,
    index: u32,
) -> (AgentEffectId, AgentGraphRunState) {
    let scheduled = schedule(
        bridge,
        plan,
        start_iteration(plan, state, index),
        request(run_id, at(index, 10)),
        inbox,
    )
    .await
    .expect("the iteration schedules");
    let effect_id = scheduled.effect.effect_id.clone();
    exhaust(inbox, &effect_id).await;
    let outcome = bridge
        .accept_and_apply_effect_failed(
            plan,
            scheduled.transition.state,
            failed(
                bridge,
                plan,
                run_id,
                &format!("cmd-reconcile-{index}"),
                &effect_id,
                "effect-outcome-unknown",
                AgentGraphEffectFailureDisposition::Reconcile,
            ),
            inbox,
        )
        .await
        .expect("the reconcile parks the node");
    let node = node_state(&outcome.transition.state, "iterate");
    assert_eq!(node.wait_reason, Some(AgentGraphWaitReason::Reconciliation));
    (effect_id, outcome.transition.state)
}

/// The outbox effects the state's nodes do not list, as recovery reads them.
fn unlisted_effects(
    inbox: &TestInbox,
    state: &AgentGraphRunState,
) -> Vec<rakka_agent_workflow::AgentEffect> {
    let listed: BTreeSet<&str> = state
        .node_states
        .values()
        .flat_map(|node| node.scheduled_effect_ids.iter().map(AgentEffectId::as_str))
        .collect();
    inbox
        .outbox_effects(|entry| !listed.contains(entry.message_id().as_str()))
        .expect("the outbox reads")
        .effects
        .into_iter()
        .map(|due| due.effect)
        .collect()
}

fn settled_pairs(
    outcome: &rakka_agent_workflow::AgentGraphEffectCommandOutcome,
) -> Vec<(AgentEffectId, AgentOutboxSettlement)> {
    outcome
        .settled_entries
        .iter()
        .map(|settled| (settled.effect_id.clone(), settled.settlement))
        .collect()
}

// ---- run core fixtures ----

/// An outbox dispatcher that answers success for every entry.
struct SucceedingDispatcher;

impl OutboxDispatcher for SucceedingDispatcher {
    fn dispatch<'a>(&'a mut self, _entry: &'a OutboxEntry) -> OutboxDispatchFuture<'a> {
        Box::pin(async { OutboxDispatchResult::Success })
    }
}

fn workflow() -> AgentWorkflow {
    AgentWorkflow {
        workflow_id: AgentWorkflowId::new(WORKFLOW),
        workflow_type: "iterator-body".to_string(),
        definition_version: WorkflowDefinitionVersion::new("v1"),
        state_schema_version: StateSchemaVersion::new(1),
        display_name: None,
        status_labels: Vec::new(),
        command_types: Vec::new(),
        steps: vec![AgentStep {
            step_id: AgentStepId::new("plan"),
            kind: AgentStepKind::Planner,
            display_name: None,
            next_step_ids: Vec::new(),
            timeout_ms: Some(1_000),
            config_ref: None,
            observability_labels: BTreeMap::new(),
        }],
        payload_types: Vec::new(),
        retry_policy_ref: None,
        timeout_policy_ref: None,
        approval_policy_ref: None,
        observability_labels: BTreeMap::new(),
    }
}

fn accepted_run_state(run_id: &AgentRunId) -> AgentRunState {
    let workflow = workflow();
    AgentRunState {
        run_id: run_id.clone(),
        workflow_id: workflow.workflow_id,
        tenant: Some(AgentTenantId::new("tenant-a")),
        definition_version: workflow.definition_version,
        state_schema_version: workflow.state_schema_version,
        graph_state: None,
        status: AgentRunStatus::Accepted,
        current_step_id: None,
        current_attempt: 0,
        inputs_ref: None,
        state_payload: AgentStatePayload::Empty,
        checkpoints: Vec::new(),
        pending_effects: Vec::new(),
        pending_human_checkpoint: None,
        cancellation: None,
        created_at: ts(100),
        updated_at: ts(100),
        completed_at: None,
    }
}

/// A recovered core over `plan`, its `input` completed and `iterate` started.
async fn core_with_iterator_started(
    run_id: &AgentRunId,
    plan: &AgentCompiledExecutionPlan,
) -> TestCore {
    let mut core = AgentRunCore::with_clock(
        workflow(),
        run_id.clone(),
        TestRunStore::new(),
        TestStore::new(),
        ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100)),
    );
    core.recover().await.expect("the core recovers");
    core.start_graph(accepted_run_state(run_id), plan, ts(100))
        .await
        .expect("the graph starts");
    core.mark_graph_ready(plan, ts(110))
        .await
        .expect("input is ready");
    core.start_graph_node(plan, node_id("input"), ts(120))
        .await
        .expect("input starts");
    core.complete_graph_node(plan, node_id("input"), ts(130))
        .await
        .expect("input completes");
    core.mark_graph_ready(plan, ts(140))
        .await
        .expect("the iterator is ready");
    core.start_graph_node(plan, node_id("iterate"), ts(150))
        .await
        .expect("the iterator starts");
    core
}

fn graph_of(runner: &AgentStepRunner<TestRunStore>) -> AgentGraphRunState {
    runner
        .state()
        .expect("the runner reads")
        .and_then(|state| state.graph_state.clone())
        .expect("the run has graph state")
}

/// Persists `state` as the run's graph, a write the owner composes.
async fn persist(core: &mut TestCore, state: AgentGraphRunState, now: u64) {
    core.refresh_if_stale().await.expect("the core is fresh");
    core.parts_mut()
        .runner
        .update_graph_state(state, ts(now))
        .await
        .expect("the graph persists");
}

/// Starts iteration `index` (a composed write) and schedules its effect
/// through the core; answers the effect id.
async fn core_schedule_iteration(
    core: &mut TestCore,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    index: u32,
) -> AgentEffectId {
    core.refresh_if_stale().await.expect("the core is fresh");
    let started = start_iteration(plan, graph_of(core.parts_mut().runner), index);
    persist(core, started, at(index, 0)).await;
    core.schedule_graph_node_effect(plan, request(run_id, at(index, 10)))
        .await
        .expect("the iteration's effect schedules")
        .effect_outcome
        .effect
        .effect_id
}

/// Sends every due entry, successfully.
async fn dispatch_all(core: &mut TestCore) {
    core.parts_mut()
        .inbox
        .inner_mut()
        .dispatch_due_outbox(&mut SucceedingDispatcher)
        .await
        .expect("the dispatch pass runs");
}

/// Applies `effect_id`'s completion and persists the graph.
///
/// The command id (and so its dedupe key) is derived from the effect id, so
/// each effect's completion is accepted as a new command.
async fn core_apply_completion(
    core: &mut TestCore,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    effect_id: &AgentEffectId,
) {
    let bridge = AgentGraphEffectBridge::new();
    core.refresh_if_stale().await.expect("the core is fresh");
    let parts = core.parts_mut();
    let command_id = format!("cmd-core-complete:{}", effect_id.as_str());
    let outcome = bridge
        .accept_and_apply_effect_completed(
            plan,
            graph_of(parts.runner),
            completed(&bridge, plan, run_id, &command_id, effect_id, "out"),
            &mut *parts.inbox,
        )
        .await
        .expect("the completion applies");
    assert!(
        outcome.acceptance.is_accepted(),
        "the completion of {} is a new command, not a duplicate",
        effect_id.as_str()
    );
    let state = outcome.transition.state;
    parts
        .runner
        .update_graph_state(state, ts(450))
        .await
        .expect("the graph persists");
}

/// Exhausts `effect_id`'s entry, parks the node on it and persists the graph.
async fn core_park(
    core: &mut TestCore,
    plan: &AgentCompiledExecutionPlan,
    run_id: &AgentRunId,
    effect_id: &AgentEffectId,
) {
    let bridge = AgentGraphEffectBridge::new();
    core.refresh_if_stale().await.expect("the core is fresh");
    let parts = core.parts_mut();
    exhaust(&mut *parts.inbox, effect_id).await;
    let state = bridge
        .accept_and_apply_effect_failed(
            plan,
            graph_of(parts.runner),
            failed(
                &bridge,
                plan,
                run_id,
                "cmd-core-reconcile",
                effect_id,
                "effect-outcome-unknown",
                AgentGraphEffectFailureDisposition::Reconcile,
            ),
            &mut *parts.inbox,
        )
        .await
        .expect("the reconcile parks the node")
        .transition
        .state;
    parts
        .runner
        .update_graph_state(state, ts(450))
        .await
        .expect("the graph persists");
}

async fn request_cancellation(core: &mut TestCore) {
    core.request_cancellation("operator-cancel".to_string(), None, ts(550))
        .await
        .expect("cancellation is requested");
}
