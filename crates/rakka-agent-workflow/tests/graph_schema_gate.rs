//! Every runner write refuses a graph state stamped newer than this build
//! reads (issue #233).
//!
//! A build that re-encodes a graph state from a newer schema drops the fields
//! it does not know and keeps the newer stamp, so the loss is silent. Each
//! test stages a run carrying a graph state, restamps the stored graph state
//! directly in the store (no runner write can produce a newer stamp), and
//! calls one runner write.

use std::collections::BTreeMap;

use rakka_agent_workflow::{
    agent_run_persistence_id, AgentCompiledPlanFingerprint, AgentCompiledPlanId,
    AgentGraphRunState, AgentGraphStateSchemaVersion, AgentGraphTerminalStatus,
    AgentPayloadDescriptor, AgentRunEngineError, AgentRunEngineResult, AgentRunId, AgentRunState,
    AgentRunStatus, AgentRunTransition, AgentRunWaitReason, AgentStatePayload, AgentStep,
    AgentStepId, AgentStepKind, AgentStepRunner, AgentStepSuccess, AgentTenantId,
    AgentTimestampMillis, AgentWorkflow, AgentWorkflowId, HumanCheckpoint, HumanCheckpointId,
    HumanCheckpointStatus, HumanDecisionOption, StateSchemaVersion, WorkflowDefinitionVersion,
    CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION, INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION,
};
use rakka_persistence::{DurableError, DurableStateStore, InMemoryDurableStateStore, StateRecord};

type TestStore = InMemoryDurableStateStore<AgentRunState>;

const GATE_CHECKPOINT: &str = "checkpoint-gate";
const NOW: AgentTimestampMillis = ts(500);

// --- The fifteen transitions that write through `persist_transition` ---

#[tokio::test]
async fn begin_step_is_gated() {
    assert_gated("begin-step", Stage::Accepted, async |runner| {
        runner.begin_step(NOW).await
    })
    .await;
}

#[tokio::test]
async fn succeed_step_is_gated() {
    assert_gated("succeed-step", Stage::Running, async |runner| {
        runner
            .succeed_step(AgentStepSuccess::complete(AgentStatePayload::Empty), NOW)
            .await
    })
    .await;
}

#[tokio::test]
async fn fail_step_is_gated() {
    assert_gated("fail-step", Stage::Running, async |runner| {
        runner.fail_step("gate-step", NOW).await
    })
    .await;
}

#[tokio::test]
async fn wait_is_gated() {
    assert_gated("wait", Stage::Running, async |runner| {
        runner.wait(AgentRunWaitReason::Effect, NOW).await
    })
    .await;
}

#[tokio::test]
async fn open_human_checkpoint_is_gated() {
    assert_gated("open-human-checkpoint", Stage::Running, async |runner| {
        runner
            .open_human_checkpoint(open_checkpoint("checkpoint-open"), NOW)
            .await
    })
    .await;
}

#[tokio::test]
async fn resolve_human_checkpoint_is_gated() {
    assert_gated(
        "resolve-human-checkpoint",
        Stage::WaitingForHuman,
        async |runner| {
            runner
                .resolve_human_checkpoint(
                    &HumanCheckpointId::new(GATE_CHECKPOINT),
                    HumanCheckpointStatus::Approved,
                    None,
                    NOW,
                )
                .await
        },
    )
    .await;
}

#[tokio::test]
async fn escalate_human_checkpoint_is_gated() {
    assert_gated(
        "escalate-human-checkpoint",
        Stage::WaitingForHuman,
        async |runner| {
            runner
                .escalate_human_checkpoint(&HumanCheckpointId::new(GATE_CHECKPOINT), NOW)
                .await
        },
    )
    .await;
}

#[tokio::test]
async fn resume_is_gated() {
    assert_gated("resume", Stage::WaitingForTimer, async |runner| {
        runner.resume(NOW).await
    })
    .await;
}

#[tokio::test]
async fn complete_is_gated() {
    assert_gated("complete", Stage::Running, async |runner| {
        runner.complete(NOW).await
    })
    .await;
}

#[tokio::test]
async fn fail_run_is_gated() {
    assert_gated("fail-run", Stage::Running, async |runner| {
        runner.fail_run("gate-run", NOW).await
    })
    .await;
}

#[tokio::test]
async fn request_cancellation_is_gated() {
    assert_gated("request-cancellation", Stage::Running, async |runner| {
        runner.request_cancellation("gate-cancel", None, NOW).await
    })
    .await;
}

#[tokio::test]
async fn cancel_is_gated() {
    assert_gated("cancel", Stage::Cancelling, async |runner| {
        runner.cancel(NOW).await
    })
    .await;
}

#[tokio::test]
async fn begin_compensation_is_gated() {
    assert_gated("begin-compensation", Stage::Failed, async |runner| {
        runner.begin_compensation(NOW).await
    })
    .await;
}

#[tokio::test]
async fn update_graph_state_is_gated() {
    assert_gated("update-graph-state", Stage::Running, async |runner| {
        let graph = stored_graph(runner);
        runner.update_graph_state(graph, NOW).await
    })
    .await;
}

#[tokio::test]
async fn cancel_with_graph_state_is_gated() {
    assert_gated(
        "cancel-with-graph-state",
        Stage::Cancelling,
        async |runner| {
            let mut graph = stored_graph(runner);
            graph.terminal_status = Some(AgentGraphTerminalStatus::Cancelled);
            runner.cancel_with_graph_state(graph, NOW).await
        },
    )
    .await;
}

// --- `start`, and the cases the shared runner does not reach ---

#[tokio::test]
async fn start_refuses_a_newer_graph_state() {
    for version in [oldest(), CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION] {
        let run = format!("start-v{}", version.get());
        let store = TestStore::new();
        let mut runner = runner_for(&run, &store);
        runner.recover().await.expect("recovery should succeed");
        let started = runner
            .start(graph_run_state(&run, version))
            .await
            .expect("a graph state this build reads should start");
        assert_eq!(graph_version(&started.state), version);
    }

    let run = "start-newer";
    let store = TestStore::new();
    let mut runner = runner_for(run, &store);
    runner.recover().await.expect("recovery should succeed");
    let error = runner
        .start(graph_run_state(run, newer()))
        .await
        .expect_err("a newer graph state should not start");
    assert_newer_refusal(error, newer());
    assert_eq!(stored_record(&store, run).await, None);
}

#[tokio::test]
async fn update_graph_state_never_overwrites_a_newer_stored_graph() {
    let run = "overwrite-update";
    let store = TestStore::new();
    let mut runner = staged(Stage::Running, run, &store).await;
    restamp(&store, run, newer()).await;
    runner.recover().await.expect("recovery should succeed");
    let before = stored_record(&store, run).await;
    let mut older = stored_graph(&runner);
    older.graph_schema_version = CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION;
    let error = runner
        .update_graph_state(older, NOW)
        .await
        .expect_err("an older graph state should not replace a newer stored one");
    assert_newer_refusal(error, newer());
    assert_eq!(stored_record(&store, run).await, before);
}

#[tokio::test]
async fn cancel_with_graph_state_never_overwrites_a_newer_stored_graph() {
    let run = "overwrite-cancel";
    let store = TestStore::new();
    let mut runner = staged(Stage::Cancelling, run, &store).await;
    restamp(&store, run, newer()).await;
    runner.recover().await.expect("recovery should succeed");
    let before = stored_record(&store, run).await;
    let mut older = stored_graph(&runner);
    older.graph_schema_version = CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION;
    older.terminal_status = Some(AgentGraphTerminalStatus::Cancelled);
    let error = runner
        .cancel_with_graph_state(older, NOW)
        .await
        .expect_err("an older cancelled graph should not replace a newer stored one");
    assert_newer_refusal(error, newer());
    assert_eq!(stored_record(&store, run).await, before);
}

#[tokio::test]
async fn a_status_refusal_comes_before_the_gate() {
    let run = "status-first";
    let store = TestStore::new();
    let mut runner = staged(Stage::Running, run, &store).await;
    restamp(&store, run, newer()).await;
    runner.recover().await.expect("recovery should succeed");
    let before = stored_record(&store, run).await;

    let error = runner
        .resume(NOW)
        .await
        .expect_err("a running run should not resume");
    assert_eq!(error.code(), "invalid-transition", "{error:?}");
    assert_eq!(stored_record(&store, run).await, before);
}

#[tokio::test]
async fn a_stale_runner_meets_the_gate_after_recovering() {
    let run = "stale-runner";
    let store = TestStore::new();
    let mut runner = staged(Stage::Running, run, &store).await;
    restamp(&store, run, newer()).await;
    let restamped = stored_record(&store, run).await;

    let error = runner
        .fail_run("gate-run", NOW)
        .await
        .expect_err("a runner behind the store should lose its compare-and-set");
    assert!(
        matches!(
            &error,
            AgentRunEngineError::Persistence {
                error: DurableError::RevisionConflict { .. },
                ..
            }
        ),
        "{error:?}"
    );
    assert!(runner.is_stale());

    runner.recover().await.expect("recovery should succeed");
    let error = runner
        .fail_run("gate-run", NOW)
        .await
        .expect_err("a recovered runner should meet the gate");
    assert_newer_refusal(error, newer());
    assert_eq!(stored_record(&store, run).await, restamped);
}

// --- The shared case runner ---

/// Runs `transition` from `stage` three times. With the stored graph state
/// stamped the oldest version and the current one, it applies and keeps the
/// stamp. Stamped one past the current version, it is refused, the store is
/// untouched, and the record stays readable.
async fn assert_gated<F>(name: &str, stage: Stage, mut transition: F)
where
    F: AsyncFnMut(&mut AgentStepRunner<TestStore>) -> AgentRunEngineResult<AgentRunTransition>,
{
    for version in [oldest(), CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION] {
        let run = format!("{name}-v{}", version.get());
        let store = TestStore::new();
        let mut runner = staged(stage, &run, &store).await;
        restamp(&store, &run, version).await;
        runner.recover().await.expect("recovery should succeed");
        let applied = transition(&mut runner).await.unwrap_or_else(|error| {
            panic!(
                "{name} should apply on graph schema {}: {error:?}",
                version.get()
            )
        });
        assert_eq!(graph_version(&applied.state), version, "{name}");
    }

    let run = format!("{name}-newer");
    let store = TestStore::new();
    let mut runner = staged(stage, &run, &store).await;
    restamp(&store, &run, newer()).await;
    runner.recover().await.expect("recovery should succeed");
    let readable = runner
        .state()
        .expect("runner should be recovered")
        .expect("run should exist");
    assert_eq!(graph_version(readable), newer(), "{name}: reads stay open");
    let before = stored_record(&store, &run).await;

    let error = transition(&mut runner)
        .await
        .expect_err("a newer graph state should refuse the write");
    assert_newer_refusal(error, newer());
    assert_eq!(stored_record(&store, &run).await, before, "{name}");
}

#[derive(Debug, Clone, Copy)]
enum Stage {
    Accepted,
    Running,
    WaitingForTimer,
    WaitingForHuman,
    Cancelling,
    Failed,
}

/// A run carrying a graph state at `INITIAL`, driven by the runner to `stage`.
async fn staged(stage: Stage, run: &str, store: &TestStore) -> AgentStepRunner<TestStore> {
    let mut runner = runner_for(run, store);
    runner.recover().await.expect("recovery should succeed");
    runner
        .start(graph_run_state(
            run,
            INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION,
        ))
        .await
        .expect("the run should start");
    if matches!(stage, Stage::Accepted) {
        return runner;
    }
    runner
        .begin_step(ts(200))
        .await
        .expect("the run should begin");
    match stage {
        Stage::Accepted | Stage::Running => {}
        Stage::WaitingForTimer => {
            runner
                .wait(AgentRunWaitReason::Timer, ts(300))
                .await
                .expect("the run should wait");
        }
        Stage::WaitingForHuman => {
            runner
                .open_human_checkpoint(open_checkpoint(GATE_CHECKPOINT), ts(300))
                .await
                .expect("the checkpoint should open");
        }
        Stage::Cancelling => {
            runner
                .request_cancellation("gate", None, ts(300))
                .await
                .expect("cancellation should be requested");
        }
        Stage::Failed => {
            runner
                .fail_run("gate", ts(300))
                .await
                .expect("the run should fail");
        }
    }
    runner
}

/// Rewrites the stored graph state's stamp directly in the store.
async fn restamp(store: &TestStore, run: &str, version: AgentGraphStateSchemaVersion) {
    let persistence_id = agent_run_persistence_id(&AgentRunId::new(run));
    let record = store
        .load(&persistence_id)
        .await
        .expect("load should succeed")
        .expect("the run should exist");
    let mut state = record.state;
    state
        .graph_state
        .as_mut()
        .expect("the run should carry a graph state")
        .graph_schema_version = version;
    store
        .compare_and_set(&persistence_id, record.revision, state)
        .await
        .expect("the restamp should persist");
}

async fn stored_record(store: &TestStore, run: &str) -> Option<StateRecord<AgentRunState>> {
    store
        .load(&agent_run_persistence_id(&AgentRunId::new(run)))
        .await
        .expect("load should succeed")
}

fn stored_graph(runner: &AgentStepRunner<TestStore>) -> AgentGraphRunState {
    runner
        .state()
        .expect("runner should be recovered")
        .and_then(|state| state.graph_state.clone())
        .expect("the run should carry a graph state")
}

fn graph_version(state: &AgentRunState) -> AgentGraphStateSchemaVersion {
    state
        .graph_state
        .as_ref()
        .expect("the run should carry a graph state")
        .graph_schema_version
}

fn assert_newer_refusal(error: AgentRunEngineError, found: AgentGraphStateSchemaVersion) {
    let supported = format!("<= {}", CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION.get());
    let found = found.get().to_string();
    assert!(
        matches!(
            &error,
            AgentRunEngineError::WorkflowMismatch {
                field: "graph_schema_version",
                expected,
                actual,
                ..
            } if *expected == supported && *actual == found
        ),
        "{error:?}"
    );
    assert_eq!(error.code(), "workflow-mismatch");
}

/// The oldest graph schema version a state can carry: one below `INITIAL`.
const fn oldest() -> AgentGraphStateSchemaVersion {
    AgentGraphStateSchemaVersion::new(INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION.get() - 1)
}

const fn newer() -> AgentGraphStateSchemaVersion {
    AgentGraphStateSchemaVersion::new(CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION.get() + 1)
}

// --- Fixtures ---

fn runner_for(run: &str, store: &TestStore) -> AgentStepRunner<TestStore> {
    AgentStepRunner::new(single_step_workflow(), AgentRunId::new(run), store.clone())
}

/// An accepted run on the single-step workflow that also carries a graph
/// state stamped `version`.
fn graph_run_state(run: &str, version: AgentGraphStateSchemaVersion) -> AgentRunState {
    let workflow = single_step_workflow();
    let mut graph = AgentGraphRunState::new(
        AgentCompiledPlanId::new("plan-gate"),
        AgentCompiledPlanFingerprint::new("sha256:gate"),
    );
    graph.graph_schema_version = version;
    AgentRunState {
        run_id: AgentRunId::new(run),
        workflow_id: workflow.workflow_id.clone(),
        tenant: Some(AgentTenantId::new("tenant-test")),
        definition_version: workflow.definition_version.clone(),
        state_schema_version: workflow.state_schema_version,
        graph_state: Some(graph),
        status: AgentRunStatus::Accepted,
        current_step_id: Some(AgentStepId::new("plan")),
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

fn open_checkpoint(checkpoint_id: &str) -> HumanCheckpoint {
    HumanCheckpoint {
        checkpoint_id: HumanCheckpointId::new(checkpoint_id),
        status: HumanCheckpointStatus::Open,
        summary: "Review the gate".to_string(),
        available_decisions: vec![HumanDecisionOption {
            value: "approve".to_string(),
            label: "Approve".to_string(),
            requires_comment: false,
        }],
        required_roles: Vec::new(),
        due_at: None,
        escalation_target: None,
        context_artifacts: Vec::new(),
        created_by: None,
        resolved_by: None,
        created_at: ts(100),
        resolved_at: None,
        audit_event_ids: Vec::new(),
    }
}

fn single_step_workflow() -> AgentWorkflow {
    AgentWorkflow {
        workflow_id: AgentWorkflowId::new("workflow-graph-schema-gate"),
        workflow_type: "graph-schema-gate".to_string(),
        definition_version: WorkflowDefinitionVersion::new("v1"),
        state_schema_version: StateSchemaVersion::new(1),
        display_name: Some("Graph schema gate workflow".to_string()),
        status_labels: [
            AgentRunStatus::Accepted,
            AgentRunStatus::Running,
            AgentRunStatus::WaitingForTimer,
            AgentRunStatus::WaitingForHuman,
            AgentRunStatus::WaitingForEffect,
            AgentRunStatus::Cancelling,
            AgentRunStatus::Completed,
            AgentRunStatus::Failed,
            AgentRunStatus::Compensating,
            AgentRunStatus::Cancelled,
        ]
        .into_iter()
        .map(|status| status.as_label().to_string())
        .collect(),
        command_types: vec!["StartRun".to_string()],
        steps: vec![AgentStep {
            step_id: AgentStepId::new("plan"),
            kind: AgentStepKind::Planner,
            display_name: None,
            next_step_ids: Vec::new(),
            timeout_ms: Some(1_000),
            config_ref: None,
            observability_labels: BTreeMap::new(),
        }],
        payload_types: vec![
            AgentPayloadDescriptor::new("graph-schema-gate.input").content_type("application/json")
        ],
        retry_policy_ref: None,
        timeout_policy_ref: None,
        approval_policy_ref: None,
        observability_labels: BTreeMap::from([(
            "workflow_type".to_string(),
            "graph-schema-gate".to_string(),
        )]),
    }
}

const fn ts(millis: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(millis)
}
