//! PostgreSQL workflow query index integration tests.

#![cfg(feature = "postgres")]

use std::time::{SystemTime, UNIX_EPOCH};

use rakka_agent_workflow::{
    repair_agent_workflow_index, AgentWorkflowBackfillSource, AgentWorkflowIndexSchemaVersion,
    AgentWorkflowMigrationPolicy,
};
use rakka_agent_workflow::{
    AgentCausationId, AgentCompiledNodeId, AgentCompiledNodeKind, AgentCompiledPlanFingerprint,
    AgentCompiledPlanId, AgentCorrelationId, AgentDeduplicationKey, AgentDispatchId,
    AgentDispatchIndexEntry, AgentDispatchQuery, AgentDispatchStatus, AgentDispatchTargetClass,
    AgentDispatcherWorkerId, AgentEffectId, AgentEffectKind, AgentGraphNodeState,
    AgentGraphNodeStatus, AgentGraphRunState, AgentGraphWaitReason, AgentRunId, AgentRunIndexEntry,
    AgentRunQueryWaitingReason, AgentRunState, AgentRunStatus, AgentRuntimeEventDraft,
    AgentRuntimeEventKind, AgentRuntimeEventProjection, AgentStatePayload, AgentStepId,
    AgentTelemetryContext, AgentTenantId, AgentTimerEntry, AgentTimerId, AgentTimerIndexEntry,
    AgentTimerPolicy, AgentTimerQuery, AgentTimerStatus, AgentTimestampMillis, AgentWorkflowId,
    AgentWorkflowQueryIndex, AgentWorkflowRunQuery, AgentWorkflowShardOwnership, HumanCheckpoint,
    HumanCheckpointId, HumanCheckpointStatus, PostgresAgentWorkflowQueryIndex, PrincipalRef,
    StateSchemaVersion, WorkflowDefinitionVersion, AGENT_WORKFLOW_AUDIT_INDEX_TABLE,
    AGENT_WORKFLOW_CHECKPOINT_INDEX_TABLE, AGENT_WORKFLOW_DISPATCH_INDEX_TABLE,
    AGENT_WORKFLOW_GRAPH_NODE_INDEX_TABLE, AGENT_WORKFLOW_RUNTIME_EVENT_PROJECTION_TABLE,
    AGENT_WORKFLOW_RUN_INDEX_TABLE, AGENT_WORKFLOW_TIMER_INDEX_TABLE,
};
use tokio_postgres::{Client, NoTls};

#[tokio::test]
async fn postgres_query_index_round_trips_bounded_operational_queries() {
    let Some(mut index) = test_index("round_trips").await else {
        return;
    };
    let namespace = index.namespace().to_string();

    upsert_run(
        &mut index,
        run_index(run_state(
            "pg-run-running",
            AgentRunStatus::Running,
            "step-plan",
            110,
            None,
        )),
    )
    .await;
    upsert_run(
        &mut index,
        run_index(run_state(
            "pg-run-timer",
            AgentRunStatus::WaitingForTimer,
            "step-wait",
            120,
            None,
        )),
    )
    .await;
    upsert_run(
        &mut index,
        run_index(run_state(
            "pg-run-human",
            AgentRunStatus::WaitingForHuman,
            "step-review",
            130,
            Some(checkpoint("pg-checkpoint-review", 40, Some(300))),
        )),
    )
    .await;
    upsert_run(
        &mut index,
        run_index(run_state(
            "pg-run-failed",
            AgentRunStatus::Failed,
            "step-tool",
            140,
            None,
        )),
    )
    .await;
    index
        .upsert_run(
            run_index(run_state(
                "pg-run-stuck",
                AgentRunStatus::Running,
                "step-tool",
                150,
                None,
            ))
            .shard_ownership(AgentWorkflowShardOwnership::new("AgentRun", "7", "node-a")),
        )
        .await
        .expect("stuck run should index");

    index
        .upsert_timer(timer_index(
            "pg-timer-due",
            "pg-run-timer",
            90,
            AgentTimerStatus::Pending,
            91,
        ))
        .await
        .expect("due timer should index");
    index
        .upsert_timer(timer_index(
            "pg-timer-future",
            "pg-run-timer",
            400,
            AgentTimerStatus::Pending,
            92,
        ))
        .await
        .expect("future timer should index");
    index
        .upsert_dispatch(dispatch_index(
            "pg-dispatch-stuck",
            "pg-run-stuck",
            "worker-a",
            1,
            120,
            150,
            121,
        ))
        .await
        .expect("stuck dispatch should index");

    let running = index
        .query_runs(AgentWorkflowRunQuery::new().status(AgentRunStatus::Running))
        .await
        .expect("running query should succeed");
    assert_eq!(run_ids(&running), vec!["pg-run-running", "pg-run-stuck"]);

    let human_waits = index
        .query_runs(AgentWorkflowRunQuery::new().waiting_reason(AgentRunQueryWaitingReason::Human))
        .await
        .expect("human wait query should succeed");
    assert_eq!(run_ids(&human_waits), vec!["pg-run-human"]);

    let stale_checkpoints = index
        .query_runs(
            AgentWorkflowRunQuery::new()
                .waiting_reason(AgentRunQueryWaitingReason::Human)
                .checkpoint_created_at_or_before(ts(50)),
        )
        .await
        .expect("checkpoint age query should succeed");
    assert_eq!(run_ids(&stale_checkpoints), vec!["pg-run-human"]);
    assert_eq!(
        open_checkpoint_count(&namespace, "pg-run-human").await,
        1,
        "human wait should maintain one open checkpoint projection",
    );
    index
        .upsert_run(run_index(run_state(
            "pg-run-human",
            AgentRunStatus::Completed,
            "step-review",
            160,
            None,
        )))
        .await
        .expect("completed human run should re-index");
    assert_eq!(
        open_checkpoint_count(&namespace, "pg-run-human").await,
        0,
        "completed run should remove open checkpoint projection",
    );

    let failed = index
        .query_runs(
            AgentWorkflowRunQuery::new()
                .status(AgentRunStatus::Failed)
                .failed_step_id("step-tool"),
        )
        .await
        .expect("failed step query should succeed");
    assert_eq!(run_ids(&failed), vec!["pg-run-failed"]);

    let due_timer_runs = index
        .query_runs(AgentWorkflowRunQuery::new().due_timer_at_or_before(ts(150)))
        .await
        .expect("due timer run query should succeed");
    assert_eq!(run_ids(&due_timer_runs), vec!["pg-run-timer"]);

    let due_timers = index
        .query_timers(
            AgentTimerQuery::new()
                .tenant("tenant-a")
                .namespace("prod")
                .status(AgentTimerStatus::Pending)
                .due_at_or_before(ts(150)),
        )
        .await
        .expect("due timer query should succeed");
    assert_eq!(timer_ids(&due_timers), vec!["pg-timer-due"]);

    let stuck_runs = index
        .query_runs(AgentWorkflowRunQuery::new().stuck_dispatcher_at_or_before(ts(200)))
        .await
        .expect("stuck run query should succeed");
    assert_eq!(run_ids(&stuck_runs), vec!["pg-run-stuck"]);

    let stuck_dispatches = index
        .query_dispatches(
            AgentDispatchQuery::new()
                .status(AgentDispatchStatus::Claimed)
                .target_class(AgentDispatchTargetClass::Tool)
                .stuck_at_or_before(ts(200)),
        )
        .await
        .expect("stuck dispatch query should succeed");
    assert_eq!(dispatch_ids(&stuck_dispatches), vec!["pg-dispatch-stuck"]);

    insert_dispatch_with_raw_target_class(
        &namespace,
        "pg-dispatch-future-target",
        "pg-run-future-target",
        "future-target-class",
    )
    .await;
    let future_target_dispatches = index
        .query_dispatches(AgentDispatchQuery::new().run_id("pg-run-future-target"))
        .await
        .expect("unknown target class should not poison dispatch query");
    assert_eq!(
        dispatch_ids(&future_target_dispatches),
        vec!["pg-dispatch-future-target"]
    );
    assert_eq!(
        future_target_dispatches[0].target_class,
        AgentDispatchTargetClass::Other
    );

    let shard_owned = index
        .query_runs(
            AgentWorkflowRunQuery::new()
                .shard_owner("node-a")
                .shard_id("7"),
        )
        .await
        .expect("shard owner query should succeed");
    assert_eq!(run_ids(&shard_owned), vec!["pg-run-stuck"]);

    index
        .delete_namespace()
        .await
        .expect("test namespace should clean up");
}

#[tokio::test]
async fn postgres_query_index_round_trips_graph_projections_and_runtime_events() {
    let Some(mut index) = test_index("graph_projection").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    let fingerprint = AgentCompiledPlanFingerprint::new("sha256:pg-graph-v1");

    let mut waiting = run_state(
        "pg-run-graph-waiting",
        AgentRunStatus::WaitingForEffect,
        "graph",
        200,
        None,
    );
    waiting.graph_state = Some(graph_state(
        "plan-graph-v1",
        fingerprint.as_str(),
        "model",
        AgentCompiledNodeKind::ModelCall,
        AgentGraphNodeStatus::Waiting,
        Some(AgentGraphWaitReason::Effect),
        None,
    ));
    upsert_run(&mut index, run_index(waiting)).await;

    let mut failed = run_state(
        "pg-run-graph-failed",
        AgentRunStatus::Failed,
        "graph",
        210,
        None,
    );
    failed.graph_state = Some(graph_state(
        "plan-graph-v1",
        fingerprint.as_str(),
        "tool",
        AgentCompiledNodeKind::ToolCall,
        AgentGraphNodeStatus::Failed,
        None,
        Some("tool-timeout"),
    ));
    upsert_run(&mut index, run_index(failed)).await;

    let mut timer_wait = run_state(
        "pg-run-graph-timer",
        AgentRunStatus::WaitingForTimer,
        "graph",
        220,
        None,
    );
    timer_wait.graph_state = Some(graph_state(
        "plan-graph-v1",
        fingerprint.as_str(),
        "timer",
        AgentCompiledNodeKind::TimerWait,
        AgentGraphNodeStatus::Waiting,
        Some(AgentGraphWaitReason::Timer),
        None,
    ));
    upsert_run(&mut index, run_index(timer_wait)).await;
    index
        .upsert_timer(timer_index(
            "pg-graph-timer-due",
            "pg-run-graph-timer",
            190,
            AgentTimerStatus::Pending,
            225,
        ))
        .await
        .expect("graph timer should index");

    let mut human_wait = run_state(
        "pg-run-graph-human",
        AgentRunStatus::WaitingForHuman,
        "graph",
        230,
        Some(checkpoint("pg-graph-human-review", 120, Some(400))),
    );
    human_wait.graph_state = Some(graph_state(
        "plan-graph-v1",
        fingerprint.as_str(),
        "review",
        AgentCompiledNodeKind::HumanCheckpoint,
        AgentGraphNodeStatus::Waiting,
        Some(AgentGraphWaitReason::Human),
        None,
    ));
    upsert_run(&mut index, run_index(human_wait)).await;

    let graph_runs = index
        .query_runs(AgentWorkflowRunQuery::new().graph_plan_fingerprint(fingerprint.clone()))
        .await
        .expect("graph fingerprint query should succeed");
    assert_eq!(
        run_ids(&graph_runs),
        vec![
            "pg-run-graph-waiting",
            "pg-run-graph-failed",
            "pg-run-graph-timer",
            "pg-run-graph-human"
        ]
    );
    let graph = graph_runs[0]
        .graph
        .as_ref()
        .expect("graph projection should round trip from PostgreSQL");
    assert_eq!(graph.plan_fingerprint, fingerprint);
    assert_eq!(graph.waiting_node_count, 1);
    assert_eq!(graph.nodes[0].kind, AgentCompiledNodeKind::ModelCall);

    let waiting_model = index
        .query_runs(
            AgentWorkflowRunQuery::new()
                .graph_node_status(AgentGraphNodeStatus::Waiting)
                .graph_node_kind(AgentCompiledNodeKind::ModelCall)
                .graph_wait_reason(AgentGraphWaitReason::Effect),
        )
        .await
        .expect("waiting graph node query should succeed");
    assert_eq!(run_ids(&waiting_model), vec!["pg-run-graph-waiting"]);

    let failed_tool = index
        .query_runs(
            AgentWorkflowRunQuery::new()
                .graph_node_kind(AgentCompiledNodeKind::ToolCall)
                .graph_error_code("tool-timeout"),
        )
        .await
        .expect("failed graph node query should succeed");
    assert_eq!(run_ids(&failed_tool), vec!["pg-run-graph-failed"]);

    let due_graph_timer = index
        .query_runs(
            AgentWorkflowRunQuery::new()
                .graph_node_kind(AgentCompiledNodeKind::TimerWait)
                .due_timer_at_or_before(ts(200)),
        )
        .await
        .expect("due graph timer query should succeed");
    assert_eq!(run_ids(&due_graph_timer), vec!["pg-run-graph-timer"]);

    let human_graph_wait = index
        .query_runs(
            AgentWorkflowRunQuery::new()
                .graph_node_kind(AgentCompiledNodeKind::HumanCheckpoint)
                .checkpoint_created_at_or_before(ts(150)),
        )
        .await
        .expect("human graph checkpoint query should succeed");
    assert_eq!(run_ids(&human_graph_wait), vec!["pg-run-graph-human"]);
    assert_eq!(
        open_checkpoint_count(&namespace, "pg-run-graph-human").await,
        1,
        "graph human wait should maintain an open checkpoint projection",
    );

    let mut graph_dispatch = dispatch_index(
        "pg-graph-dispatch",
        "pg-run-graph-waiting",
        "worker-graph",
        1,
        240,
        260,
        245,
    );
    graph_dispatch.graph_plan_fingerprint = Some(fingerprint.clone());
    graph_dispatch.graph_node_id = Some(AgentCompiledNodeId::new("model"));
    graph_dispatch.graph_node_kind = Some(AgentCompiledNodeKind::ModelCall);
    index
        .upsert_dispatch(graph_dispatch)
        .await
        .expect("graph dispatch should index");

    let graph_dispatches = index
        .query_dispatches(
            AgentDispatchQuery::new()
                .graph_plan_fingerprint(fingerprint.clone())
                .graph_node_id("model")
                .graph_node_kind(AgentCompiledNodeKind::ModelCall),
        )
        .await
        .expect("graph dispatch query should succeed");
    assert_eq!(dispatch_ids(&graph_dispatches), vec!["pg-graph-dispatch"]);

    let mut event_graph = graph_state(
        "plan-graph-v1",
        fingerprint.as_str(),
        "model",
        AgentCompiledNodeKind::ModelCall,
        AgentGraphNodeStatus::Completed,
        None,
        None,
    );
    event_graph.scheduler_revision = 1;
    let run_started = runtime_event_draft(
        "pg-run-graph-waiting",
        AgentRuntimeEventKind::RunStarted,
        ts(250),
    )
    .after_persistence(Some(&event_graph))
    .expect("run started event should finalize")
    .expect("persisted graph should produce an event");
    event_graph.last_event_sequence = run_started.event_sequence;
    event_graph.scheduler_revision = 2;
    let node_completed = runtime_event_draft(
        "pg-run-graph-waiting",
        AgentRuntimeEventKind::NodeCompleted,
        ts(260),
    )
    .node_id(AgentCompiledNodeId::new("model"))
    .after_persistence(Some(&event_graph))
    .expect("node completed event should finalize")
    .expect("persisted graph should produce an event");
    let projection = AgentRuntimeEventProjection::from_events(&[run_started, node_completed])
        .expect("runtime event projection should rebuild");
    index
        .upsert_runtime_event_projection(projection.clone())
        .await
        .expect("runtime event projection should index");
    let stored_projection = index
        .runtime_event_projection(AgentRunId::new("pg-run-graph-waiting"))
        .await
        .expect("runtime event projection query should succeed")
        .expect("runtime event projection should exist");
    assert_eq!(stored_projection, projection);

    let mut stale_projection = projection;
    stale_projection.last_event_sequence = 1;
    let stale_error = index
        .upsert_runtime_event_projection(stale_projection)
        .await
        .expect_err("stale runtime event projection should be rejected");
    assert_eq!(stale_error.code(), "workflow-query-store");

    let mut stale_run = run_index(run_state(
        "pg-run-graph-waiting",
        AgentRunStatus::Running,
        "graph",
        100,
        None,
    ));
    stale_run.graph = None;
    let stale_run_error = index
        .upsert_run(stale_run)
        .await
        .expect_err("stale run projection should be rejected");
    assert_eq!(stale_run_error.code(), "workflow-query-store");

    index
        .delete_namespace()
        .await
        .expect("test namespace should clean up");
}

/// A code of `length` bytes that PostgreSQL cannot compress into an index
/// row: a repeated character would shrink and fit.
fn incompressible_code(length: usize) -> String {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b"abcdefghijklmnopqrstuvwxyz0123456789"[(state % 36) as usize])
        })
        .collect()
}

/// A run's projection holding one node per `(node_id, status, error_code)`.
fn graph_run_index(
    run_id: &str,
    status: AgentRunStatus,
    updated_at: u64,
    open_checkpoint: Option<&str>,
    nodes: &[(&str, AgentGraphNodeStatus, Option<&str>)],
) -> AgentRunIndexEntry {
    let mut run = run_state(
        run_id,
        status,
        "graph",
        updated_at,
        open_checkpoint.map(|checkpoint_id| checkpoint(checkpoint_id, 40, None)),
    );
    let mut graph = AgentGraphRunState::new(
        AgentCompiledPlanId::new("pg-plan-atomic"),
        AgentCompiledPlanFingerprint::new("sha256:pg-atomic"),
    );
    for (node_id, status, error_code) in nodes {
        let mut node = AgentGraphNodeState::new(
            AgentCompiledNodeId::new(*node_id),
            AgentCompiledNodeKind::ToolCall,
            ts(20),
        )
        .status(*status);
        if let Some(error_code) = error_code {
            node = node.error_code(*error_code);
        }
        graph = graph.node_state(node);
    }
    run.graph_state = Some(graph);
    run_index(run)
}

/// Every node row of a run, as `node:status:length of its code`.
async fn node_rows(namespace: &str, run_id: &str) -> Vec<String> {
    connect_client()
        .await
        .expect("the test database is configured")
        .query(
            r#"
SELECT node_id || ':' || node_status || ':' || coalesce(length(error_code)::TEXT, '-')
FROM rakka_agent_workflow_graph_node_index
WHERE store_namespace = $1
  AND run_id = $2
ORDER BY node_id
"#,
            &[&namespace, &run_id],
        )
        .await
        .expect("node rows should read")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn indexed_run(index: &PostgresAgentWorkflowQueryIndex, run_id: &str) -> AgentRunIndexEntry {
    index
        .query_runs(AgentWorkflowRunQuery::new())
        .await
        .expect("runs should query")
        .into_iter()
        .find(|entry| entry.run_id == AgentRunId::new(run_id))
        .expect("the run should be indexed")
}

#[tokio::test]
async fn postgres_run_upsert_that_fails_leaves_the_earlier_projection_whole() {
    let Some(mut index) = test_index("atomic_failure").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    let run_id = "pg-run-atomic";
    upsert_run(
        &mut index,
        graph_run_index(
            run_id,
            AgentRunStatus::WaitingForHuman,
            100,
            Some("pg-checkpoint-atomic"),
            &[
                ("effect", AgentGraphNodeStatus::Waiting, None),
                ("input", AgentGraphNodeStatus::Completed, None),
                ("terminal", AgentGraphNodeStatus::Pending, None),
            ],
        ),
    )
    .await;
    let rows = node_rows(&namespace, run_id).await;
    assert_eq!(
        rows,
        [
            "effect:waiting:-",
            "input:completed:-",
            "terminal:pending:-"
        ]
    );
    let before = indexed_run(&index, run_id).await;

    // An entry built by hand can still carry a code no index row holds.
    let mut refused = graph_run_index(
        run_id,
        AgentRunStatus::Failed,
        200,
        None,
        &[
            ("effect", AgentGraphNodeStatus::Completed, None),
            ("input", AgentGraphNodeStatus::Failed, None),
            ("terminal", AgentGraphNodeStatus::Cancelled, None),
        ],
    );
    refused
        .graph
        .as_mut()
        .expect("graph should be projected")
        .nodes[1]
        .error_code = Some(incompressible_code(10_000));
    let error = index
        .upsert_run(refused)
        .await
        .expect_err("a code no index row holds should be refused");
    assert_eq!(error.code(), "workflow-query-store");

    assert_eq!(node_rows(&namespace, run_id).await, rows);
    assert_eq!(indexed_run(&index, run_id).await, before);
    assert_eq!(open_checkpoint_count(&namespace, run_id).await, 1);
}

#[tokio::test]
async fn postgres_run_upsert_indexes_a_long_stored_code_cut() {
    let Some(mut index) = test_index("long_code").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    let code = incompressible_code(10_000);
    upsert_run(
        &mut index,
        graph_run_index(
            "pg-run-long-code",
            AgentRunStatus::Failed,
            100,
            None,
            &[
                ("effect", AgentGraphNodeStatus::Failed, Some(&code)),
                ("terminal", AgentGraphNodeStatus::Cancelled, None),
            ],
        ),
    )
    .await;

    assert_eq!(
        node_rows(&namespace, "pg-run-long-code").await,
        ["effect:failed:512", "terminal:cancelled:-"]
    );
    let found = index
        .query_runs(AgentWorkflowRunQuery::new().graph_error_code(code))
        .await
        .expect("graph error query should succeed");
    assert_eq!(run_ids(&found), vec!["pg-run-long-code"]);
}

/// An earlier build indexed a code of up to about 2,650 bytes whole. Its rows
/// are found by the code they hold, beside the ones this build cuts.
#[tokio::test]
async fn postgres_search_finds_a_long_code_an_earlier_build_indexed_whole() {
    let Some(mut index) = test_index("whole_code").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    let code = incompressible_code(1_000);
    for run_id in ["pg-run-new", "pg-run-old"] {
        let nodes = [("effect", AgentGraphNodeStatus::Failed, Some(code.as_str()))];
        let entry = graph_run_index(run_id, AgentRunStatus::Failed, 100, None, &nodes);
        upsert_run(&mut index, entry).await;
    }
    let rewritten = connect_client()
        .await
        .expect("the test database is configured")
        .execute(
            r#"
UPDATE rakka_agent_workflow_graph_node_index
SET error_code = $2
WHERE store_namespace = $1
  AND run_id = 'pg-run-old'
"#,
            &[&namespace, &code],
        )
        .await
        .expect("the earlier build's row should be written");
    assert_eq!(rewritten, 1);

    let found = index
        .query_runs(AgentWorkflowRunQuery::new().graph_error_code(code))
        .await
        .expect("graph error query should succeed");
    assert_eq!(run_ids(&found), vec!["pg-run-new", "pg-run-old"]);
}

/// A projection locks its node rows in the order it names them, which is the
/// byte order of their ids. A removal that took them in the database's own
/// sort order would deadlock with it, so it must wait for the first row in
/// byte order while it holds no other.
#[tokio::test]
async fn postgres_run_removal_locks_node_rows_in_the_order_a_projection_does() {
    let Some(mut index) = test_index("removal_order").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    // `B` sorts before `a` by bytes and after it in a language's order. `a`
    // is written first, so a scan of the table meets it first too.
    upsert_run(
        &mut index,
        graph_run_index(
            "pg-run-removed",
            AgentRunStatus::Running,
            100,
            None,
            &[("a", AgentGraphNodeStatus::Running, None)],
        ),
    )
    .await;
    let holder = connect_client().await.expect("a second connection");
    holder
        .execute(
            r#"
INSERT INTO rakka_agent_workflow_graph_node_index (
    store_namespace, run_id, node_id, workflow_id,
    graph_plan_fingerprint, node_kind, node_status, updated_at_millis
)
SELECT store_namespace, run_id, 'B', workflow_id,
    graph_plan_fingerprint, node_kind, node_status, updated_at_millis
FROM rakka_agent_workflow_graph_node_index
WHERE store_namespace = $1
"#,
            &[&namespace],
        )
        .await
        .expect("the second node row should be written");
    let lock_row = |node_id: &str, wait: &str| {
        format!(
            "SELECT 1 FROM rakka_agent_workflow_graph_node_index \
             WHERE store_namespace = '{namespace}' AND node_id = '{node_id}' FOR UPDATE {wait}"
        )
    };
    holder.batch_execute("BEGIN").await.expect("a transaction");
    holder
        .batch_execute(&lock_row("B", ""))
        .await
        .expect("the holder should lock the first row");

    let remover = connect_client().await.expect("a third connection");
    let remover_pid = backend_pid(&remover).await;
    let holder_pid = backend_pid(&holder).await;
    let mut remover = PostgresAgentWorkflowQueryIndex::with_namespace(remover, namespace.clone());
    let removal =
        tokio::spawn(async move { remover.remove_run(AgentRunId::new("pg-run-removed")).await });
    let observer = connect_client().await.expect("a fourth connection");
    until_blocked_by(&observer, remover_pid, holder_pid).await;
    observer
        .batch_execute(&lock_row("a", "NOWAIT"))
        .await
        .expect("the waiting removal should hold no other row");

    holder
        .batch_execute("COMMIT")
        .await
        .expect("the holder lets go");
    removal
        .await
        .expect("the removal should finish")
        .expect("the removal should succeed");
    assert!(node_rows(&namespace, "pg-run-removed").await.is_empty());
}

async fn backend_pid(client: &Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a session answers its backend id")
        .get(0)
}

/// Waits until `waiter` is blocked by `blocker`, as the database reports it.
async fn until_blocked_by(observer: &Client, waiter: i32, blocker: i32) {
    for _ in 0..1_000 {
        let blocked: bool = observer
            .query_one(
                "SELECT $2 = ANY(pg_blocking_pids($1))",
                &[&waiter, &blocker],
            )
            .await
            .expect("the lock view should read")
            .get(0);
        if blocked {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("session {waiter} was never blocked by session {blocker}");
}

/// The repair asks the index whether it still answers after a refused write.
/// A run row this build cannot read, such as one a newer build wrote, must
/// not pass for an index that is down.
#[tokio::test]
async fn postgres_index_repair_goes_on_past_a_row_it_cannot_read() {
    let Some(mut index) = test_index("repair_unreadable").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    upsert_run(
        &mut index,
        run_index(run_state(
            "pg-run-unreadable",
            AgentRunStatus::Running,
            "step-plan",
            50,
            None,
        )),
    )
    .await;
    connect_client()
        .await
        .expect("the test database is configured")
        .execute(
            r#"
UPDATE rakka_agent_workflow_run_index
SET status = 'from-a-newer-build'
WHERE store_namespace = $1
"#,
            &[&namespace],
        )
        .await
        .expect("the newer build's row should be written");
    index
        .query_runs(AgentWorkflowRunQuery::new().limit(1))
        .await
        .expect_err("this build should not read the row");

    let refused = incompressible_code(10_000);
    let sources = [refused.as_str(), "pg-page-2"].map(|run_id| {
        AgentWorkflowBackfillSource::from_run_state(
            run_state(run_id, AgentRunStatus::Running, "step-plan", 100, None),
            "research",
        )
    });
    let plan = repair_agent_workflow_index(
        &mut index,
        sources,
        &AgentWorkflowMigrationPolicy::n_plus_one(
            StateSchemaVersion::new(1),
            AgentWorkflowIndexSchemaVersion::new(1),
        ),
        AgentWorkflowIndexSchemaVersion::new(1),
    )
    .await
    .expect("the page should be repaired around the refused run");
    assert_eq!((plan.write_count(), plan.failed_count()), (1, 1));
}

#[tokio::test]
async fn postgres_run_upsert_replaces_the_runs_node_and_checkpoint_rows() {
    let Some(mut index) = test_index("replaces_rows").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    let run_id = "pg-run-replaced";
    let other = graph_run_index(
        "pg-run-other",
        AgentRunStatus::WaitingForHuman,
        100,
        Some("pg-checkpoint-other"),
        &[("a", AgentGraphNodeStatus::Running, None)],
    );
    upsert_run(&mut index, other).await;
    upsert_run(
        &mut index,
        graph_run_index(
            run_id,
            AgentRunStatus::WaitingForHuman,
            100,
            Some("pg-checkpoint-1"),
            &[
                ("a", AgentGraphNodeStatus::Completed, None),
                ("b", AgentGraphNodeStatus::Waiting, None),
            ],
        ),
    )
    .await;

    // An update keeps the nodes it names, adds new ones and drops the rest.
    upsert_run(
        &mut index,
        graph_run_index(
            run_id,
            AgentRunStatus::WaitingForHuman,
            200,
            Some("pg-checkpoint-2"),
            &[
                ("b", AgentGraphNodeStatus::Failed, Some("tool-failed")),
                ("c", AgentGraphNodeStatus::Pending, None),
            ],
        ),
    )
    .await;
    let rows = ["b:failed:11", "c:pending:-"];
    assert_eq!(node_rows(&namespace, run_id).await, rows);
    assert_eq!(open_checkpoint_count(&namespace, run_id).await, 1);

    // The same projection again changes nothing: its checkpoint stays open.
    let again = graph_run_index(
        run_id,
        AgentRunStatus::WaitingForHuman,
        200,
        Some("pg-checkpoint-2"),
        &[
            ("b", AgentGraphNodeStatus::Failed, Some("tool-failed")),
            ("c", AgentGraphNodeStatus::Pending, None),
        ],
    );
    upsert_run(&mut index, again).await;
    assert_eq!(node_rows(&namespace, run_id).await, rows);
    assert_eq!(open_checkpoint_count(&namespace, run_id).await, 1);

    // An older projection is refused, and changes no row.
    let stale = index
        .upsert_run(graph_run_index(
            run_id,
            AgentRunStatus::Running,
            150,
            None,
            &[("a", AgentGraphNodeStatus::Running, None)],
        ))
        .await
        .expect_err("an older projection should be refused");
    assert!(stale.to_string().contains("older"), "{stale}");
    assert_eq!(node_rows(&namespace, run_id).await, rows);
    assert_eq!(open_checkpoint_count(&namespace, run_id).await, 1);

    // One with no graph and no checkpoint leaves neither.
    upsert_run(
        &mut index,
        run_index(run_state(
            run_id,
            AgentRunStatus::Completed,
            "graph",
            300,
            None,
        )),
    )
    .await;
    assert!(node_rows(&namespace, run_id).await.is_empty());
    assert_eq!(open_checkpoint_count(&namespace, run_id).await, 0);

    // Another run's rows were never touched.
    assert_eq!(node_rows(&namespace, "pg-run-other").await, ["a:running:-"]);
    assert_eq!(open_checkpoint_count(&namespace, "pg-run-other").await, 1);
}

/// Several writers project one run at once. Each write is taken whole or
/// refused as older, and the rows left are the newest projection's.
#[tokio::test]
async fn postgres_run_upserts_of_one_run_do_not_mix() {
    let Some(index) = test_index("concurrent_upserts").await else {
        return;
    };
    let namespace = index.namespace().to_string();
    let run_id = "pg-run-concurrent";
    let mut writers = Vec::new();
    for writer in 0..4_u64 {
        let client = connect_client().await.expect("a second connection");
        let mut index = PostgresAgentWorkflowQueryIndex::with_namespace(client, namespace.clone());
        writers.push(tokio::spawn(async move {
            for round in 0..50_u64 {
                let version = round * 4 + writer;
                let code = format!("code-{version}");
                let nodes: Vec<_> = ["a", "b", "c", "d"]
                    .into_iter()
                    .map(|node_id| (node_id, AgentGraphNodeStatus::Failed, Some(code.as_str())))
                    .collect();
                let entry = graph_run_index(
                    run_id,
                    AgentRunStatus::Running,
                    1_000 + version,
                    None,
                    &nodes,
                );
                if let Err(error) = index.upsert_run(entry).await {
                    assert!(error.to_string().contains("older"), "{error}");
                }
            }
        }));
    }
    for writer in writers {
        writer.await.expect("a writer should finish");
    }

    let newest = index
        .query_runs(AgentWorkflowRunQuery::new().graph_error_code("code-199"))
        .await
        .expect("graph error query should succeed");
    assert_eq!(run_ids(&newest), vec![run_id]);
    assert_eq!(
        node_rows(&namespace, run_id).await,
        ["a:failed:8", "b:failed:8", "c:failed:8", "d:failed:8"]
    );
}

#[tokio::test]
async fn postgres_index_repair_reports_a_run_it_cannot_store_and_goes_on() {
    let Some(mut index) = test_index("repair").await else {
        return;
    };
    // A run id no index row holds: nothing shortens an id.
    let refused = incompressible_code(10_000);
    let sources = ["pg-page-1", refused.as_str(), "pg-page-3"].map(|run_id| {
        AgentWorkflowBackfillSource::from_run_state(
            run_state(run_id, AgentRunStatus::Running, "step-plan", 100, None),
            "research",
        )
    });
    let policy = AgentWorkflowMigrationPolicy::n_plus_one(
        StateSchemaVersion::new(1),
        AgentWorkflowIndexSchemaVersion::new(1),
    );

    let plan = repair_agent_workflow_index(
        &mut index,
        sources,
        &policy,
        AgentWorkflowIndexSchemaVersion::new(1),
    )
    .await
    .expect("a page with one bad run should be repaired around it");
    assert_eq!(plan.len(), 3);
    assert_eq!(plan.write_count(), 2);
    assert_eq!(plan.failed_count(), 1);
    assert!(plan.items[1].failure.is_some());
    let indexed = index
        .query_runs(AgentWorkflowRunQuery::new())
        .await
        .expect("runs should query");
    assert_eq!(run_ids(&indexed), vec!["pg-page-1", "pg-page-3"]);
}

#[tokio::test]
async fn postgres_query_index_rejects_stale_timer_and_dispatch_writes() {
    let Some(mut index) = test_index("stale_writes").await else {
        return;
    };

    index
        .upsert_timer(timer_index(
            "pg-timer-fenced",
            "pg-run-fenced",
            300,
            AgentTimerStatus::Fired,
            300,
        ))
        .await
        .expect("newer timer projection should index");
    let stale_timer_error = index
        .upsert_timer(timer_index(
            "pg-timer-fenced",
            "pg-run-fenced",
            100,
            AgentTimerStatus::Pending,
            100,
        ))
        .await
        .expect_err("older timer projection should be rejected");
    assert_eq!(stale_timer_error.code(), "workflow-query-store");

    let timers = index
        .query_timers(AgentTimerQuery::new().run_id("pg-run-fenced"))
        .await
        .expect("timer query should succeed");
    assert_eq!(timers.len(), 1);
    assert_eq!(timers[0].status, AgentTimerStatus::Fired);
    assert_eq!(timers[0].updated_at, ts(300));

    index
        .upsert_dispatch(dispatch_index(
            "pg-dispatch-fenced",
            "pg-run-fenced",
            "worker-b",
            2,
            200,
            500,
            210,
        ))
        .await
        .expect("newer fenced dispatch projection should index");
    let stale_dispatch_error = index
        .upsert_dispatch(dispatch_index(
            "pg-dispatch-fenced",
            "pg-run-fenced",
            "worker-a",
            1,
            100,
            150,
            900,
        ))
        .await
        .expect_err("lower fencing token should be rejected");
    assert_eq!(stale_dispatch_error.code(), "workflow-query-store");

    let dispatches = index
        .query_dispatches(AgentDispatchQuery::new().run_id("pg-run-fenced"))
        .await
        .expect("dispatch query should succeed");
    assert_eq!(dispatches.len(), 1);
    assert_eq!(
        dispatches[0]
            .worker_id
            .as_ref()
            .map(|worker| worker.as_str()),
        Some("worker-b")
    );
    assert_eq!(dispatches[0].fencing_token, Some(2));

    let mut completed_dispatch = dispatch_index(
        "pg-dispatch-fenced",
        "pg-run-fenced",
        "worker-b",
        2,
        200,
        500,
        220,
    );
    completed_dispatch.status = AgentDispatchStatus::Completed;
    completed_dispatch.worker_id = None;
    completed_dispatch.claimed_at = None;
    completed_dispatch.lease_expires_at = None;
    index
        .upsert_dispatch(completed_dispatch)
        .await
        .expect("terminal dispatch update with current fencing token should index");

    let completed_dispatches = index
        .query_dispatches(
            AgentDispatchQuery::new()
                .run_id("pg-run-fenced")
                .status(AgentDispatchStatus::Completed),
        )
        .await
        .expect("completed dispatch query should succeed");
    assert_eq!(completed_dispatches.len(), 1);
    assert_eq!(completed_dispatches[0].worker_id, None);
    assert_eq!(completed_dispatches[0].fencing_token, Some(2));

    index
        .delete_namespace()
        .await
        .expect("test namespace should clean up");
}

#[tokio::test]
async fn postgres_query_index_migration_creates_expected_tables() {
    let Some(index_client) = connect_client().await else {
        return;
    };
    let index = PostgresAgentWorkflowQueryIndex::builder(index_client)
        .with_namespace(unique_namespace("migration"))
        .migrate()
        .await
        .expect("migration should succeed");
    index
        .delete_namespace()
        .await
        .expect("test namespace should clean up");

    let Some(client) = connect_client().await else {
        return;
    };
    for table in [
        AGENT_WORKFLOW_RUN_INDEX_TABLE,
        AGENT_WORKFLOW_GRAPH_NODE_INDEX_TABLE,
        AGENT_WORKFLOW_TIMER_INDEX_TABLE,
        AGENT_WORKFLOW_CHECKPOINT_INDEX_TABLE,
        AGENT_WORKFLOW_DISPATCH_INDEX_TABLE,
        AGENT_WORKFLOW_AUDIT_INDEX_TABLE,
        AGENT_WORKFLOW_RUNTIME_EVENT_PROJECTION_TABLE,
    ] {
        let qualified_table = format!("public.{table}");
        let regclass: Option<String> = client
            .query_one("SELECT to_regclass($1)::text", &[&qualified_table])
            .await
            .expect("table lookup should succeed")
            .get(0);
        assert!(regclass.is_some(), "migration should create {table}");
    }
}

async fn test_index(test_name: &str) -> Option<PostgresAgentWorkflowQueryIndex> {
    let client = connect_client().await?;
    let index = PostgresAgentWorkflowQueryIndex::builder(client)
        .with_namespace(unique_namespace(test_name))
        .migrate()
        .await
        .expect("query index migration should succeed");
    index
        .delete_namespace()
        .await
        .expect("test namespace should start clean");
    Some(index)
}

async fn connect_client() -> Option<Client> {
    let Ok(dsn) = std::env::var("RAKKA_POSTGRES_TEST_DSN") else {
        eprintln!(
            "skipping PostgreSQL query index test because RAKKA_POSTGRES_TEST_DSN is not set"
        );
        return None;
    };
    let (client, connection) = tokio_postgres::connect(&dsn, NoTls)
        .await
        .expect("PostgreSQL test database should connect");
    let _connection_task = tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("PostgreSQL test connection failed: {error}");
        }
    });
    Some(client)
}

async fn open_checkpoint_count(namespace: &str, run_id: &str) -> i64 {
    let Some(client) = connect_client().await else {
        return 0;
    };
    client
        .query_one(
            r#"
SELECT count(*)
FROM rakka_agent_workflow_checkpoint_index
WHERE store_namespace = $1
  AND run_id = $2
  AND status = 'open'
"#,
            &[&namespace, &run_id],
        )
        .await
        .expect("checkpoint count query should succeed")
        .get(0)
}

async fn insert_dispatch_with_raw_target_class(
    namespace: &str,
    dispatch_id: &str,
    run_id: &str,
    target_class: &str,
) {
    let Some(client) = connect_client().await else {
        return;
    };
    let workflow_id = workflow_id();
    let effect_id = format!("effect:{dispatch_id}");
    client
        .execute(
            r#"
INSERT INTO rakka_agent_workflow_dispatch_index (
    store_namespace,
    dispatch_id,
    workflow_id,
    run_id,
    effect_id,
    effect_kind,
    target_class,
    due_at_millis,
    status,
    fencing_token,
    updated_at_millis
) VALUES (
    $1, $2, $3, $4, $5, 'tool-call', $6, 100, 'pending', 1, 100
)
"#,
            &[
                &namespace,
                &dispatch_id,
                &workflow_id.as_str(),
                &run_id,
                &effect_id,
                &target_class,
            ],
        )
        .await
        .expect("raw dispatch row should insert");
}

fn unique_namespace(test_name: &str) -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock should be after Unix epoch")
        .as_millis();
    format!(
        "agent_workflow_query_{test_name}_{}_{}",
        std::process::id(),
        millis
    )
}

async fn upsert_run(index: &mut PostgresAgentWorkflowQueryIndex, entry: AgentRunIndexEntry) {
    index
        .upsert_run(entry)
        .await
        .expect("run projection should index");
}

fn run_index(run: AgentRunState) -> AgentRunIndexEntry {
    AgentRunIndexEntry::from_run_state(&run, "research").namespace("prod")
}

fn timer_index(
    timer_id: &str,
    run_id: &str,
    due_at: u64,
    status: AgentTimerStatus,
    updated_at: u64,
) -> AgentTimerIndexEntry {
    let mut entry =
        AgentTimerIndexEntry::from_timer_entry(&timer(timer_id, run_id, due_at, status));
    entry.updated_at = ts(updated_at);
    entry.namespace("prod")
}

fn dispatch_index(
    dispatch_id: &str,
    run_id: &str,
    worker_id: &str,
    fencing_token: u64,
    claimed_at: u64,
    lease_expires_at: u64,
    updated_at: u64,
) -> AgentDispatchIndexEntry {
    AgentDispatchIndexEntry {
        dispatch_id: AgentDispatchId::new(dispatch_id),
        workflow_id: Some(workflow_id()),
        run_id: AgentRunId::new(run_id),
        effect_id: AgentEffectId::new(format!("effect:{dispatch_id}")),
        effect_kind: AgentEffectKind::ToolCall,
        target_class: AgentDispatchTargetClass::Tool,
        graph_plan_fingerprint: None,
        graph_node_id: None,
        graph_node_kind: None,
        graph_loop_instance_id: None,
        due_at: ts(100),
        status: AgentDispatchStatus::Claimed,
        worker_id: Some(AgentDispatcherWorkerId::new(worker_id)),
        fencing_token: Some(fencing_token),
        claimed_at: Some(ts(claimed_at)),
        lease_expires_at: Some(ts(lease_expires_at)),
        updated_at: ts(updated_at),
    }
}

fn run_ids(entries: &[AgentRunIndexEntry]) -> Vec<&str> {
    entries.iter().map(|entry| entry.run_id.as_str()).collect()
}

fn timer_ids(entries: &[AgentTimerIndexEntry]) -> Vec<&str> {
    entries
        .iter()
        .map(|entry| entry.timer_id.as_str())
        .collect()
}

fn dispatch_ids(entries: &[AgentDispatchIndexEntry]) -> Vec<&str> {
    entries
        .iter()
        .map(|entry| entry.dispatch_id.as_str())
        .collect()
}

fn run_state(
    run_id: &str,
    status: AgentRunStatus,
    step_id: &str,
    updated_at: u64,
    checkpoint: Option<HumanCheckpoint>,
) -> AgentRunState {
    let pending_human_checkpoint = checkpoint
        .as_ref()
        .filter(|_| status == AgentRunStatus::WaitingForHuman)
        .map(|checkpoint| checkpoint.checkpoint_id.clone());
    AgentRunState {
        run_id: AgentRunId::new(run_id),
        workflow_id: workflow_id(),
        tenant: Some(AgentTenantId::new("tenant-a")),
        definition_version: WorkflowDefinitionVersion::new("v1"),
        state_schema_version: StateSchemaVersion::new(1),
        graph_state: None,
        status,
        current_step_id: Some(AgentStepId::new(step_id)),
        current_attempt: 0,
        inputs_ref: None,
        state_payload: AgentStatePayload::Empty,
        checkpoints: checkpoint.into_iter().collect(),
        pending_effects: Vec::new(),
        pending_human_checkpoint,
        cancellation: None,
        created_at: ts(10),
        updated_at: ts(updated_at),
        completed_at: matches!(
            status,
            AgentRunStatus::Completed | AgentRunStatus::Failed | AgentRunStatus::Cancelled
        )
        .then(|| ts(updated_at)),
    }
}

fn graph_state(
    plan_id: &str,
    fingerprint: &str,
    node_id: &str,
    kind: AgentCompiledNodeKind,
    status: AgentGraphNodeStatus,
    wait_reason: Option<AgentGraphWaitReason>,
    error_code: Option<&str>,
) -> AgentGraphRunState {
    let mut node = AgentGraphNodeState::new(
        AgentCompiledNodeId::new(node_id),
        kind,
        AgentTimestampMillis::new(120),
    )
    .status(status)
    .dependencies_ready(true);
    if let Some(wait_reason) = wait_reason {
        node = node.wait_reason(wait_reason);
    }
    if let Some(error_code) = error_code {
        node = node.error_code(error_code);
    }
    AgentGraphRunState::new(
        AgentCompiledPlanId::new(plan_id),
        AgentCompiledPlanFingerprint::new(fingerprint),
    )
    .node_state(node)
}

fn checkpoint(checkpoint_id: &str, created_at: u64, due_at: Option<u64>) -> HumanCheckpoint {
    HumanCheckpoint {
        checkpoint_id: HumanCheckpointId::new(checkpoint_id),
        status: HumanCheckpointStatus::Open,
        summary: "Review query fixture".to_string(),
        available_decisions: Vec::new(),
        required_roles: vec!["reviewer".to_string()],
        due_at: due_at.map(ts),
        escalation_target: None,
        context_artifacts: Vec::new(),
        created_by: Some(PrincipalRef {
            principal_type: "test".to_string(),
            principal_id: "query-fixture".to_string(),
            display_name: Some("Query Fixture".to_string()),
        }),
        resolved_by: None,
        created_at: ts(created_at),
        resolved_at: None,
        audit_event_ids: Vec::new(),
    }
}

fn runtime_event_draft(
    run_id: &str,
    kind: AgentRuntimeEventKind,
    occurred_at: AgentTimestampMillis,
) -> AgentRuntimeEventDraft {
    AgentRuntimeEventDraft::new(
        workflow_id(),
        AgentRunId::new(run_id),
        WorkflowDefinitionVersion::new("v1"),
        occurred_at,
        kind,
        AgentCausationId::new(format!("cause:{run_id}:{}", kind.as_label())),
        AgentCorrelationId::new(format!("corr:{run_id}")),
        AgentTelemetryContext::default(),
    )
}

fn timer(timer_id: &str, run_id: &str, due_at: u64, status: AgentTimerStatus) -> AgentTimerEntry {
    AgentTimerEntry {
        timer_id: AgentTimerId::new(timer_id),
        workflow_id: workflow_id(),
        run_id: AgentRunId::new(run_id),
        tenant: AgentTenantId::new("tenant-a"),
        due_at: ts(due_at),
        deduplication_key: AgentDeduplicationKey::new(format!("timer:{timer_id}")),
        causation_id: AgentCausationId::new(format!("cause:{timer_id}")),
        correlation_id: AgentCorrelationId::new(format!("corr:{run_id}")),
        telemetry_context: AgentTelemetryContext::default(),
        policy: AgentTimerPolicy::default(),
        status,
        created_at: ts(10),
        updated_at: ts(due_at),
        fired_at: (status == AgentTimerStatus::Fired).then(|| ts(due_at)),
    }
}

fn workflow_id() -> AgentWorkflowId {
    AgentWorkflowId::new("workflow-research")
}

const fn ts(value: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(value)
}
