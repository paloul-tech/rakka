//! Durable timer model tests.

use std::collections::BTreeMap;
use std::sync::Arc;

use rakka_agent_workflow::{
    timer_fired_command, AgentCausationId, AgentCorrelationId, AgentDeduplicationKey,
    AgentDurabilityMetadata, AgentInboxDuplicateReason, AgentRunId, AgentRunInbox, AgentRunState,
    AgentRunStatus, AgentRunTransitionKind, AgentRunWaitReason, AgentStatePayload, AgentStep,
    AgentStepId, AgentStepKind, AgentStepRunner, AgentTenantId, AgentTimerEntry, AgentTimerId,
    AgentTimerPolicy, AgentTimerScanner, AgentTimerScannerSettings, AgentTimerStatus,
    AgentTimerStore, AgentTimerStoreState, AgentTimestampMillis, AgentWorkflow, AgentWorkflowId,
    StateSchemaVersion, WorkflowDefinitionVersion, METRIC_AGENT_TIMERS,
};
use rakka_core::InMemoryMetricsRecorder;
use rakka_persistence::{DurableStateStore, InMemoryDurableStateStore};
use rakka_workflow::{ManualWorkflowClock, WorkflowMessageId, WorkflowState, WorkflowTimestamp};

type RunStore = InMemoryDurableStateStore<AgentRunState>;
type WorkflowStore = InMemoryDurableStateStore<WorkflowState>;
type TimerStoreBackend = InMemoryDurableStateStore<AgentTimerStoreState>;

#[tokio::test]
async fn due_timer_recovers_after_restart_injects_inbox_and_resumes_waiting_run() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let run_id = AgentRunId::new("run-timer-restart");
    let timer_id = AgentTimerId::new("timer-restart");

    put_run_in_timer_wait(&workflow, &run_store, &run_id).await;

    let mut timers = AgentTimerStore::new(timer_store.clone());
    timers
        .recover(ts(100))
        .await
        .expect("timer store should recover");
    timers
        .schedule_timer(timer(&workflow, &run_id, &timer_id, 500))
        .await
        .expect("timer should schedule");

    clock.set(WorkflowTimestamp::from_millis(500));
    let restarted_timers = AgentTimerStore::new(timer_store.clone());
    let mut scanner = AgentTimerScanner::with_clock(
        workflow.clone(),
        restarted_timers,
        workflow_store.clone(),
        run_store.clone(),
        clock.clone(),
        AgentTimerScannerSettings::new(8),
    );

    let scan = scanner
        .scan_due()
        .await
        .expect("due timer scan should fire");
    assert_eq!(scan.due_timer_count, 1);
    assert!(!scan.backpressure_limited);
    assert_eq!(scan.fired.len(), 1);
    let fired = &scan.fired[0];
    assert_eq!(fired.timer.status, AgentTimerStatus::Fired);
    assert_eq!(fired.late_by_ms, 0);
    assert!(fired.inbox_acceptance.is_accepted());
    let transition = fired
        .transition
        .as_ref()
        .expect("waiting run should resume");
    assert_eq!(transition.kind, AgentRunTransitionKind::Resume);
    assert_eq!(
        transition.previous_status,
        Some(AgentRunStatus::WaitingForTimer)
    );
    assert_eq!(transition.next_status, AgentRunStatus::Running);

    let recovered = recover_run(&workflow, &run_store, &run_id).await;
    assert_eq!(recovered.status, AgentRunStatus::Running);

    let mut recovered_timers = AgentTimerStore::new(timer_store);
    let state = recovered_timers
        .recover(ts(500))
        .await
        .expect("timer store should recover after firing");
    assert_eq!(
        state.timer(&timer_id).expect("timer should persist").status,
        AgentTimerStatus::Fired
    );
}

#[tokio::test]
async fn duplicate_timer_delivery_is_deduplicated_by_inbox_key() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(500));
    let run_id = AgentRunId::new("run-timer-duplicate");
    let timer_id = AgentTimerId::new("timer-duplicate");

    put_run_in_timer_wait(&workflow, &run_store, &run_id).await;
    let mut timers = AgentTimerStore::new(timer_store);
    timers
        .recover(ts(100))
        .await
        .expect("timer store should recover");
    timers
        .schedule_timer(timer(&workflow, &run_id, &timer_id, 500))
        .await
        .expect("timer should schedule");

    let mut scanner = AgentTimerScanner::with_clock(
        workflow.clone(),
        timers,
        workflow_store.clone(),
        run_store,
        clock.clone(),
        AgentTimerScannerSettings::new(8),
    );
    let scan = scanner
        .scan_due()
        .await
        .expect("due timer scan should fire");
    let fired_timer = scan.fired[0].timer.clone();

    let mut inbox = rakka_agent_workflow::AgentRunInbox::with_clock(run_id, workflow_store, clock);
    inbox.recover().await.expect("inbox should recover");
    let duplicate = inbox
        .accept_command(
            timer_fired_command(&fired_timer, ts(500)).expect("timer command should build"),
        )
        .await
        .expect("duplicate timer command should be durable");
    assert!(duplicate.is_duplicate());
    assert_eq!(
        duplicate.duplicate_reason(),
        Some(AgentInboxDuplicateReason::MessageId)
    );
}

#[tokio::test]
async fn scanner_bounds_due_work_and_reports_late_firing() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let first_run = AgentRunId::new("run-timer-late-a");
    let second_run = AgentRunId::new("run-timer-late-b");

    put_run_in_timer_wait(&workflow, &run_store, &first_run).await;
    put_run_in_timer_wait(&workflow, &run_store, &second_run).await;

    let mut timers = AgentTimerStore::new(timer_store);
    timers
        .recover(ts(100))
        .await
        .expect("timer store should recover");
    timers
        .schedule_timer(timer(
            &workflow,
            &first_run,
            &AgentTimerId::new("timer-late-a"),
            500,
        ))
        .await
        .expect("first timer should schedule");
    timers
        .schedule_timer(timer(
            &workflow,
            &second_run,
            &AgentTimerId::new("timer-late-b"),
            600,
        ))
        .await
        .expect("second timer should schedule");

    let mut scanner = AgentTimerScanner::with_clock_and_metrics(
        workflow,
        timers,
        workflow_store,
        run_store,
        clock,
        AgentTimerScannerSettings::new(1),
        metrics.clone(),
    );
    let scan = scanner
        .scan_due()
        .await
        .expect("bounded scan should fire one timer");
    assert_eq!(scan.due_timer_count, 2);
    assert_eq!(scan.fired.len(), 1);
    assert!(scan.backpressure_limited);
    assert_eq!(scan.fired[0].late_by_ms, 400);
    assert_eq!(
        scan.fired[0].timer.timer_id,
        AgentTimerId::new("timer-late-a")
    );
}

#[tokio::test]
async fn failing_timer_does_not_stop_later_timers() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let run_missing = AgentRunId::new("run-missing");
    let run_live = AgentRunId::new("run-live");
    put_run_in_timer_wait(&workflow, &run_store, &run_live).await;
    schedule(
        &timer_store,
        timer(&workflow, &run_missing, &AgentTimerId::new("timer-a"), 400),
    )
    .await;
    schedule(
        &timer_store,
        timer(&workflow, &run_live, &AgentTimerId::new("timer-b"), 500),
    )
    .await;

    let mut scanner = AgentTimerScanner::with_clock_and_metrics(
        workflow.clone(),
        AgentTimerStore::new(timer_store.clone()),
        workflow_store,
        run_store.clone(),
        clock.clone(),
        AgentTimerScannerSettings::new(8),
        metrics.clone(),
    );
    clock.set(WorkflowTimestamp::from_millis(600));
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.fired.len(), 1);
    assert_eq!(scan.fired[0].timer.timer_id, AgentTimerId::new("timer-b"));
    assert_eq!(scan.failed.len(), 1);
    assert_eq!(scan.failed[0].timer.timer_id, AgentTimerId::new("timer-a"));
    assert_eq!(scan.failed[0].error.code(), "missing-run-state");
    assert_eq!(
        recover_run(&workflow, &run_store, &run_live).await.status,
        AgentRunStatus::Running
    );

    let again = scanner
        .scan_due()
        .await
        .expect("second pass should complete");
    assert!(again.fired.is_empty());
    assert_eq!(again.failed.len(), 1);
    assert_eq!(again.failed[0].timer.timer_id, AgentTimerId::new("timer-a"));
    assert_eq!(
        timer_status(&timer_store, "timer-a").await,
        AgentTimerStatus::Pending
    );

    let snapshot = metrics.snapshot();
    assert!(snapshot
        .observations_named(METRIC_AGENT_TIMERS)
        .iter()
        .any(
            |observation| observation.attribute("outcome") == Some("failed")
                && observation.attribute("detail") == Some("missing-run-state")
                && observation.attribute("timer_status") == Some("pending")
        ));
}

#[tokio::test]
async fn failures_never_fill_the_batch() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    for (index, due_at) in [300, 310, 320].into_iter().enumerate() {
        schedule(
            &timer_store,
            timer(
                &workflow,
                &AgentRunId::new(format!("run-missing-{index}")),
                &AgentTimerId::new(format!("timer-missing-{index}")),
                due_at,
            ),
        )
        .await;
    }
    for (index, due_at) in [400, 410].into_iter().enumerate() {
        let run_id = AgentRunId::new(format!("run-live-{index}"));
        put_run_in_timer_wait(&workflow, &run_store, &run_id).await;
        schedule(
            &timer_store,
            timer(
                &workflow,
                &run_id,
                &AgentTimerId::new(format!("timer-live-{index}")),
                due_at,
            ),
        )
        .await;
    }

    let mut scanner = scanner(
        &workflow,
        &timer_store,
        &workflow_store,
        &run_store,
        &clock,
        2,
    );
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.fired.len(), 2);
    assert_eq!(scan.failed.len(), 3);
    assert_eq!(scan.due_timer_count, 5);
    assert!(!scan.backpressure_limited);
}

#[tokio::test]
async fn long_lived_scanner_reads_timers_scheduled_after_its_first_pass() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let runs = ["run-a", "run-b", "run-c"].map(AgentRunId::new);
    for run_id in &runs {
        put_run_in_timer_wait(&workflow, &run_store, run_id).await;
    }
    schedule(
        &timer_store,
        timer(&workflow, &runs[0], &AgentTimerId::new("timer-a"), 300),
    )
    .await;
    schedule(
        &timer_store,
        timer(&workflow, &runs[2], &AgentTimerId::new("timer-c"), 700),
    )
    .await;

    let mut scanner = scanner(
        &workflow,
        &timer_store,
        &workflow_store,
        &run_store,
        &clock,
        8,
    );
    clock.set(WorkflowTimestamp::from_millis(200));
    let first = scanner
        .scan_due()
        .await
        .expect("first pass should complete");
    assert!(first.fired.is_empty());

    schedule(
        &timer_store,
        timer(&workflow, &runs[1], &AgentTimerId::new("timer-b"), 400),
    )
    .await;

    clock.set(WorkflowTimestamp::from_millis(500));
    let second = scanner
        .scan_due()
        .await
        .expect("second pass should complete");
    assert!(second.failed.is_empty());
    assert_eq!(
        second
            .fired
            .iter()
            .map(|firing| firing.timer.timer_id.as_str())
            .collect::<Vec<_>>(),
        vec!["timer-a", "timer-b"]
    );

    clock.set(WorkflowTimestamp::from_millis(800));
    let third = scanner
        .scan_due()
        .await
        .expect("third pass should complete");
    assert_eq!(third.fired.len(), 1);
    assert_eq!(third.fired[0].timer.timer_id, AgentTimerId::new("timer-c"));
    for run_id in &runs {
        assert_eq!(
            recover_run(&workflow, &run_store, run_id).await.status,
            AgentRunStatus::Running
        );
    }
}

#[tokio::test]
async fn other_workflow_timers_are_left_alone() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let run_live = AgentRunId::new("run-live");
    put_run_in_timer_wait(&workflow, &run_store, &run_live).await;
    schedule(
        &timer_store,
        timer_for(
            &AgentWorkflowId::new("workflow-other"),
            &AgentRunId::new("run-other"),
            &AgentTimerId::new("timer-other"),
            300,
        ),
    )
    .await;
    schedule(
        &timer_store,
        timer(&workflow, &run_live, &AgentTimerId::new("timer-live"), 400),
    )
    .await;

    let mut scanner = scanner(
        &workflow,
        &timer_store,
        &workflow_store,
        &run_store,
        &clock,
        1,
    );
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.fired.len(), 1);
    assert_eq!(
        scan.fired[0].timer.timer_id,
        AgentTimerId::new("timer-live")
    );
    assert!(scan.failed.is_empty());
    assert_eq!(scan.due_timer_count, 1);
    assert_eq!(
        timer_status(&timer_store, "timer-other").await,
        AgentTimerStatus::Pending
    );
}

#[tokio::test]
async fn missing_run_timer_writes_no_inbox_entry() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let run_missing = AgentRunId::new("run-missing");
    schedule(
        &timer_store,
        timer(
            &workflow,
            &run_missing,
            &AgentTimerId::new("timer-missing"),
            300,
        ),
    )
    .await;

    let mut scanner = scanner(
        &workflow,
        &timer_store,
        &workflow_store,
        &run_store,
        &clock,
        8,
    );
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.failed.len(), 1);

    let mut inbox = AgentRunInbox::with_clock(run_missing, workflow_store, clock);
    let state = inbox.recover().await.expect("inbox should recover");
    assert!(state
        .inbox_entry(&WorkflowMessageId::new("timer-fired:timer-missing"))
        .is_none());
}

#[tokio::test]
async fn run_on_another_definition_version_fails_every_pass() {
    let workflow = workflow();
    let mut scanner_workflow = workflow.clone();
    scanner_workflow.definition_version = WorkflowDefinitionVersion::new("v2");
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let run_id = AgentRunId::new("run-v1");
    put_run_in_timer_wait(&workflow, &run_store, &run_id).await;
    schedule(
        &timer_store,
        timer(&workflow, &run_id, &AgentTimerId::new("timer-v1"), 300),
    )
    .await;

    let mut scanner = scanner(
        &scanner_workflow,
        &timer_store,
        &workflow_store,
        &run_store,
        &clock,
        8,
    );
    for _ in 0..2 {
        let scan = scanner.scan_due().await.expect("pass should complete");
        assert!(scan.fired.is_empty());
        assert_eq!(scan.failed.len(), 1);
        assert_eq!(scan.failed[0].error.code(), "workflow-mismatch");
    }
    assert_eq!(
        timer_status(&timer_store, "timer-v1").await,
        AgentTimerStatus::Pending
    );
    assert_eq!(
        recover_run(&workflow, &run_store, &run_id).await.status,
        AgentRunStatus::WaitingForTimer
    );
    let mut inbox = AgentRunInbox::with_clock(run_id, workflow_store, clock);
    let state = inbox.recover().await.expect("inbox should recover");
    assert_eq!(state.recoverable_inbox().len(), 1);
}

fn scanner(
    workflow: &AgentWorkflow,
    timer_store: &TimerStoreBackend,
    workflow_store: &WorkflowStore,
    run_store: &RunStore,
    clock: &ManualWorkflowClock,
    max_batch_size: usize,
) -> AgentTimerScanner<TimerStoreBackend, WorkflowStore, RunStore, ManualWorkflowClock> {
    AgentTimerScanner::with_clock(
        workflow.clone(),
        AgentTimerStore::new(timer_store.clone()),
        workflow_store.clone(),
        run_store.clone(),
        clock.clone(),
        AgentTimerScannerSettings::new(max_batch_size),
    )
}

async fn schedule<Store>(timer_store: &Store, entry: AgentTimerEntry)
where
    Store: DurableStateStore<AgentTimerStoreState>,
{
    let mut timers = AgentTimerStore::new(timer_store.clone());
    timers
        .recover(ts(100))
        .await
        .expect("timer store should recover");
    timers
        .schedule_timer(entry)
        .await
        .expect("timer should schedule");
}

async fn timer_status<Store>(timer_store: &Store, timer_id: &str) -> AgentTimerStatus
where
    Store: DurableStateStore<AgentTimerStoreState>,
{
    let mut timers = AgentTimerStore::new(timer_store.clone());
    timers
        .recover(ts(0))
        .await
        .expect("timer store should recover")
        .timer(&AgentTimerId::new(timer_id))
        .expect("timer should exist")
        .status
}

async fn put_run_in_timer_wait(workflow: &AgentWorkflow, store: &RunStore, run_id: &AgentRunId) {
    let mut runner = AgentStepRunner::new(workflow.clone(), run_id.clone(), store.clone());
    runner.recover().await.expect("runner should recover");
    runner
        .start(accepted_run_state(
            workflow,
            run_id,
            AgentStepId::new("plan"),
        ))
        .await
        .expect("run should start");
    runner
        .begin_step(ts(200))
        .await
        .expect("run should begin step");
    runner
        .wait(AgentRunWaitReason::Timer, ts(250))
        .await
        .expect("run should wait for timer");
}

async fn recover_run(
    workflow: &AgentWorkflow,
    store: &RunStore,
    run_id: &AgentRunId,
) -> AgentRunState {
    let mut runner = AgentStepRunner::new(workflow.clone(), run_id.clone(), store.clone());
    runner.recover().await.expect("runner should recover");
    runner
        .state()
        .expect("runner state should be readable")
        .cloned()
        .expect("run state should exist")
}

fn timer(
    workflow: &AgentWorkflow,
    run_id: &AgentRunId,
    timer_id: &AgentTimerId,
    due_at: u64,
) -> AgentTimerEntry {
    timer_for(&workflow.workflow_id, run_id, timer_id, due_at)
}

fn timer_for(
    workflow_id: &AgentWorkflowId,
    run_id: &AgentRunId,
    timer_id: &AgentTimerId,
    due_at: u64,
) -> AgentTimerEntry {
    AgentTimerEntry::new(
        timer_id.clone(),
        workflow_id.clone(),
        run_id.clone(),
        AgentTenantId::new("tenant-timer"),
        ts(due_at),
        AgentDurabilityMetadata::new(
            AgentDeduplicationKey::new(format!("timer:{}", timer_id.as_str())),
            AgentCausationId::new(format!("cause:{}", timer_id.as_str())),
            AgentCorrelationId::new(format!("corr:{}", timer_id.as_str())),
        ),
        ts(100),
    )
    .expect("timer entry should be valid")
    .policy(
        AgentTimerPolicy::new()
            .policy_name("step-timeout")
            .max_lateness_ms(1_000),
    )
    .expect("timer policy should be valid")
}

fn workflow() -> AgentWorkflow {
    AgentWorkflow {
        workflow_id: AgentWorkflowId::new("workflow-timer"),
        workflow_type: "timer".to_string(),
        definition_version: WorkflowDefinitionVersion::new("v1"),
        state_schema_version: StateSchemaVersion::new(1),
        display_name: Some("Timer workflow".to_string()),
        status_labels: vec![
            AgentRunStatus::Accepted.as_label().to_string(),
            AgentRunStatus::Running.as_label().to_string(),
            AgentRunStatus::WaitingForTimer.as_label().to_string(),
        ],
        command_types: vec![
            rakka_agent_workflow::AgentCommandKind::StartRun
                .type_name()
                .to_string(),
            rakka_agent_workflow::AgentCommandKind::TimerFired {
                timer_id: "timer".to_string(),
            }
            .type_name()
            .to_string(),
        ],
        steps: vec![AgentStep {
            step_id: AgentStepId::new("plan"),
            kind: AgentStepKind::Planner,
            display_name: Some("Plan".to_string()),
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

fn accepted_run_state(
    workflow: &AgentWorkflow,
    run_id: &AgentRunId,
    first_step_id: AgentStepId,
) -> AgentRunState {
    AgentRunState {
        run_id: run_id.clone(),
        workflow_id: workflow.workflow_id.clone(),
        tenant: Some(AgentTenantId::new("tenant-timer")),
        definition_version: workflow.definition_version.clone(),
        state_schema_version: workflow.state_schema_version,
        graph_state: None,
        status: AgentRunStatus::Accepted,
        current_step_id: Some(first_step_id),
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

const fn ts(millis: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(millis)
}
