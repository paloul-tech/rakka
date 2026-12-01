//! Durable timer model tests.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rakka_agent_workflow::{
    agent_timer_store_persistence_id, timer_fired_command, AgentCausationId, AgentCorrelationId,
    AgentDeduplicationKey, AgentDurabilityMetadata, AgentInboxDuplicateReason, AgentRunId,
    AgentRunInbox, AgentRunState, AgentRunStatus, AgentRunTransitionKind, AgentRunWaitReason,
    AgentStatePayload, AgentStep, AgentStepId, AgentStepKind, AgentStepRunner, AgentTenantId,
    AgentTimerEntry, AgentTimerId, AgentTimerPolicy, AgentTimerScanner, AgentTimerScannerSettings,
    AgentTimerStatus, AgentTimerStore, AgentTimerStoreState, AgentTimestampMillis, AgentWorkflow,
    AgentWorkflowId, StateSchemaVersion, WorkflowDefinitionVersion, METRIC_AGENT_TIMERS,
};
use rakka_core::InMemoryMetricsRecorder;
use rakka_persistence::{
    DurableError, DurableStateStore, InMemoryDurableStateStore, PersistenceId, Revision,
    StateRecord, StoreFuture,
};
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

#[tokio::test]
async fn lost_mark_is_retried_on_a_fresh_record() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = FailingCasStore::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    put_two_waiting_timers(&workflow, &run_store, &timer_store).await;
    let mut scanner = scanner_over(&workflow, &timer_store, &workflow_store, &run_store, &clock);

    // The graph bridge schedules a timer just before the scanner's first
    // mark, so that mark loses its compare-and-set for real.
    timer_store.schedule_before_next_cas(timer(
        &workflow,
        &AgentRunId::new("run-later"),
        &AgentTimerId::new("timer-later"),
        10_000,
    ));
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert!(scan.failed.is_empty());
    assert_eq!(scan.fired.len(), 2);
    assert_eq!(
        timer_status(&timer_store, "timer-later").await,
        AgentTimerStatus::Pending
    );
    assert_eq!(
        timer_status(&timer_store, "timer-a").await,
        AgentTimerStatus::Fired
    );
    assert_eq!(
        timer_status(&timer_store, "timer-b").await,
        AgentTimerStatus::Fired
    );
}

#[tokio::test]
async fn twice_lost_mark_is_a_failure_and_the_pass_goes_on() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = FailingCasStore::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    put_two_waiting_timers(&workflow, &run_store, &timer_store).await;
    let mut scanner = scanner_over(&workflow, &timer_store, &workflow_store, &run_store, &clock);

    timer_store.arm(0, 2);
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert_eq!(scan.failed.len(), 1);
    assert_eq!(scan.failed[0].timer.timer_id, AgentTimerId::new("timer-a"));
    assert_eq!(scan.fired.len(), 1);
    assert_eq!(scan.fired[0].timer.timer_id, AgentTimerId::new("timer-b"));
    assert_eq!(
        recover_run(&workflow, &run_store, &AgentRunId::new("run-a"))
            .await
            .status,
        AgentRunStatus::Running
    );
    assert_eq!(
        timer_status(&timer_store, "timer-a").await,
        AgentTimerStatus::Pending
    );

    let next = scanner.scan_due().await.expect("next pass should complete");
    assert!(next.failed.is_empty());
    assert_eq!(next.fired.len(), 1);
    assert_eq!(next.fired[0].timer.timer_id, AgentTimerId::new("timer-a"));
    assert!(next.fired[0].transition.is_none());
    assert!(next.fired[0].inbox_acceptance.is_duplicate());
    assert_eq!(
        timer_status(&timer_store, "timer-a").await,
        AgentTimerStatus::Fired
    );
}

#[tokio::test]
async fn timer_marked_by_another_writer_is_not_a_failure() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = FailingCasStore::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let run_id = AgentRunId::new("run-a");
    put_run_in_timer_wait(&workflow, &run_store, &run_id).await;
    schedule(
        &timer_store,
        timer(&workflow, &run_id, &AgentTimerId::new("timer-a"), 400),
    )
    .await;
    let mut scanner = scanner_over(&workflow, &timer_store, &workflow_store, &run_store, &clock);

    let before = timer_store.revision().await;
    timer_store.mark_fired_before_next_cas(AgentTimerId::new("timer-a"));
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert!(scan.failed.is_empty());
    assert_eq!(scan.fired.len(), 1);
    assert_eq!(scan.fired[0].timer.status, AgentTimerStatus::Fired);
    assert_eq!(timer_store.revision().await, before.next());
}

#[tokio::test]
async fn timer_whose_run_another_writer_resumed_is_not_a_failure() {
    let workflow = workflow();
    let run_store = ResumingRunStore::new();
    let workflow_store = WorkflowStore::new();
    let timer_store = TimerStoreBackend::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(900));
    let run_id = AgentRunId::new("run-a");
    put_run_in_timer_wait(&workflow, &run_store, &run_id).await;
    schedule(
        &timer_store,
        timer(&workflow, &run_id, &AgentTimerId::new("timer-a"), 400),
    )
    .await;
    let mut scanner = AgentTimerScanner::with_clock(
        workflow.clone(),
        AgentTimerStore::new(timer_store.clone()),
        workflow_store,
        run_store.clone(),
        clock,
        AgentTimerScannerSettings::new(8),
    );

    // Another scanner resumes the run between this scanner's read and its resume.
    run_store.resume_before_next_cas(workflow.clone(), run_id.clone());
    let scan = scanner.scan_due().await.expect("pass should complete");
    assert!(scan.failed.is_empty());
    assert_eq!(scan.fired.len(), 1);
    assert!(scan.fired[0].transition.is_none());
    assert_eq!(
        timer_status(&timer_store, "timer-a").await,
        AgentTimerStatus::Fired
    );
    assert_eq!(
        recover_run(&workflow, &run_store, &run_id).await.status,
        AgentRunStatus::Running
    );
}

/// Run store for tests: delegates to an in-memory store, and can let another
/// runner resume a run just before the next compare-and-set.
#[derive(Clone)]
struct ResumingRunStore {
    inner: RunStore,
    resume: Arc<Mutex<Option<(AgentWorkflow, AgentRunId)>>>,
}

impl ResumingRunStore {
    fn new() -> Self {
        Self {
            inner: RunStore::new(),
            resume: Arc::new(Mutex::new(None)),
        }
    }

    fn resume_before_next_cas(&self, workflow: AgentWorkflow, run_id: AgentRunId) {
        *self.resume.lock().expect("lock") = Some((workflow, run_id));
    }
}

impl DurableStateStore<AgentRunState> for ResumingRunStore {
    fn backend_name(&self) -> &'static str {
        "resuming-run-store"
    }

    fn load<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
    ) -> StoreFuture<'a, Option<StateRecord<AgentRunState>>> {
        self.inner.load(persistence_id)
    }

    fn compare_and_set<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
        state: AgentRunState,
    ) -> StoreFuture<'a, StateRecord<AgentRunState>> {
        Box::pin(async move {
            let resume = self.resume.lock().expect("lock").take();
            if let Some((workflow, run_id)) = resume {
                let mut other = AgentStepRunner::new(workflow, run_id, self.inner.clone());
                other.recover().await.expect("other runner should recover");
                other
                    .resume(ts(800))
                    .await
                    .expect("other runner should resume");
            }
            self.inner
                .compare_and_set(persistence_id, expected_revision, state)
                .await
        })
    }

    fn delete<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
    ) -> StoreFuture<'a, Revision> {
        self.inner.delete(persistence_id, expected_revision)
    }
}

async fn put_two_waiting_timers(
    workflow: &AgentWorkflow,
    run_store: &RunStore,
    timer_store: &FailingCasStore,
) {
    for (name, due_at) in [("a", 400), ("b", 500)] {
        let run_id = AgentRunId::new(format!("run-{name}"));
        put_run_in_timer_wait(workflow, run_store, &run_id).await;
        schedule(
            timer_store,
            timer(
                workflow,
                &run_id,
                &AgentTimerId::new(format!("timer-{name}")),
                due_at,
            ),
        )
        .await;
    }
}

fn scanner_over(
    workflow: &AgentWorkflow,
    timer_store: &FailingCasStore,
    workflow_store: &WorkflowStore,
    run_store: &RunStore,
    clock: &ManualWorkflowClock,
) -> AgentTimerScanner<FailingCasStore, WorkflowStore, RunStore, ManualWorkflowClock> {
    AgentTimerScanner::with_clock(
        workflow.clone(),
        AgentTimerStore::new(timer_store.clone()),
        workflow_store.clone(),
        run_store.clone(),
        clock.clone(),
        AgentTimerScannerSettings::new(8),
    )
}

/// Timer store for tests: delegates to an in-memory store, and can fail
/// upcoming compare-and-sets or let another writer write just before the
/// next one.
#[derive(Clone)]
struct FailingCasStore {
    inner: TimerStoreBackend,
    skip: Arc<AtomicUsize>,
    fail: Arc<AtomicUsize>,
    foreign_write: Arc<Mutex<Option<ForeignWrite>>>,
}

/// A write another handle makes just before the next compare-and-set.
enum ForeignWrite {
    MarkFired(AgentTimerId),
    Schedule(Box<AgentTimerEntry>),
}

impl FailingCasStore {
    fn new() -> Self {
        Self {
            inner: TimerStoreBackend::new(),
            skip: Arc::new(AtomicUsize::new(0)),
            fail: Arc::new(AtomicUsize::new(0)),
            foreign_write: Arc::new(Mutex::new(None)),
        }
    }

    /// Lets the next `skip` compare-and-sets through, then fails the next `fail`.
    fn arm(&self, skip: usize, fail: usize) {
        self.skip.store(skip, Ordering::SeqCst);
        self.fail.store(fail, Ordering::SeqCst);
    }

    /// On the next compare-and-set, another handle marks `timer_id` fired
    /// first, so the delegated write loses its compare-and-set.
    fn mark_fired_before_next_cas(&self, timer_id: AgentTimerId) {
        *self.foreign_write.lock().expect("lock") = Some(ForeignWrite::MarkFired(timer_id));
    }

    /// On the next compare-and-set, another handle schedules `entry` first,
    /// so the delegated write loses its compare-and-set.
    fn schedule_before_next_cas(&self, entry: AgentTimerEntry) {
        *self.foreign_write.lock().expect("lock") = Some(ForeignWrite::Schedule(Box::new(entry)));
    }

    async fn revision(&self) -> Revision {
        self.inner
            .load(&agent_timer_store_persistence_id())
            .await
            .expect("timer store should load")
            .expect("timer store should exist")
            .revision
    }
}

impl DurableStateStore<AgentTimerStoreState> for FailingCasStore {
    fn backend_name(&self) -> &'static str {
        "failing-cas"
    }

    fn load<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
    ) -> StoreFuture<'a, Option<StateRecord<AgentTimerStoreState>>> {
        self.inner.load(persistence_id)
    }

    fn compare_and_set<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
        state: AgentTimerStoreState,
    ) -> StoreFuture<'a, StateRecord<AgentTimerStoreState>> {
        Box::pin(async move {
            let foreign = self.foreign_write.lock().expect("lock").take();
            if let Some(write) = foreign {
                let mut other = AgentTimerStore::new(self.inner.clone());
                other
                    .recover(ts(0))
                    .await
                    .expect("other handle should recover");
                match write {
                    ForeignWrite::MarkFired(timer_id) => {
                        other
                            .mark_fired(&timer_id, ts(1))
                            .await
                            .expect("other handle should mark");
                    }
                    ForeignWrite::Schedule(entry) => {
                        other
                            .schedule_timer(*entry)
                            .await
                            .expect("other handle should schedule");
                    }
                }
            }
            if self.skip.load(Ordering::SeqCst) > 0 {
                self.skip.fetch_sub(1, Ordering::SeqCst);
            } else if self.fail.load(Ordering::SeqCst) > 0 {
                self.fail.fetch_sub(1, Ordering::SeqCst);
                return Err(DurableError::store(
                    "failing-cas",
                    "injected compare-and-set failure",
                ));
            }
            self.inner
                .compare_and_set(persistence_id, expected_revision, state)
                .await
        })
    }

    fn delete<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
    ) -> StoreFuture<'a, Revision> {
        self.inner.delete(persistence_id, expected_revision)
    }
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

async fn put_run_in_timer_wait<S>(workflow: &AgentWorkflow, store: &S, run_id: &AgentRunId)
where
    S: DurableStateStore<AgentRunState>,
{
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

async fn recover_run<S>(workflow: &AgentWorkflow, store: &S, run_id: &AgentRunId) -> AgentRunState
where
    S: DurableStateStore<AgentRunState>,
{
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
