//! Durable human checkpoint facade tests.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use rakka_agent_workflow::{
    AgentCausationId, AgentCommandId, AgentCommandMetadata, AgentCorrelationId,
    AgentDeduplicationKey, AgentDurabilityMetadata, AgentEffectId, AgentEffectKind,
    AgentEffectTarget, AgentHumanApprovalRequest, AgentHumanCheckpointError,
    AgentHumanCheckpointRuntime, AgentHumanDecisionSubmission, AgentIdempotencyKey,
    AgentInboxDuplicateReason, AgentRunActorSnapshot, AgentRunId, AgentRunInbox, AgentRunState,
    AgentRunStatus, AgentRunTransitionKind, AgentStatePayload, AgentStep, AgentStepId,
    AgentStepKind, AgentStepRunner, AgentTenantId, AgentTimestampMillis, AgentWorkflow,
    AgentWorkflowId, AgentWorkflowSnapshotRegistry, ArtifactKind, ArtifactRef, HumanCheckpoint,
    HumanCheckpointId, HumanCheckpointStatus, HumanDecisionOption, PrincipalRef, RedactionStatus,
    StateSchemaVersion, WorkflowDefinitionVersion, METRIC_AGENT_HUMAN_WAIT_LATENCY_MS,
};
use rakka_core::InMemoryMetricsRecorder;
use rakka_persistence::{
    DurableError, DurableState, DurableStateStore, InMemoryDurableStateStore, PersistenceId,
    Revision, StateRecord, StoreFuture,
};
use rakka_workflow::{
    InboxEntry, InboxStatus, ManualWorkflowClock, OutboxStatus, WorkflowMessageId, WorkflowState,
    WorkflowTimestamp,
};

type RunStore = InMemoryDurableStateStore<AgentRunState>;
type WorkflowStore = InMemoryDurableStateStore<WorkflowState>;

#[tokio::test]
async fn checkpoint_opens_schedules_approval_and_decision_resumes_run() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let run_id = AgentRunId::new("run-human-approval");
    start_running_run(&workflow, &run_store, &run_id).await;

    let checkpoint = checkpoint("checkpoint-approval", 500);
    let mut runtime = runtime(
        workflow.clone(),
        run_id.clone(),
        run_store.clone(),
        workflow_store.clone(),
        clock.clone(),
        metrics.clone(),
    );
    let opening = runtime
        .open_checkpoint(approval_request(&checkpoint, "effect-human-approval"))
        .await
        .expect("checkpoint should open");

    assert_eq!(
        opening.transition.kind,
        AgentRunTransitionKind::WaitForHuman
    );
    assert_eq!(
        opening.transition.next_status,
        AgentRunStatus::WaitingForHuman
    );
    assert!(opening.outbox_acceptance.is_scheduled());
    assert_eq!(
        opening.approval_effect.kind,
        AgentEffectKind::HumanApprovalRequest
    );

    let mut inbox =
        AgentRunInbox::with_clock(run_id.clone(), workflow_store.clone(), clock.clone());
    inbox.recover().await.expect("inbox should recover");
    let due = inbox.due_effects().expect("approval effect should be due");
    assert_eq!(due.len(), 1);
    assert_eq!(
        due[0].effect.effect_id,
        AgentEffectId::new("effect-human-approval")
    );
    assert_eq!(due[0].entry.status(), OutboxStatus::Pending);

    let waiting = recover_run(&workflow, &run_store, &run_id).await;
    assert_eq!(waiting.status, AgentRunStatus::WaitingForHuman);
    assert_eq!(
        waiting.pending_human_checkpoint,
        Some(HumanCheckpointId::new("checkpoint-approval"))
    );
    assert_eq!(waiting.checkpoints[0].status, HumanCheckpointStatus::Open);

    clock.set(WorkflowTimestamp::from_millis(700));
    let submission = decision_submission(
        &workflow,
        &run_id,
        "decision-approval",
        "checkpoint-approval",
        "approve",
        HumanCheckpointStatus::Approved,
        700,
    );
    let decision = runtime
        .submit_decision(submission.clone())
        .await
        .expect("decision should be accepted and resume run");
    assert!(decision.inbox_acceptance.is_accepted());
    let transition = decision
        .transition
        .as_ref()
        .expect("accepted decision should resume");
    assert_eq!(transition.kind, AgentRunTransitionKind::Resume);
    assert_eq!(
        transition.previous_status,
        Some(AgentRunStatus::WaitingForHuman)
    );
    assert_eq!(transition.next_status, AgentRunStatus::Running);
    assert_eq!(
        decision
            .checkpoint
            .as_ref()
            .expect("resolved checkpoint should be returned")
            .status,
        HumanCheckpointStatus::Approved
    );

    let duplicate = runtime
        .submit_decision(submission)
        .await
        .expect("duplicate decision should be deduplicated");
    assert!(duplicate.inbox_acceptance.is_duplicate());
    assert_eq!(
        duplicate.inbox_acceptance.duplicate_reason(),
        Some(AgentInboxDuplicateReason::MessageId)
    );
    assert!(duplicate.transition.is_none());
    assert_eq!(
        duplicate
            .checkpoint
            .as_ref()
            .expect("a duplicate carries the checkpoint as the run holds it")
            .status,
        HumanCheckpointStatus::Approved
    );

    let resumed = recover_run(&workflow, &run_store, &run_id).await;
    assert_eq!(resumed.status, AgentRunStatus::Running);
    assert_eq!(resumed.pending_human_checkpoint, None);
    assert_eq!(
        resumed.checkpoints[0].status,
        HumanCheckpointStatus::Approved
    );

    assert_eq!(
        metrics
            .snapshot()
            .observations_named(METRIC_AGENT_HUMAN_WAIT_LATENCY_MS)
            .len(),
        1
    );
}

#[tokio::test]
async fn overdue_checkpoint_can_escalate_and_still_accept_decision() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let run_id = AgentRunId::new("run-human-escalation");
    start_running_run(&workflow, &run_store, &run_id).await;

    let checkpoint = checkpoint("checkpoint-escalate", 150);
    let mut runtime = runtime(
        workflow.clone(),
        run_id.clone(),
        run_store.clone(),
        workflow_store,
        clock.clone(),
        metrics,
    );
    runtime
        .open_checkpoint(approval_request(&checkpoint, "effect-human-escalate"))
        .await
        .expect("checkpoint should open");

    clock.set(WorkflowTimestamp::from_millis(200));
    let overdue = runtime
        .overdue_checkpoints(ts(200))
        .await
        .expect("overdue checkpoint should be discoverable");
    assert_eq!(overdue.len(), 1);
    assert_eq!(overdue[0].checkpoint_id, checkpoint.checkpoint_id);

    let escalated = runtime
        .escalate_checkpoint(&HumanCheckpointId::new("checkpoint-escalate"))
        .await
        .expect("checkpoint should escalate");
    assert_eq!(
        escalated.next_status,
        AgentRunStatus::WaitingForHuman,
        "escalation should not occupy or resume the run"
    );
    assert_eq!(
        escalated.state.checkpoints[0].status,
        HumanCheckpointStatus::Escalated
    );

    let submission = decision_submission(
        &workflow,
        &run_id,
        "decision-escalated",
        "checkpoint-escalate",
        "reject",
        HumanCheckpointStatus::Rejected,
        250,
    );
    let decision = runtime
        .submit_decision(submission)
        .await
        .expect("escalated checkpoint should still accept a decision");
    assert_eq!(
        decision
            .checkpoint
            .expect("checkpoint should resolve")
            .status,
        HumanCheckpointStatus::Rejected
    );
}

#[tokio::test]
async fn human_checkpoint_snapshot_reports_waiting_runs() {
    let workflow = workflow();
    let run_store = RunStore::new();
    let workflow_store = WorkflowStore::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let run_id = AgentRunId::new("run-human-snapshot");
    start_running_run(&workflow, &run_store, &run_id).await;

    let checkpoint = checkpoint("checkpoint-snapshot", 500);
    let mut runtime = runtime(
        workflow.clone(),
        run_id.clone(),
        run_store.clone(),
        workflow_store,
        clock,
        metrics,
    );
    let opening = runtime
        .open_checkpoint(approval_request(&checkpoint, "effect-human-snapshot"))
        .await
        .expect("checkpoint should open");

    let registry = AgentWorkflowSnapshotRegistry::new();
    registry.record_run_actor_snapshot(&AgentRunActorSnapshot {
        run_id: run_id.clone(),
        run_state: Some(opening.transition.state),
        graph: None,
        recoverable_command_count: 0,
        due_effect_count: 1,
    });

    let snapshot = registry.human_checkpoint_snapshot();
    assert_eq!(snapshot.observed_run_count(), 1);
    assert_eq!(snapshot.waiting_run_count(), 1);
    assert_eq!(snapshot.open_checkpoint_count(), 1);
    assert_eq!(snapshot.due_checkpoint_count(), 1);
    assert_eq!(snapshot.sampled_runs().len(), 1);
    assert_eq!(
        snapshot.sampled_runs()[0].pending_checkpoint_id(),
        Some("checkpoint-snapshot")
    );
}

#[tokio::test]
async fn decision_not_offered_records_nothing_and_corrected_resend_applies() {
    let mut f = opened(
        RunStore::new(),
        WorkflowStore::new(),
        checkpoint("checkpoint-approval", 500),
    )
    .await;
    let error = f
        .runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-approval",
            "maybe",
            HumanCheckpointStatus::Approved,
        ))
        .await
        .expect_err("maybe is not offered");
    assert_eq!(error.code(), "invalid-human-decision");
    assert!(f.inbox_entry("decision-1").await.is_none());

    let applied = f
        .runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-approval",
            "approve",
            HumanCheckpointStatus::Approved,
        ))
        .await
        .expect("corrected resend applies");
    assert!(applied.inbox_acceptance.is_accepted());
    assert!(applied.transition.is_some());
}

#[tokio::test]
async fn missing_required_comment_records_nothing_and_resend_with_comment_applies() {
    let mut commented = checkpoint("checkpoint-comment", 500);
    commented.available_decisions[1].requires_comment = true;
    let mut f = opened(RunStore::new(), WorkflowStore::new(), commented).await;
    let error = f
        .runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-comment",
            "reject",
            HumanCheckpointStatus::Rejected,
        ))
        .await
        .expect_err("reject requires a comment");
    assert_eq!(error.code(), "invalid-human-decision");
    assert!(f.inbox_entry("decision-1").await.is_none());

    let applied = f
        .runtime
        .submit_decision(
            f.submission(
                "decision-1",
                "checkpoint-comment",
                "reject",
                HumanCheckpointStatus::Rejected,
            )
            .payload_ref(comment_artifact()),
        )
        .await
        .expect("resend with a comment applies");
    assert!(applied.inbox_acceptance.is_accepted());
    assert!(applied.transition.is_some());
}

#[tokio::test]
async fn decision_for_resolved_checkpoint_records_nothing() {
    let mut f = opened(
        RunStore::new(),
        WorkflowStore::new(),
        checkpoint("checkpoint-approval", 500),
    )
    .await;
    f.runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-approval",
            "approve",
            HumanCheckpointStatus::Approved,
        ))
        .await
        .expect("first decision applies");
    let error = f
        .runtime
        .submit_decision(f.submission(
            "decision-2",
            "checkpoint-approval",
            "reject",
            HumanCheckpointStatus::Rejected,
        ))
        .await
        .expect_err("the checkpoint is already resolved");
    assert_eq!(error.code(), "invalid-human-decision");
    assert!(f.inbox_entry("decision-2").await.is_none());
}

#[tokio::test]
async fn decision_for_run_not_waiting_records_nothing() {
    let mut f = opened(
        RunStore::new(),
        WorkflowStore::new(),
        checkpoint("checkpoint-approval", 500),
    )
    .await;
    let mut runner =
        AgentStepRunner::new(f.workflow.clone(), f.run_id.clone(), f.run_store.clone());
    runner.recover().await.expect("runner should recover");
    runner
        .request_cancellation("operator-cancel", None, ts(600))
        .await
        .expect("run should move to cancelling");

    let error = f
        .runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-approval",
            "approve",
            HumanCheckpointStatus::Approved,
        ))
        .await
        .expect_err("the run no longer waits for a human");
    assert!(matches!(error, AgentHumanCheckpointError::RunEngine { .. }));
    assert!(f.inbox_entry("decision-1").await.is_none());
}

#[tokio::test]
async fn decision_for_run_without_state_records_nothing() {
    let f_workflow = workflow();
    let run_id = AgentRunId::new("run-without-state");
    let workflow_store = WorkflowStore::new();
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(700));
    let mut runtime = runtime(
        f_workflow.clone(),
        run_id.clone(),
        RunStore::new(),
        workflow_store.clone(),
        clock.clone(),
        Arc::new(InMemoryMetricsRecorder::new()),
    );
    let error = runtime
        .submit_decision(decision_submission(
            &f_workflow,
            &run_id,
            "decision-1",
            "checkpoint-approval",
            "approve",
            HumanCheckpointStatus::Approved,
            700,
        ))
        .await
        .expect_err("the run has no state");
    assert_eq!(error.code(), "missing-run-state");
    assert!(inbox_entry(&workflow_store, &clock, &run_id, "decision-1")
        .await
        .is_none());
}

#[tokio::test]
async fn applied_decision_entry_is_marked_completed() {
    let mut f = opened(
        RunStore::new(),
        WorkflowStore::new(),
        checkpoint("checkpoint-approval", 500),
    )
    .await;
    f.runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-approval",
            "approve",
            HumanCheckpointStatus::Approved,
        ))
        .await
        .expect("decision applies");
    assert_eq!(
        f.inbox_entry("decision-1")
            .await
            .expect("entry should exist")
            .status(),
        InboxStatus::Completed
    );
}

#[tokio::test]
async fn failed_completion_mark_still_reports_applied_decision() {
    let workflow_store = FailingCasStore::<WorkflowState>::new();
    let mut f = opened(
        RunStore::new(),
        workflow_store.clone(),
        checkpoint("checkpoint-approval", 500),
    )
    .await;
    // The accept passes; the mark and its retry fail.
    workflow_store.arm(1, 2);
    let applied = f
        .runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-approval",
            "approve",
            HumanCheckpointStatus::Approved,
        ))
        .await
        .expect("the decision applies even when its mark fails");
    assert!(applied.transition.is_some());
    assert_eq!(f.run().await.status, AgentRunStatus::Running);
    assert_eq!(
        f.inbox_entry("decision-1")
            .await
            .expect("entry should exist")
            .status(),
        InboxStatus::Pending
    );

    let workflow_store = FailingCasStore::<WorkflowState>::new();
    let mut f = opened(
        RunStore::new(),
        workflow_store.clone(),
        checkpoint("checkpoint-approval", 500),
    )
    .await;
    // The accept passes; the mark fails once and its retry marks it.
    workflow_store.arm(1, 1);
    f.runtime
        .submit_decision(f.submission(
            "decision-1",
            "checkpoint-approval",
            "approve",
            HumanCheckpointStatus::Approved,
        ))
        .await
        .expect("decision applies");
    assert_eq!(
        f.inbox_entry("decision-1")
            .await
            .expect("entry should exist")
            .status(),
        InboxStatus::Completed
    );
}

/// Store for tests: delegates to an in-memory store, and can fail upcoming
/// compare-and-sets without touching it.
#[derive(Clone)]
struct FailingCasStore<S>
where
    S: DurableState,
{
    inner: InMemoryDurableStateStore<S>,
    skip: Arc<AtomicUsize>,
    fail: Arc<AtomicUsize>,
}

impl<S> FailingCasStore<S>
where
    S: DurableState,
{
    fn new() -> Self {
        Self {
            inner: InMemoryDurableStateStore::new(),
            skip: Arc::new(AtomicUsize::new(0)),
            fail: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Lets the next `skip` compare-and-sets through, then fails the next `fail`.
    fn arm(&self, skip: usize, fail: usize) {
        self.skip.store(skip, Ordering::SeqCst);
        self.fail.store(fail, Ordering::SeqCst);
    }
}

impl<S> DurableStateStore<S> for FailingCasStore<S>
where
    S: DurableState,
{
    fn backend_name(&self) -> &'static str {
        "failing-cas"
    }

    fn load<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
    ) -> StoreFuture<'a, Option<StateRecord<S>>> {
        self.inner.load(persistence_id)
    }

    fn compare_and_set<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
        state: S,
    ) -> StoreFuture<'a, StateRecord<S>> {
        if self.skip.load(Ordering::SeqCst) > 0 {
            self.skip.fetch_sub(1, Ordering::SeqCst);
        } else if self.fail.load(Ordering::SeqCst) > 0 {
            self.fail.fetch_sub(1, Ordering::SeqCst);
            return Box::pin(async {
                Err(DurableError::store(
                    "failing-cas",
                    "injected compare-and-set failure",
                ))
            });
        }
        self.inner
            .compare_and_set(persistence_id, expected_revision, state)
    }

    fn delete<'a>(
        &'a self,
        persistence_id: &'a PersistenceId,
        expected_revision: Revision,
    ) -> StoreFuture<'a, Revision> {
        self.inner.delete(persistence_id, expected_revision)
    }
}

/// A run with one open checkpoint, over the given stores.
struct Fixture<R, W>
where
    R: DurableStateStore<AgentRunState>,
    W: DurableStateStore<WorkflowState>,
{
    workflow: AgentWorkflow,
    run_id: AgentRunId,
    run_store: R,
    workflow_store: W,
    clock: ManualWorkflowClock,
    runtime: AgentHumanCheckpointRuntime<R, W, ManualWorkflowClock>,
}

impl<R, W> Fixture<R, W>
where
    R: DurableStateStore<AgentRunState>,
    W: DurableStateStore<WorkflowState>,
{
    fn submission(
        &self,
        command_id: &str,
        checkpoint_id: &str,
        decision: &str,
        resolved_status: HumanCheckpointStatus,
    ) -> AgentHumanDecisionSubmission {
        decision_submission(
            &self.workflow,
            &self.run_id,
            command_id,
            checkpoint_id,
            decision,
            resolved_status,
            700,
        )
    }

    async fn inbox_entry(&self, command_id: &str) -> Option<InboxEntry> {
        inbox_entry(&self.workflow_store, &self.clock, &self.run_id, command_id).await
    }

    async fn run(&self) -> AgentRunState {
        let mut runner = AgentStepRunner::new(
            self.workflow.clone(),
            self.run_id.clone(),
            self.run_store.clone(),
        );
        runner
            .recover()
            .await
            .expect("runner should recover")
            .cloned()
            .expect("run state should exist")
    }
}

/// Starts a run, opens `checkpoint` on it at 100, and moves the clock to 700.
async fn opened<R, W>(run_store: R, workflow_store: W, checkpoint: HumanCheckpoint) -> Fixture<R, W>
where
    R: DurableStateStore<AgentRunState>,
    W: DurableStateStore<WorkflowState>,
{
    let workflow = workflow();
    let run_id = AgentRunId::new("run-human-fixture");
    let clock = ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100));
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let mut runner = AgentStepRunner::new(workflow.clone(), run_id.clone(), run_store.clone());
    runner.recover().await.expect("runner should recover");
    runner
        .start(accepted_run_state(&workflow, &run_id))
        .await
        .expect("run should start");
    runner
        .begin_step(ts(110))
        .await
        .expect("run should begin running");
    let mut runtime = AgentHumanCheckpointRuntime::with_clock_and_metrics(
        workflow.clone(),
        run_id.clone(),
        run_store.clone(),
        workflow_store.clone(),
        clock.clone(),
        metrics.clone(),
    );
    let effect_id = format!("effect-{}", checkpoint.checkpoint_id.as_str());
    runtime
        .open_checkpoint(approval_request(&checkpoint, &effect_id))
        .await
        .expect("checkpoint should open");
    clock.set(WorkflowTimestamp::from_millis(700));
    Fixture {
        workflow,
        run_id,
        run_store,
        workflow_store,
        clock,
        runtime,
    }
}

async fn inbox_entry<W>(
    workflow_store: &W,
    clock: &ManualWorkflowClock,
    run_id: &AgentRunId,
    command_id: &str,
) -> Option<InboxEntry>
where
    W: DurableStateStore<WorkflowState>,
{
    let mut inbox =
        AgentRunInbox::with_clock(run_id.clone(), workflow_store.clone(), clock.clone());
    inbox
        .recover()
        .await
        .expect("inbox should recover")
        .inbox_entry(&WorkflowMessageId::new(command_id))
        .cloned()
}

fn comment_artifact() -> ArtifactRef {
    ArtifactRef {
        artifact_id: "comment-1".to_string(),
        kind: ArtifactKind::Other,
        uri: "memory://human-checkpoints/comment-1".to_string(),
        checksum: None,
        content_type: Some("text/plain".to_string()),
        byte_len: Some(9),
        retention_class: None,
        encryption: None,
        redaction: RedactionStatus::Unredacted,
        created_at: ts(650),
        metadata: BTreeMap::new(),
    }
}

async fn start_running_run(workflow: &AgentWorkflow, store: &RunStore, run_id: &AgentRunId) {
    let mut runner = AgentStepRunner::new(workflow.clone(), run_id.clone(), store.clone());
    runner.recover().await.expect("runner should recover");
    runner
        .start(accepted_run_state(workflow, run_id))
        .await
        .expect("run should start");
    runner
        .begin_step(ts(110))
        .await
        .expect("run should begin running");
}

async fn recover_run(
    workflow: &AgentWorkflow,
    store: &RunStore,
    run_id: &AgentRunId,
) -> AgentRunState {
    let mut runner = AgentStepRunner::new(workflow.clone(), run_id.clone(), store.clone());
    runner
        .recover()
        .await
        .expect("runner should recover")
        .cloned()
        .expect("run state should exist")
}

fn runtime(
    workflow: AgentWorkflow,
    run_id: AgentRunId,
    run_store: RunStore,
    workflow_store: WorkflowStore,
    clock: ManualWorkflowClock,
    metrics: Arc<InMemoryMetricsRecorder>,
) -> AgentHumanCheckpointRuntime<RunStore, WorkflowStore, ManualWorkflowClock> {
    AgentHumanCheckpointRuntime::with_clock_and_metrics(
        workflow,
        run_id,
        run_store,
        workflow_store,
        clock,
        metrics,
    )
}

fn approval_request(checkpoint: &HumanCheckpoint, effect_id: &str) -> AgentHumanApprovalRequest {
    AgentHumanApprovalRequest::new(
        checkpoint.clone(),
        AgentEffectId::new(effect_id),
        AgentDurabilityMetadata::new(
            AgentDeduplicationKey::new(format!("approval:{}", checkpoint.checkpoint_id.as_str())),
            AgentCausationId::new(format!("cause:{}", checkpoint.checkpoint_id.as_str())),
            AgentCorrelationId::new(format!("corr:{}", checkpoint.checkpoint_id.as_str())),
        ),
        AgentIdempotencyKey::new(format!("human:{}", checkpoint.checkpoint_id.as_str())),
        AgentEffectTarget {
            target_type: "human".to_string(),
            name: "approval-ui".to_string(),
            address: Some("https://approvals.local/queue".to_string()),
            attributes: BTreeMap::new(),
        },
    )
    .expect("approval request should validate")
}

fn decision_submission(
    workflow: &AgentWorkflow,
    run_id: &AgentRunId,
    command_id: &str,
    checkpoint_id: &str,
    decision: &str,
    resolved_status: HumanCheckpointStatus,
    received_at: u64,
) -> AgentHumanDecisionSubmission {
    let metadata = AgentCommandMetadata::new(
        workflow.workflow_id.clone(),
        run_id.clone(),
        AgentCommandId::new(command_id),
        AgentDurabilityMetadata::new(
            AgentDeduplicationKey::new(format!("dedupe-{command_id}")),
            AgentCausationId::new(format!("cause-{command_id}")),
            AgentCorrelationId::new(format!("corr-{command_id}")),
        ),
        AgentTenantId::new("tenant-human"),
        ts(received_at),
    )
    .expect("command metadata should validate")
    .principal(PrincipalRef {
        principal_type: "user".to_string(),
        principal_id: "reviewer-1".to_string(),
        display_name: Some("Reviewer One".to_string()),
    });
    AgentHumanDecisionSubmission::new(
        metadata,
        HumanCheckpointId::new(checkpoint_id),
        decision,
        resolved_status,
    )
}

fn checkpoint(checkpoint_id: &str, due_at: u64) -> HumanCheckpoint {
    HumanCheckpoint {
        checkpoint_id: HumanCheckpointId::new(checkpoint_id),
        status: HumanCheckpointStatus::Open,
        summary: "Review proposed plan".to_string(),
        available_decisions: vec![
            HumanDecisionOption {
                value: "approve".to_string(),
                label: "Approve".to_string(),
                requires_comment: false,
            },
            HumanDecisionOption {
                value: "reject".to_string(),
                label: "Reject".to_string(),
                requires_comment: false,
            },
        ],
        required_roles: vec!["reviewer".to_string()],
        due_at: Some(ts(due_at)),
        escalation_target: Some("team-lead".to_string()),
        context_artifacts: Vec::new(),
        created_by: Some(PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "planner".to_string(),
            display_name: Some("Planner".to_string()),
        }),
        resolved_by: None,
        created_at: ts(100),
        resolved_at: None,
        audit_event_ids: Vec::new(),
    }
}

fn workflow() -> AgentWorkflow {
    AgentWorkflow {
        workflow_id: AgentWorkflowId::new("workflow-human"),
        workflow_type: "human-review".to_string(),
        definition_version: WorkflowDefinitionVersion::new("v1"),
        state_schema_version: StateSchemaVersion::new(1),
        display_name: Some("Human review workflow".to_string()),
        status_labels: vec![
            AgentRunStatus::Accepted.as_label().to_string(),
            AgentRunStatus::Running.as_label().to_string(),
            AgentRunStatus::WaitingForHuman.as_label().to_string(),
        ],
        command_types: vec![
            rakka_agent_workflow::AgentCommandKind::StartRun
                .type_name()
                .to_string(),
            rakka_agent_workflow::AgentCommandKind::HumanDecisionSubmitted {
                checkpoint_id: HumanCheckpointId::new("checkpoint"),
                decision: "approve".to_string(),
            }
            .type_name()
            .to_string(),
        ],
        steps: vec![AgentStep {
            step_id: AgentStepId::new("review"),
            kind: AgentStepKind::HumanCheckpoint,
            display_name: Some("Review".to_string()),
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

fn accepted_run_state(workflow: &AgentWorkflow, run_id: &AgentRunId) -> AgentRunState {
    AgentRunState {
        run_id: run_id.clone(),
        workflow_id: workflow.workflow_id.clone(),
        tenant: Some(AgentTenantId::new("tenant-human")),
        definition_version: workflow.definition_version.clone(),
        state_schema_version: workflow.state_schema_version,
        graph_state: None,
        status: AgentRunStatus::Accepted,
        current_step_id: Some(AgentStepId::new("review")),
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
