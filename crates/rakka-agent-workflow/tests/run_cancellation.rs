//! A run's cancel settles its whole outbox (issue #228).
//!
//! Issue #71 item 4 made a graph run's cancel settle the entries of the nodes
//! it cancels. A run with no graph kept every effect it had scheduled due,
//! and `dispatch_due_outbox` sends whatever is due, so a cancelled step run's
//! effects still reached their targets. These proofs hold the settle that
//! closes it, under the same rule: an entry mid-dispatch is cancelled with
//! its attempt counted, a pending or retrying one is cancelled, and a
//! finished one is left alone.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use rakka_agent_workflow::{
    AgentCausationId, AgentCorrelationId, AgentDeduplicationKey, AgentDurabilityMetadata,
    AgentEffect, AgentEffectId, AgentEffectKind, AgentEffectMetadata, AgentEffectSchedule,
    AgentEffectTarget, AgentIdempotencyKey, AgentOutboxSettlement, AgentRunCore,
    AgentRunEngineError, AgentRunId, AgentRunRuntimeError, AgentRunState, AgentRunStatus,
    AgentSettledOutboxEntry, AgentStatePayload, AgentStep, AgentStepId, AgentStepKind,
    AgentTenantId, AgentTimestampMillis, AgentWorkflow, AgentWorkflowId,
    AgentWorkflowSnapshotRegistry, StateSchemaVersion, WorkflowDefinitionVersion,
    ATTR_AGENT_EFFECT_OUTLIVES_RUN_CANCEL,
};
use rakka_persistence::{
    DurableError, DurableState, DurableStateStore, InMemoryDurableStateStore, PersistenceId,
    Revision, StateRecord, StoreFuture,
};
use rakka_workflow::{
    ManualWorkflowClock, OutboxDispatchFuture, OutboxDispatchResult, OutboxDispatcher, OutboxEntry,
    OutboxMessageId, OutboxStatus, WorkflowState, WorkflowTimestamp,
};

type FaultyWorkflowStore = FaultyStore<WorkflowState>;
type FaultyRunStore = FaultyStore<AgentRunState>;
type TestCore = AgentRunCore<FaultyRunStore, FaultyWorkflowStore, ManualWorkflowClock>;

/// A step run with an entry in every state: the cancel settles the pending,
/// the retrying and the in-flight one, leaves the dispatched one, and a
/// dispatch pass afterwards sends nothing.
#[tokio::test]
async fn a_cancelled_step_run_settles_its_whole_outbox() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-step-cancel");
    let mut core = running_step_run(&fixture, &run_id).await;
    let pending = schedule(&mut core, "effect-a-pending").await;
    let retrying = schedule(&mut core, "effect-b-retrying").await;
    let in_flight = schedule(&mut core, "effect-c-in-flight").await;
    let done = schedule(&mut core, "effect-d-done").await;
    {
        let inner = core.parts_mut().inbox.inner_mut();
        inner
            .mark_outbox_dispatching(&message_id(&retrying))
            .await
            .expect("the attempt starts");
        inner
            .record_outbox_failure(&message_id(&retrying), "boom", false)
            .await
            .expect("the attempt fails with a retry");
        inner
            .mark_outbox_dispatching(&message_id(&in_flight))
            .await
            .expect("the attempt starts");
        inner
            .mark_outbox_dispatching(&message_id(&done))
            .await
            .expect("the attempt starts");
        inner
            .record_outbox_success(&message_id(&done))
            .await
            .expect("the attempt succeeds");
    }
    assert_eq!(
        outbox_entry(&mut core, &retrying)
            .expect("the entry exists")
            .status(),
        OutboxStatus::Failed,
        "the retrying entry is set up as retrying"
    );
    request_cancellation(&mut core).await;

    let cancellation = core.cancel(ts(500)).await.expect("the run cancels");

    assert_eq!(
        cancellation.transition.next_status,
        AgentRunStatus::Cancelled
    );
    assert!(cancellation.cancelled_node_ids.is_empty());
    assert_eq!(
        settled_pairs(&cancellation.settled_entries),
        vec![
            (pending.clone(), AgentOutboxSettlement::Cancelled),
            (retrying.clone(), AgentOutboxSettlement::Cancelled),
            (in_flight.clone(), AgentOutboxSettlement::CancelledInFlight),
        ]
    );
    for effect_id in [&pending, &retrying, &in_flight] {
        assert_eq!(
            outbox_entry(&mut core, effect_id)
                .expect("the entry exists")
                .status(),
            OutboxStatus::Cancelled,
            "{effect_id}"
        );
    }
    assert_eq!(
        outbox_entry(&mut core, &in_flight)
            .expect("the entry exists")
            .attempts()
            .attempts(),
        1,
        "the started attempt is counted"
    );
    assert_eq!(
        outbox_entry(&mut core, &done)
            .expect("the entry exists")
            .status(),
        OutboxStatus::Dispatched,
        "a finished entry is left alone"
    );
    assert_eq!(
        dispatch_pass(&mut core).await,
        0,
        "a cancelled run sends nothing"
    );
}

/// A cancel the runner refuses, here on a run that was never asked to
/// cancel, settles nothing.
#[tokio::test]
async fn a_refused_cancel_settles_nothing() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-step-cancel-refused");
    let mut core = running_step_run(&fixture, &run_id).await;
    let pending = schedule(&mut core, "effect-a-pending").await;

    let refused = core
        .cancel(ts(500))
        .await
        .expect_err("a running run cannot cancel before it is asked to");

    assert!(
        matches!(
            &refused,
            AgentRunRuntimeError::RunEngine {
                error: AgentRunEngineError::InvalidTransition { .. }
            }
        ),
        "{refused:?}"
    );
    assert_eq!(
        outbox_entry(&mut core, &pending)
            .expect("the entry exists")
            .status(),
        OutboxStatus::Pending
    );
}

/// The entries are settled before the run's write: a crash between them
/// leaves the entries settled and the run still cancelling, and a repeat
/// finishes the run and settles nothing more.
#[tokio::test]
async fn a_crash_between_the_settle_and_the_step_runs_write_converges() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-step-cancel-crash");
    let mut core = running_step_run(&fixture, &run_id).await;
    let pending = schedule(&mut core, "effect-a-pending").await;
    request_cancellation(&mut core).await;

    fixture.run_store.fail_write(1);
    let failed = core.cancel(ts(500)).await;
    assert!(
        matches!(
            &failed,
            Err(AgentRunRuntimeError::RunEngine {
                error: AgentRunEngineError::Persistence { .. }
            })
        ),
        "the run's write failed: {failed:?}"
    );
    assert_eq!(
        outbox_entry(&mut core, &pending)
            .expect("the entry exists")
            .status(),
        OutboxStatus::Cancelled,
        "the entry was settled before the run's write"
    );
    assert_eq!(run_status(&mut core), AgentRunStatus::Cancelling);

    // The process that crashed is gone: a new core recovers the same stores.
    drop(core);
    let mut core = fixture.core(&run_id);
    core.recover().await.expect("the core recovers");
    let cancellation = core.cancel(ts(510)).await.expect("the repeat finishes");
    assert_eq!(
        cancellation.transition.next_status,
        AgentRunStatus::Cancelled
    );
    assert!(
        cancellation.settled_entries.is_empty(),
        "the repeat reports only what it wrote: {:?}",
        cancellation.settled_entries
    );
}

/// A cancelled run refuses a new effect and writes no entry for it, so
/// nothing scheduled after the cancel can be sent. The snapshot registry
/// records the refusal under `schedule-effect`.
#[tokio::test]
async fn a_cancelled_run_refuses_a_new_effect() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-step-cancel-late-effect");
    let registry = AgentWorkflowSnapshotRegistry::new();
    let mut core = running_step_run(&fixture, &run_id)
        .await
        .with_snapshot_registry(registry.clone());
    request_cancellation(&mut core).await;
    core.cancel(ts(500)).await.expect("the run cancels");

    let refused = core
        .schedule_effect(effect("effect-late"))
        .await
        .expect_err("a cancelled run schedules no effects");

    assert!(
        matches!(
            &refused,
            AgentRunRuntimeError::RunEngine {
                error: AgentRunEngineError::InvalidRunState { .. }
            }
        ),
        "{refused:?}"
    );
    assert_eq!(refused.code(), "invalid-run-state");
    let recovery = registry.recovery_snapshot();
    let recorded: Vec<_> = recovery
        .sampled_errors()
        .iter()
        .map(|error| (error.run_id(), error.phase(), error.error_code()))
        .collect();
    assert_eq!(
        recorded,
        [(run_id.as_str(), "schedule-effect", "invalid-run-state")]
    );
    assert_eq!(
        outbox_entry(&mut core, &AgentEffectId::new("effect-late")),
        None,
        "a refused effect writes no entry"
    );
    assert_eq!(dispatch_pass(&mut core).await, 0);
}

/// A cancelling run still accepts an effect, such as a clean-up send, and
/// the cancel then settles it: an owner dispatches such an effect before the
/// cancel.
#[tokio::test]
async fn a_cancelling_run_still_accepts_an_effect() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-step-cancel-clean-up");
    let mut core = running_step_run(&fixture, &run_id).await;
    request_cancellation(&mut core).await;
    let clean_up = schedule(&mut core, "effect-clean-up").await;

    let cancellation = core.cancel(ts(500)).await.expect("the run cancels");

    assert_eq!(
        settled_pairs(&cancellation.settled_entries),
        vec![(clean_up, AgentOutboxSettlement::Cancelled)]
    );
}

/// An effect whose target carries `ATTR_AGENT_EFFECT_OUTLIVES_RUN_CANCEL` =
/// `true` is delivery that is not the run's work, such as an A2A push
/// notification: the cancel leaves it due. Any other value is no opt-out.
#[tokio::test]
async fn an_effect_marked_to_outlive_the_cancel_stays_due() {
    let fixture = CoreFixture::new();
    let run_id = AgentRunId::new("run-step-cancel-marked");
    let mut core = running_step_run(&fixture, &run_id).await;
    let marked = schedule_with_mark(&mut core, "effect-a-marked", "true").await;
    let unmarked = schedule(&mut core, "effect-b-unmarked").await;
    let other_value = schedule_with_mark(&mut core, "effect-c-other-value", "yes").await;
    request_cancellation(&mut core).await;

    let cancellation = core.cancel(ts(500)).await.expect("the run cancels");

    assert_eq!(
        settled_pairs(&cancellation.settled_entries),
        vec![
            (unmarked, AgentOutboxSettlement::Cancelled),
            (other_value, AgentOutboxSettlement::Cancelled),
        ]
    );
    assert_eq!(
        outbox_entry(&mut core, &marked)
            .expect("the entry exists")
            .status(),
        OutboxStatus::Pending,
        "a marked entry stays due"
    );
    assert_eq!(
        dispatch_pass(&mut core).await,
        1,
        "only the marked entry is sent"
    );
}

// --- Fixtures ---

/// A store whose `n`th compare-and-set from arming fails once, as a store
/// error. Unarmed, it is the in-memory store.
#[derive(Clone)]
struct FaultyStore<S: DurableState> {
    inner: InMemoryDurableStateStore<S>,
    /// The compare-and-set count, from arming, that fails; 0 is unarmed.
    fail_at: Arc<AtomicUsize>,
    seen: Arc<AtomicUsize>,
}

impl<S: DurableState> FaultyStore<S> {
    fn new() -> Self {
        Self {
            inner: InMemoryDurableStateStore::new(),
            fail_at: Arc::new(AtomicUsize::new(0)),
            seen: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Fails the `nth` compare-and-set from now, once.
    fn fail_write(&self, nth: usize) {
        self.seen.store(0, Ordering::SeqCst);
        self.fail_at.store(nth, Ordering::SeqCst);
    }
}

impl<S: DurableState> DurableStateStore<S> for FaultyStore<S> {
    fn backend_name(&self) -> &'static str {
        "faulty-memory"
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
        let fail_at = self.fail_at.load(Ordering::SeqCst);
        if fail_at > 0 && self.seen.fetch_add(1, Ordering::SeqCst) + 1 == fail_at {
            self.fail_at.store(0, Ordering::SeqCst);
            return Box::pin(async {
                Err(DurableError::store(
                    "faulty-memory",
                    "write failure injected",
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

/// An outbox dispatcher that answers success and counts what it was handed.
#[derive(Default)]
struct CountingDispatcher {
    dispatched: usize,
}

impl OutboxDispatcher for CountingDispatcher {
    fn dispatch<'a>(&'a mut self, _entry: &'a OutboxEntry) -> OutboxDispatchFuture<'a> {
        self.dispatched += 1;
        Box::pin(async { OutboxDispatchResult::Success })
    }
}

struct CoreFixture {
    run_store: FaultyRunStore,
    workflow_store: FaultyWorkflowStore,
    clock: ManualWorkflowClock,
}

impl CoreFixture {
    fn new() -> Self {
        Self {
            run_store: FaultyStore::new(),
            workflow_store: FaultyStore::new(),
            clock: ManualWorkflowClock::new(WorkflowTimestamp::from_millis(100)),
        }
    }

    fn core(&self, run_id: &AgentRunId) -> TestCore {
        AgentRunCore::with_clock(
            workflow(),
            run_id.clone(),
            self.run_store.clone(),
            self.workflow_store.clone(),
            self.clock.clone(),
        )
    }
}

/// A recovered core over a step run that has begun its one step.
async fn running_step_run(fixture: &CoreFixture, run_id: &AgentRunId) -> TestCore {
    let mut core = fixture.core(run_id);
    core.recover().await.expect("the core recovers");
    core.start(accepted_run_state(run_id))
        .await
        .expect("the run starts");
    core.begin_step(ts(200)).await.expect("the step begins");
    core
}

/// Schedules `effect_id` with its target's
/// `ATTR_AGENT_EFFECT_OUTLIVES_RUN_CANCEL` set to `value`.
async fn schedule_with_mark(core: &mut TestCore, effect_id: &str, value: &str) -> AgentEffectId {
    let mut effect = effect(effect_id);
    effect.target.attributes.insert(
        ATTR_AGENT_EFFECT_OUTLIVES_RUN_CANCEL.to_string(),
        value.to_string(),
    );
    let acceptance = core
        .schedule_effect(effect)
        .await
        .expect("the effect schedules");
    assert!(acceptance.is_scheduled(), "{effect_id} is scheduled");
    AgentEffectId::new(effect_id)
}

/// Schedules `effect_id` through the core, as a step run schedules its work.
async fn schedule(core: &mut TestCore, effect_id: &str) -> AgentEffectId {
    let acceptance = core
        .schedule_effect(effect(effect_id))
        .await
        .expect("the effect schedules");
    assert!(acceptance.is_scheduled(), "{effect_id} is scheduled");
    AgentEffectId::new(effect_id)
}

async fn request_cancellation(core: &mut TestCore) {
    core.request_cancellation("operator-cancel".to_string(), None, ts(400))
        .await
        .expect("cancellation is requested");
}

/// Runs one dispatch pass over the run's outbox and answers how many entries
/// it handed to the dispatcher.
async fn dispatch_pass(core: &mut TestCore) -> usize {
    let mut dispatcher = CountingDispatcher::default();
    core.parts_mut()
        .inbox
        .inner_mut()
        .dispatch_due_outbox(&mut dispatcher)
        .await
        .expect("the dispatch pass runs");
    dispatcher.dispatched
}

fn outbox_entry(core: &mut TestCore, effect_id: &AgentEffectId) -> Option<OutboxEntry> {
    core.parts_mut()
        .inbox
        .inner()
        .state()
        .expect("the inbox is recovered")
        .outbox_entry(&message_id(effect_id))
        .cloned()
}

fn run_status(core: &mut TestCore) -> AgentRunStatus {
    core.parts_mut()
        .runner
        .state()
        .expect("the runner reads")
        .expect("the run exists")
        .status
}

fn settled_pairs(
    settled: &[AgentSettledOutboxEntry],
) -> Vec<(AgentEffectId, AgentOutboxSettlement)> {
    settled
        .iter()
        .map(|entry| (entry.effect_id.clone(), entry.settlement))
        .collect()
}

fn message_id(effect_id: &AgentEffectId) -> OutboxMessageId {
    OutboxMessageId::new(effect_id.as_str())
}

/// A tool call due at once.
fn effect(effect_id: &str) -> AgentEffect {
    let durability = AgentDurabilityMetadata::new(
        AgentDeduplicationKey::new(format!("dedupe-{effect_id}")),
        AgentCausationId::new(format!("cause-{effect_id}")),
        AgentCorrelationId::new(format!("correlation-{effect_id}")),
    );
    let metadata = AgentEffectMetadata::new(
        AgentEffectId::new(effect_id),
        durability,
        AgentIdempotencyKey::new(format!("idempotency-{effect_id}")),
        ts(150),
    )
    .expect("effect metadata is valid");
    AgentEffectSchedule::new(
        AgentEffectKind::ToolCall,
        AgentEffectTarget {
            target_type: "tool".to_string(),
            name: "research-tool".to_string(),
            address: Some("tool://research".to_string()),
            attributes: BTreeMap::new(),
        },
        metadata,
    )
    .expect("the schedule is valid")
    .into_effect()
    .expect("the effect is valid")
}

/// The workflow every run here belongs to: one step.
fn workflow() -> AgentWorkflow {
    AgentWorkflow {
        workflow_id: AgentWorkflowId::new("workflow-run-cancellation"),
        workflow_type: "run-cancellation".to_string(),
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

/// An accepted step run on its one step.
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

const fn ts(millis: u64) -> AgentTimestampMillis {
    AgentTimestampMillis::new(millis)
}
