//! A settlement that shrinks the root is checked against the full bound
//! (issue #248).
//!
//! A continuous goal's root keeps a growth reserve below its record's bound
//! so that what an admitted epoch later adds is never refused. A goal
//! decision may spend that reserve. The transitions that settle an epoch's
//! end, release a wake by hand, or take a delivery that adds no occurrence
//! add nothing the reserve guards, so they check the full bound: a decided
//! root over the reserve line still takes its running epoch's result, frees
//! the place and returns the budget. A promotion that does not fit under the
//! reserve is dropped and the occurrence stays parked. Roots an older build
//! stranded, whose journal holds the epoch's result as refused for the
//! record's size, are repaired on the settle pass: the epoch is settled as
//! cancelled with its whole allocation charged.
//!
//! Design: `docs/superpowers/specs/2026-12-01-stranded-epoch-result-design.md`.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::*;
use rakka_agent::testkit::{ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    epoch_result_operation_id, epoch_task_id_for_wake, load_agent_task_state,
    wake_admission_command, AgentBudgetConsumption, AgentBudgetDimension, AgentEntityAddress,
    AgentEpochResult, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
    AgentExchangeReply, AgentExchangeResult, AgentExchangeState, AgentGoalDecision, AgentGoalMode,
    AgentGoalTerminalReason, AgentModelTurn, AgentOperationId, AgentOperationKind,
    AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskDecision, AgentTaskEntityCommand,
    AgentTaskHistoryKind, AgentTaskId, AgentTaskScope, AgentTaskState, AgentTaskStatus,
    AgentWakeBinding, AgentWakeControllerState, AgentWakeDisposition, AgentWakePolicy,
    AgentWakeScanOutcome, ScheduleRevision, AGENT_EPOCH_RESULT_OUTCOME_PAYLOAD_TYPE,
    AGENT_EPOCH_RESULT_PAYLOAD_TYPE, AGENT_TASK_DECISION_PAYLOAD_TYPE,
    AGENT_TASK_MATERIALIZED_MAX_BYTES, AGENT_TASK_STATE_GROWTH_RESERVE_BYTES,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION, METRIC_AGENT_EPOCHS,
};
use rakka_agent_workflow::{AgentCorrelationId, AgentTimestampMillis};
use rakka_core::InMemoryMetricsRecorder;
use rakka_persistence::DurableStateStore;

/// The reserve line: the largest record an admission may leave.
const LINE: usize = AGENT_TASK_MATERIALIZED_MAX_BYTES - AGENT_TASK_STATE_GROWTH_RESERVE_BYTES;

fn proposing_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Observed the nightly state.")
        .with_proposal(
            AgentTaskContent::inline(serde_json::json!({ "answer": "reconciled" }))
                .expect("the proposal is inline-bounded"),
        )
}

/// A fixture whose dispatcher answers one epoch, with its metrics recorder.
fn fixture() -> (Fixture, Arc<InMemoryMetricsRecorder>) {
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(proposing_turn()))
        .with_metrics(metrics.clone() as Arc<dyn rakka_core::MetricsRecorder>);
    (fx, metrics)
}

/// Creates the fixture's continuous root under the default wake policy.
async fn create_root(fx: &Fixture) {
    create_root_with(fx, wake_policy()).await;
}

/// Creates the fixture's continuous root under `policy`.
async fn create_root_with(fx: &Fixture, policy: AgentWakePolicy) {
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(policy))
        .await;
}

/// Delivers `binding` to the root by command; its settle pass drives the
/// creation an admission owes.
async fn admit(fx: &Fixture, binding: &AgentWakeBinding) {
    fx.apply_task_command(wake_admission_command(binding.clone()).expect("the command derives"))
        .await
        .expect("the delivery applies");
}

async fn controller(fx: &Fixture) -> AgentWakeControllerState {
    root(fx)
        .await
        .wake_controller
        .expect("the controller exists")
}

/// How many settled epochs the root counted under `outcome`.
fn epochs_counted(metrics: &InMemoryMetricsRecorder, outcome: &str) -> usize {
    metrics
        .snapshot()
        .observations_named(METRIC_AGENT_EPOCHS)
        .iter()
        .filter(|observation| {
            observation
                .attributes()
                .iter()
                .any(|attribute| attribute.key() == "outcome" && attribute.value() == outcome)
        })
        .count()
}

/// How many settled epochs the root counted as refused creations.
fn refused_count(metrics: &InMemoryMetricsRecorder) -> usize {
    epochs_counted(metrics, "refused")
}

/// Whether the root still owes a creation exchange.
async fn owes_a_creation(fx: &Fixture) -> bool {
    state_at(fx, &task_scope())
        .await
        .expect("the root exists")
        .exchange_journal()
        .outstanding()
        .iter()
        .any(|pending| pending.envelope().kind() == AgentExchangeKind::Creation)
}

async fn state_at(fx: &Fixture, scope: &AgentTaskScope) -> Option<AgentTaskState> {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
}

/// The loaded root task.
async fn root(fx: &Fixture) -> AgentTask {
    state_at(fx, &task_scope())
        .await
        .expect("the root exists")
        .task()
        .expect("the root is created")
        .clone()
}

/// Takes the epoch scope `binding` derives with a task that is not the root's
/// epoch: a human-owned finite task, created by command.
async fn squat(fx: &Fixture, binding: &AgentWakeBinding) {
    let (epoch_scope, _run) = epoch_scopes_for(binding.wake_id());
    fx.apply_task_command_at(
        &epoch_scope,
        continuous_control_creation_command(AgentGoalMode::Finite),
    )
    .await
    .expect("a squatter takes the epoch's scope");
}

/// Every history entry of the root, oldest first.
async fn history_entries(fx: &Fixture) -> Vec<(AgentTaskHistoryKind, String)> {
    let mut entries = Vec::new();
    let mut cursor = Some(rakka_agent::AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = rakka_agent::AgentTaskHistoryStore::read(&fx.history, &task_scope(), position)
            .await
            .expect("the history reads");
        entries.extend(
            page.entries
                .iter()
                .map(|entry| (entry.kind, entry.detail.clone())),
        );
        cursor = page.next;
    }
    entries
}

/// The root's escrow child for the epoch `wake` derives.
fn epoch_child(wake: &rakka_agent::AgentWakeId) -> rakka_agent::AgentEscrowChildId {
    let task = epoch_task_id_for_wake(wake).expect("the epoch task derives");
    let run =
        rakka_agent::run_id_for_assignment(&task, rakka_agent::AgentAssignmentGeneration::new(1))
            .expect("the epoch run derives");
    rakka_agent::AgentEscrowChildId::for_run(&run).expect("the child id derives")
}

/// Whether the root's escrow still holds the epoch child of `binding`.
async fn holds_the_child(fx: &Fixture, binding: &AgentWakeBinding) -> bool {
    let child = epoch_child(binding.wake_id());
    root(fx)
        .await
        .escrow
        .outstanding()
        .any(|(open, _)| *open == child)
}

fn operation(kind: AgentOperationKind, step: &str) -> AgentOperationId {
    AgentOperationId::new(kind, [TENANT, TASK, step]).expect("the operation id derives")
}

fn cancel_command() -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Cancel {
        operation_id: operation(AgentOperationKind::Cancellation, "root-cancel"),
        reason: "operator".to_string(),
    }
}

fn hand_release(binding: &AgentWakeBinding) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::CompleteWakeOccurrence {
        operation_id: operation(AgentOperationKind::Command, "manual-release"),
        wake: binding.wake_id().clone(),
    }
}

/// The completed result the epoch `binding` derives would send its root.
fn epoch_result_for(binding: &AgentWakeBinding) -> AgentExchangeEnvelope {
    let epoch_task = epoch_task_id_for_wake(binding.wake_id()).expect("the epoch derives");
    let epoch_scope = AgentTaskScope::new(tenant(), epoch_task).expect("the scope is valid");
    epoch_result_from(binding, epoch_scope)
}

/// [`epoch_result_for`], sent from `sender`: from any scope but the epoch's
/// own, a forgery the root refuses `task-epoch-forged`.
fn epoch_result_from(binding: &AgentWakeBinding, sender: AgentTaskScope) -> AgentExchangeEnvelope {
    let epoch_task = epoch_task_id_for_wake(binding.wake_id()).expect("the epoch derives");
    let operation_id = epoch_result_operation_id(&tenant(), &goal_id(), binding.wake_id())
        .expect("the operation id derives");
    let mut consumed = AgentBudgetConsumption::zero();
    consumed.add(AgentBudgetDimension::LoopIterations, 1);
    let result = AgentEpochResult {
        wake: binding.wake_id().clone(),
        task: epoch_task,
        status: AgentTaskStatus::Completed,
        consumed,
        result_digest: None,
        verdict: None,
    };
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::EpochResult,
        AgentEntityAddress::Task(sender),
        AgentEntityAddress::Task(task_scope()),
        AgentExchangePayload::encode(AGENT_EPOCH_RESULT_PAYLOAD_TYPE, &result)
            .expect("the payload encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        AgentTimestampMillis::new(9_000),
    )
    .expect("the envelope builds")
}

/// Hands the root an exchange and returns its reply, through an entity that
/// counts its metrics on `metrics` when given.
async fn hand_the_root(
    fx: &Fixture,
    envelope: &AgentExchangeEnvelope,
    metrics: Option<Arc<InMemoryMetricsRecorder>>,
) -> AgentExchangeReply {
    let mut root = rakka_agent::AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone());
    if let Some(metrics) = metrics {
        root = root.with_metrics(metrics);
    }
    root.recover(fx.now()).await.expect("the root recovers");
    root.accept(envelope, &fx.router, fx.now())
        .await
        .expect("the exchange is answered")
}

/// A governed continuous root with the wake due at 5 admitted, decided
/// satisfied by an evaluation whose evidence takes the record past the
/// reserve line and keeps it under the bound: #248's probe.
///
/// With `refuse_creation`, the epoch's scope is squatted and the admission's
/// creation lost, so the creation is refused once the root is over the line.
/// The decision's own settle pass re-drives it, and before the fix that pass
/// fails, so the decision's reply is not required to succeed then: its
/// commit is proven by the record's size.
async fn decided_over_the_line(fx: &Fixture, refuse_creation: bool) -> AgentWakeBinding {
    fx.instantiate_agent().await;
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the governed root is created");
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    if refuse_creation {
        fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    }
    admit(fx, &binding).await;
    if refuse_creation {
        squat(fx, &binding).await;
    }
    let status_revision = root(fx)
        .await
        .goal_state
        .as_ref()
        .expect("the goal is governed")
        .status_revision();
    let mut evaluation = goal_evaluation();
    evaluation.evidence = Some(rakka_agent_workflow::ArtifactRef {
        artifact_id: "evidence-1".to_string(),
        kind: rakka_agent_workflow::ArtifactKind::File,
        uri: format!("s3://evidence/{}", "x".repeat(21_000)),
        checksum: None,
        content_type: None,
        byte_len: None,
        retention_class: None,
        encryption: None,
        redaction: rakka_agent_workflow::RedactionStatus::Unredacted,
        created_at: AgentTimestampMillis::new(1),
        metadata: rakka_agent_workflow::AgentAttributes::default(),
    });
    let decided = fx
        .apply_task_command(AgentTaskEntityCommand::RecordGoalDecision {
            operation_id: operation(AgentOperationKind::Command, "satisfy-oversized"),
            decision: Box::new(AgentGoalDecision {
                reason: AgentGoalTerminalReason::CriteriaSatisfied,
                evaluation: Some(Box::new(evaluation)),
                provenance: Some(Box::new(provenance(35))),
                expected_status_revision: status_revision,
            }),
        })
        .await;
    if !refuse_creation {
        decided.expect("the decision applies");
    }
    let size = root(fx).await.materialized_size_bytes();
    assert!(
        LINE < size && size < AGENT_TASK_MATERIALIZED_MAX_BYTES,
        "the decision leaves the record between the reserve line and the bound, at {size}"
    );
    binding
}

/// The plain continuous root with the wake due at 5 admitted, its epoch out,
/// and the wake due at 65,000 parked behind it.
async fn live_world(fx: &Fixture) -> (AgentWakeBinding, AgentWakeBinding) {
    live_world_on(fx, false).await
}

/// [`live_world`], on a root whose ledger is unbounded when `unbounded` is
/// set: a hand-released epoch still holds its budget, so only a ledger that
/// can fund a second epoch lets a hand release promote (issue #179).
async fn live_world_on(fx: &Fixture, unbounded: bool) -> (AgentWakeBinding, AgentWakeBinding) {
    if unbounded {
        fx.instantiate_agent().await;
        let mut command = continuous_control_creation_command(continuous_goal_mode(wake_policy()));
        let AgentTaskEntityCommand::Create { creation, .. } = &mut command else {
            panic!("the helper builds a creation");
        };
        creation.definition =
            unbounded_task_definition().with_ownership(rakka_agent::AgentTaskOwnership::Human);
        fx.apply_task_command(command)
            .await
            .expect("the unbounded root is created");
    } else {
        create_root(fx).await;
    }
    let a = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let b = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    admit(fx, &a).await;
    admit(fx, &b).await;
    let controller = controller(fx).await;
    assert_eq!(
        controller
            .active()
            .iter()
            .map(|active| active.binding().wake_id().clone())
            .collect::<Vec<_>>(),
        vec![a.wake_id().clone()],
        "the first occurrence is out"
    );
    assert_eq!(
        controller.pending(),
        std::slice::from_ref(&b),
        "the second is parked"
    );
    (a, b)
}

/// Rewrites the stored root so its record is exactly `target` bytes, by
/// lengthening its input: the record surgery `forget_operations` makes. The
/// root's input is never read after its creation, and an epoch's input is
/// derived, so the padding changes the record's size and nothing else.
async fn pad_root_to(fx: &Fixture, target: usize) {
    write_input(fx, String::new()).await;
    let unpadded = root(fx).await.materialized_size_bytes();
    assert!(
        unpadded < target,
        "the root is under {target} before padding"
    );
    write_input(fx, "x".repeat(target - unpadded)).await;
    assert_eq!(root(fx).await.materialized_size_bytes(), target);
}

async fn write_input(fx: &Fixture, pad: String) {
    let id = task_scope().persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    let mut value = serde_json::to_value(&record.state).expect("the task state serializes");
    value["task"]["input"] = serde_json::json!({ "inline": pad });
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.tasks
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
}

/// The signed change in the root's size across `step`, measured in a fresh
/// [`live_world_on`]: what the padded twin's step will add.
async fn size_change_across<F, Fut>(unbounded: bool, step: F) -> i64
where
    F: FnOnce(Fixture, AgentWakeBinding, AgentWakeBinding) -> Fut,
    Fut: std::future::Future<Output = Fixture>,
{
    let (fx, _metrics) = fixture();
    let (a, b) = live_world_on(&fx, unbounded).await;
    let before = root(&fx).await.materialized_size_bytes();
    let fx = step(fx, a, b).await;
    let after = root(&fx).await.materialized_size_bytes();
    i64::try_from(after).expect("sizes fit") - i64::try_from(before).expect("sizes fit")
}

/// A padding target `margin` bytes past the reserve line once a step that
/// changes the size by `delta` has run.
fn past_the_line_after(delta: i64, margin: i64) -> usize {
    usize::try_from(i64::try_from(LINE).expect("the line fits") + margin - delta)
        .expect("the target is positive")
}

#[tokio::test]
async fn an_epoch_result_over_the_line_is_accepted() {
    let (fx, _metrics) = fixture();
    let a = decided_over_the_line(&fx, false).await;

    let reply = hand_the_root(&fx, &epoch_result_for(&a), None).await;

    assert!(
        reply.result().is_accepted(),
        "the result is accepted, got {:?}",
        reply.result().status()
    );
    assert!(controller(&fx).await.active().is_empty(), "the place frees");
    assert!(!holds_the_child(&fx, &a).await, "the budget comes back");
    assert_eq!(
        root(&fx)
            .await
            .escrow
            .consumed()
            .get(AgentBudgetDimension::LoopIterations),
        1,
        "the root counts what the epoch reported"
    );
}

#[tokio::test]
async fn a_cancel_of_the_decided_root_finishes_once_the_result_is_taken() {
    let (fx, _metrics) = fixture();
    let a = decided_over_the_line(&fx, false).await;
    fx.apply_task_command(cancel_command())
        .await
        .expect("the cancel applies");
    let reply = hand_the_root(&fx, &epoch_result_for(&a), None).await;
    assert!(reply.result().is_accepted(), "the result is accepted");

    fx.settle_task_at(&task_scope())
        .await
        .expect("the settle pass runs");

    let root = root(&fx).await;
    assert_eq!(
        root.status,
        AgentTaskStatus::Cancelled,
        "the cancel finishes"
    );
    assert_eq!(root.escrow.outstanding().count(), 0, "the ledger is closed");
}

#[tokio::test]
async fn a_refused_creation_over_the_line_settles() {
    let (fx, metrics) = fixture();
    let a = decided_over_the_line(&fx, true).await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the settle pass settles the refusal");

    assert!(!holds_the_child(&fx, &a).await, "the budget comes back");
    assert_eq!(refused_count(&metrics), 1);
}

#[tokio::test]
async fn a_settlement_that_promotes_still_promotes() {
    let (fx, _metrics) = fixture();
    let (a, b) = live_world(&fx).await;

    let reply = hand_the_root(&fx, &epoch_result_for(&a), None).await;

    assert!(reply.result().is_accepted(), "the result is accepted");
    let controller = controller(&fx).await;
    assert_eq!(
        controller
            .active()
            .iter()
            .map(|active| active.binding().wake_id().clone())
            .collect::<Vec<_>>(),
        vec![b.wake_id().clone()],
        "the parked occurrence takes the place"
    );
    assert!(controller.pending().is_empty());
    assert!(owes_a_creation(&fx).await, "the promoted epoch is owed");
}

#[tokio::test]
async fn an_epoch_result_whose_promotion_does_not_fit_frees_the_place() {
    let delta = size_change_across(false, |fx, a, _b| async move {
        let reply = hand_the_root(&fx, &epoch_result_for(&a), None).await;
        assert!(reply.result().is_accepted(), "the twin's result promotes");
        fx
    })
    .await;
    let (fx, _metrics) = fixture();
    let (a, b) = live_world(&fx).await;
    let admitted = controller(&fx).await.counters().admitted;
    pad_root_to(&fx, past_the_line_after(delta, 64)).await;

    let reply = hand_the_root(&fx, &epoch_result_for(&a), None).await;

    assert!(
        reply.result().is_accepted(),
        "the result is accepted, got {:?}",
        reply.result().status()
    );
    let controller = controller(&fx).await;
    assert!(controller.active().is_empty(), "the place frees");
    assert_eq!(
        controller.pending(),
        std::slice::from_ref(&b),
        "the occurrence stays parked"
    );
    assert_eq!(
        controller.counters().admitted,
        admitted,
        "nothing was admitted"
    );
    assert!(!owes_a_creation(&fx).await, "no creation is owed");
    assert!(
        !holds_the_child(&fx, &b).await,
        "no budget was debited for it"
    );
    assert!(
        !holds_the_child(&fx, &a).await,
        "the result's budget came back"
    );
    assert!(root(&fx).await.materialized_size_bytes() <= AGENT_TASK_MATERIALIZED_MAX_BYTES);
    fx.settle_task_at(&task_scope())
        .await
        .expect("the settle pass runs");
    let completed = format!("completed {}", a.wake_id());
    assert!(
        history_entries(&fx)
            .await
            .iter()
            .any(|(kind, detail)| *kind == AgentTaskHistoryKind::EpochSettled
                && *detail == completed),
        "the settlement is recorded"
    );
}

#[tokio::test]
async fn a_hand_release_over_the_line_applies() {
    let (fx, _metrics) = fixture();
    let a = decided_over_the_line(&fx, false).await;

    fx.apply_task_command(hand_release(&a))
        .await
        .expect("the hand release applies");

    assert!(controller(&fx).await.active().is_empty(), "the place frees");
}

#[tokio::test]
async fn a_promoting_hand_release_that_fits_still_promotes() {
    let (fx, _metrics) = fixture();
    let (a, b) = live_world_on(&fx, true).await;

    fx.apply_task_command(hand_release(&a))
        .await
        .expect("the hand release applies");

    let controller = controller(&fx).await;
    assert_eq!(
        controller
            .active()
            .iter()
            .map(|active| active.binding().wake_id().clone())
            .collect::<Vec<_>>(),
        vec![b.wake_id().clone()],
        "the parked occurrence takes the place"
    );
    assert!(
        holds_the_child(&fx, &b).await,
        "the promoted epoch's budget is debited"
    );
    assert!(
        holds_the_child(&fx, &a).await,
        "a hand release frees the place, not the budget"
    );
}

#[tokio::test]
async fn a_hand_release_whose_promotion_does_not_fit_frees_the_place() {
    let delta = size_change_across(true, |fx, a, b| async move {
        fx.apply_task_command(hand_release(&a))
            .await
            .expect("the twin's hand release applies");
        assert!(
            controller(&fx).await.pending().is_empty() && holds_the_child(&fx, &b).await,
            "the twin's hand release promotes"
        );
        fx
    })
    .await;
    let (fx, _metrics) = fixture();
    let (a, b) = live_world_on(&fx, true).await;
    let admitted = controller(&fx).await.counters().admitted;
    pad_root_to(&fx, past_the_line_after(delta, 64)).await;

    fx.apply_task_command(hand_release(&a))
        .await
        .expect("the hand release applies");

    let controller = controller(&fx).await;
    assert!(controller.active().is_empty(), "the place frees");
    assert_eq!(
        controller.pending(),
        std::slice::from_ref(&b),
        "the occurrence stays parked"
    );
    assert_eq!(
        controller.counters().admitted,
        admitted,
        "nothing was admitted"
    );
    assert!(
        !holds_the_child(&fx, &b).await,
        "no budget was debited for it"
    );
    assert!(
        state_at(&fx, &epoch_scopes_for(b.wake_id()).0)
            .await
            .is_none(),
        "no epoch was created for it"
    );
}

/// One occurrence the scanner delivered: its binding, how the controller
/// dispositioned it, and whether the scanner marked its entry terminal.
struct Occurrence {
    disposition: AgentWakeDisposition,
    marked_terminal: bool,
}

/// Parks one occurrence due at `due_at`, moves the clock past it, and has
/// the scanner deliver it.
async fn deliver(fx: &Fixture, due_at: u64) -> Occurrence {
    fx.schedule_wake(due_at, ScheduleRevision::INITIAL).await;
    fx.clock.store(due_at + 1_000, Ordering::SeqCst);
    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the scan pass runs");
    assert_eq!(scan.outcomes.len(), 1, "one occurrence was due");
    let AgentWakeScanOutcome::Dispositioned {
        disposition,
        marked,
        ..
    } = &scan.outcomes[0]
    else {
        panic!(
            "the controller dispositions the occurrence, got {:?}",
            scan.outcomes[0]
        );
    };
    Occurrence {
        disposition: disposition.clone(),
        marked_terminal: marked.is_terminal(),
    }
}

/// The code a command's refusal carries.
fn refused_code(
    result: Result<rakka_agent::AgentTaskEntityReply, rakka_agent::AgentTaskError>,
) -> String {
    match result {
        Err(error) => error.code().to_string(),
        Ok(other) => panic!("expected a refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn a_wake_delivery_to_the_decided_root_is_marked_terminal() {
    let (fx, _metrics) = fixture();
    decided_over_the_line(&fx, false).await;

    let occurrence = deliver(&fx, 2_005).await;

    assert!(
        matches!(occurrence.disposition, AgentWakeDisposition::Barred { .. }),
        "the retired gate bars the delivery, got {:?}",
        occurrence.disposition
    );
    assert!(occurrence.marked_terminal, "the scanner marks its entry");
}

#[tokio::test]
async fn a_coalesce_that_replaces_a_parked_occurrence_over_the_line_is_answered() {
    let (fx, _metrics) = fixture();
    let (_a, _b) = live_world(&fx).await;
    pad_root_to(&fx, LINE + 200).await;
    let c = scheduled_wake_binding(130_000, ScheduleRevision::INITIAL);

    fx.apply_task_command(wake_admission_command(c.clone()).expect("the command derives"))
        .await
        .expect("the delivery is answered");

    assert_eq!(
        controller(&fx).await.pending(),
        std::slice::from_ref(&c),
        "the latest occurrence replaced the parked one"
    );
}

#[tokio::test]
async fn an_admission_past_the_reserve_line_is_still_refused() {
    let (fx, _metrics) = fixture();
    create_root(&fx).await;
    pad_root_to(&fx, LINE - 100).await;
    let a = scheduled_wake_binding(5, ScheduleRevision::INITIAL);

    let refusal = fx
        .apply_task_command(wake_admission_command(a).expect("the command derives"))
        .await;

    assert_eq!(refused_code(refusal), "task-state-too-large");
    assert!(controller(&fx).await.active().is_empty());
}

#[tokio::test]
async fn a_park_past_the_reserve_line_is_still_refused() {
    let (fx, _metrics) = fixture();
    create_root(&fx).await;
    admit(&fx, &scheduled_wake_binding(5, ScheduleRevision::INITIAL)).await;
    pad_root_to(&fx, LINE - 50).await;
    let b = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);

    let refusal = fx
        .apply_task_command(wake_admission_command(b).expect("the command derives"))
        .await;

    assert_eq!(refused_code(refusal), "task-state-too-large");
    assert!(
        controller(&fx).await.pending().is_empty(),
        "nothing was parked"
    );
}

/// How many settled epochs the root counted as stranded results.
fn stranded_count(metrics: &InMemoryMetricsRecorder) -> usize {
    epochs_counted(metrics, "stranded")
}

/// The refusal an older build recorded for an epoch result it could not fit:
/// the code, and the payload `refuse` records.
fn refused_for_size() -> AgentExchangeResult {
    AgentExchangeResult::rejected(
        "task-state-too-large",
        "the materialized task record is 27446 bytes, which exceeds the 26624 byte limit",
        AgentExchangePayload::encode(
            AGENT_TASK_DECISION_PAYLOAD_TYPE,
            &AgentTaskDecision::Refused {
                code: "task-state-too-large".to_string(),
                status: AgentTaskStatus::WaitingForInput,
            },
        )
        .expect("the payload encodes"),
    )
}

/// Writes into the root's journal that it answered the epoch `binding`
/// derives with `result`: the state an older build left when it refused a
/// running epoch's result for the record's size. The fixed build never
/// records that refusal, so the journal is written directly, the record
/// surgery `forget_operations` makes.
async fn strand_the_result(fx: &Fixture, binding: &AgentWakeBinding, result: AgentExchangeResult) {
    let id = task_scope().persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    let mut state = record.state.clone();
    state.exchange_journal_mut().record_applied(
        epoch_result_operation_id(&tenant(), &goal_id(), binding.wake_id())
            .expect("the operation id derives"),
        AgentExchangeKind::EpochResult,
        result,
        fx.now(),
    );
    fx.tasks
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the rewritten record persists");
}

/// The root's history entries recording a repaired result.
async fn stranded_entries(fx: &Fixture) -> Vec<String> {
    history_entries(fx)
        .await
        .into_iter()
        .filter(|(kind, detail)| {
            *kind == AgentTaskHistoryKind::EpochSettled && detail.starts_with("result-refused ")
        })
        .map(|(_, detail)| detail)
        .collect()
}

/// The plain root with the wake due at 5 admitted and its epoch out, and
/// that epoch's escrow allocation.
async fn an_epoch_out(fx: &Fixture) -> (AgentWakeBinding, rakka_agent::AgentBudgetAllocation) {
    create_root(fx).await;
    let a = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(fx, &a).await;
    let allocated = *root(fx)
        .await
        .escrow
        .child(&epoch_child(a.wake_id()))
        .expect("the epoch's budget is out")
        .allocated();
    (a, allocated)
}

#[tokio::test]
async fn a_stranded_result_is_settled_as_cancelled_with_its_allocation_charged() {
    let (fx, metrics) = fixture();
    let (a, allocated) = an_epoch_out(&fx).await;
    assert!(
        AgentBudgetDimension::CONSERVED
            .iter()
            .any(|dimension| allocated.get(*dimension).unwrap_or(0) > 0),
        "the epoch holds some budget to charge"
    );
    let consumed_before = *root(&fx).await.escrow.consumed();
    strand_the_result(&fx, &a, refused_for_size()).await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the settle pass repairs the root");

    let repaired = root(&fx).await;
    assert!(!holds_the_child(&fx, &a).await, "the budget comes back");
    for dimension in AgentBudgetDimension::CONSERVED {
        assert_eq!(
            repaired.escrow.consumed().get(dimension) - consumed_before.get(dimension),
            allocated.get(dimension).unwrap_or(0),
            "the whole allocation is charged in {dimension:?}"
        );
    }
    let controller = repaired.wake_controller.expect("the controller exists");
    assert!(controller.active().is_empty(), "the place frees");
    assert_eq!(
        controller.lifecycle().consecutive_failures(),
        0,
        "a cancelled epoch neither grows nor resets the streak"
    );
    assert_eq!(stranded_count(&metrics), 1);

    fx.settle_task_at(&task_scope())
        .await
        .expect("the history flushes");
    assert_eq!(
        stranded_entries(&fx).await,
        vec![format!(
            "result-refused {} task-state-too-large",
            a.wake_id()
        )]
    );
    fx.tasks.reset_writes();
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles again");
    assert_eq!(fx.tasks.writes(), 0, "nothing is left to repair");
    assert_eq!(stranded_count(&metrics), 1);
}

#[tokio::test]
async fn the_genuine_result_after_the_repair_is_answered_from_the_journal() {
    let (fx, metrics) = fixture();
    let (a, _allocated) = an_epoch_out(&fx).await;
    strand_the_result(&fx, &a, refused_for_size()).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the settle pass repairs the root");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the history flushes");
    let consumed = *root(&fx).await.escrow.consumed();
    let entries = history_entries(&fx).await.len();

    let reply = hand_the_root(&fx, &epoch_result_for(&a), Some(metrics.clone())).await;

    assert_eq!(
        reply.result().status().rejection_code(),
        Some("task-state-too-large"),
        "the stored refusal answers"
    );
    assert_eq!(*root(&fx).await.escrow.consumed(), consumed);
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");
    assert_eq!(history_entries(&fx).await.len(), entries);
    assert_eq!(stranded_count(&metrics), 1);
    assert_eq!(epochs_counted(&metrics, "completed"), 0);
}

#[tokio::test]
async fn a_result_refused_for_another_reason_is_not_repaired() {
    let (fx, metrics) = fixture();
    let (a, _allocated) = an_epoch_out(&fx).await;
    let impostor = AgentTaskScope::new(
        tenant(),
        AgentTaskId::new("impostor").expect("the task id is valid"),
    )
    .expect("the scope is valid");
    let reply = hand_the_root(&fx, &epoch_result_from(&a, impostor), None).await;
    assert_eq!(
        reply.result().status().rejection_code(),
        Some("task-epoch-forged")
    );

    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    assert!(holds_the_child(&fx, &a).await, "the epoch still runs");
    assert_eq!(stranded_count(&metrics), 0);
}

#[tokio::test]
async fn an_accepted_result_with_the_child_open_is_not_repaired() {
    let (fx, metrics) = fixture();
    let (a, _allocated) = an_epoch_out(&fx).await;
    strand_the_result(
        &fx,
        &a,
        AgentExchangeResult::accepted(AgentExchangePayload::empty(
            AGENT_EPOCH_RESULT_OUTCOME_PAYLOAD_TYPE,
        )),
    )
    .await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    assert!(holds_the_child(&fx, &a).await);
    assert_eq!(stranded_count(&metrics), 0);
}

#[tokio::test]
async fn a_running_epoch_is_not_repaired() {
    let (fx, metrics) = fixture();
    let (a, _allocated) = an_epoch_out(&fx).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    fx.tasks.reset_writes();
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles again");

    assert_eq!(fx.tasks.writes(), 0, "a running epoch owes no repair");
    assert!(holds_the_child(&fx, &a).await);
    assert_eq!(stranded_count(&metrics), 0);
}

fn parallel_policy() -> AgentWakePolicy {
    let mut budget = rakka_agent::AgentBudgetAllocation::unbounded();
    budget.set(AgentBudgetDimension::ModelCalls, Some(8));
    budget.set(AgentBudgetDimension::LoopIterations, Some(1));
    AgentWakePolicy::new(
        [rakka_agent::AgentWakeTriggerKind::DurableTimer],
        budget,
        Some(60_000),
    )
    .expect("the wake policy is valid")
    .with_parallel_epochs(
        2,
        rakka_agent::AgentPolicyRef::new("merge-results").expect("a valid policy ref"),
    )
    .expect("the parallel policy is valid")
}

/// A refused creation and a stranded result met in one pass settle in one
/// write: against a pass that meets the refused creation alone, the stranded
/// result adds none.
#[tokio::test]
async fn a_refused_creation_and_a_stranded_result_settle_together() {
    async fn pass(strand: bool) -> (Fixture, Arc<InMemoryMetricsRecorder>, usize) {
        let (fx, metrics) = fixture();
        create_root_with(&fx, parallel_policy()).await;
        let a = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
        let b = scheduled_wake_binding(6, ScheduleRevision::INITIAL);
        admit(&fx, &a).await;
        fx.task_transport.inject(ExchangeFault::LoseEnvelope);
        admit(&fx, &b).await;
        squat(&fx, &b).await;
        assert!(holds_the_child(&fx, &a).await && holds_the_child(&fx, &b).await);
        if strand {
            strand_the_result(&fx, &a, refused_for_size()).await;
        }
        fx.tasks.reset_writes();
        fx.settle_task_at(&task_scope())
            .await
            .expect("one settle pass settles all there is");
        assert_eq!(
            holds_the_child(&fx, &a).await,
            !strand,
            "the stranded result is repaired, and a running epoch is not"
        );
        assert!(
            !holds_the_child(&fx, &b).await,
            "the refused creation is settled"
        );
        let writes = fx.tasks.writes();
        (fx, metrics, writes)
    }

    let (_fx, _metrics, refusal_alone) = pass(false).await;
    let (_fx, metrics, both) = pass(true).await;

    assert_eq!(both, refusal_alone, "one write settles the two ends");
    assert_eq!(refused_count(&metrics), 1);
    assert_eq!(stranded_count(&metrics), 1);
}

#[tokio::test]
async fn a_cancelling_root_with_a_stranded_result_finalizes() {
    let (fx, _metrics) = fixture();
    let (a, _allocated) = an_epoch_out(&fx).await;
    strand_the_result(&fx, &a, refused_for_size()).await;

    let reply = fx
        .apply_task_command(cancel_command())
        .await
        .expect("the cancel is answered");
    assert!(
        matches!(reply, rakka_agent::AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    for _pass in 0..3 {
        if root(&fx).await.status.is_terminal() {
            break;
        }
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }

    let root = root(&fx).await;
    assert_eq!(
        root.status,
        AgentTaskStatus::Cancelled,
        "the cancel finishes"
    );
    assert_eq!(root.escrow.outstanding().count(), 0, "the ledger is closed");
}

#[tokio::test]
async fn an_ended_root_takes_the_repair_as_a_settlement_alone() {
    let (fx, metrics) = fixture();
    let (a, _allocated) = an_epoch_out(&fx).await;
    fx.apply_task_command(AgentTaskEntityCommand::SubmitHumanResult {
        operation_id: rakka_agent::human_result_operation_id(
            &tenant(),
            task_scope().task(),
            "done",
        )
        .expect("the operation id derives"),
        submission: Box::new(rakka_agent::AgentHumanResultSubmission {
            principal: "user:operator".to_string(),
            definition_id: task_definition_id(),
            definition_version: rakka_agent::AgentRevisionNumber::INITIAL,
            result_schema: schema("ticket-result"),
            content: AgentTaskContent::inline(serde_json::json!({ "answer": "closed by hand" }))
                .expect("the content is inline-bounded"),
            evidence: Vec::new(),
            causation_id: rakka_agent_workflow::AgentCausationId::new("cause-done"),
            submitted_at: AgentTimestampMillis::new(0),
        }),
    })
    .await
    .expect("the person's result applies");
    assert_eq!(root(&fx).await.status, AgentTaskStatus::Completed);
    assert!(
        holds_the_child(&fx, &a).await,
        "the epoch's budget is still out"
    );
    strand_the_result(&fx, &a, refused_for_size()).await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the ended root settles");

    let root = root(&fx).await;
    assert_eq!(
        root.status,
        AgentTaskStatus::Completed,
        "nothing moves the status"
    );
    assert!(!holds_the_child(&fx, &a).await, "the budget comes back");
    let controller = root.wake_controller.expect("the controller exists");
    assert!(controller.active().is_empty(), "the place is released");
    assert!(
        controller.pending().is_empty(),
        "nothing is promoted or parked"
    );
    assert_eq!(stranded_count(&metrics), 1);
}

#[tokio::test]
async fn the_sharded_actor_repairs_a_stranded_result() {
    use rakka_agent::{
        init_agent_task_entity_sharding, registered_agent_task_entity_ref, AgentTaskEntityMessage,
        AgentTaskEntityShardingSettings,
    };
    use rakka_core::ActorSystem;
    use rakka_sharding::{ClusterSharding, EntityTypeKey};
    use std::time::Duration;

    let (fx, _metrics) = fixture();
    let (a, _allocated) = an_epoch_out(&fx).await;
    strand_the_result(&fx, &a, refused_for_size()).await;
    let system = ActorSystem::new("stranded-epoch-result-sharded");
    let sharding = ClusterSharding::get(&system);
    let key = EntityTypeKey::new("RakkaAgentTaskStrandedEpoch")
        .with_number_of_shards(4)
        .expect("the entity type key is valid");
    let settings = AgentTaskEntityShardingSettings::new(key)
        .with_idle_passivation(Duration::from_secs(60))
        .with_clock({
            let clock = fx.clock.clone();
            Arc::new(move || AgentTimestampMillis::new(clock.fetch_add(1, Ordering::SeqCst)))
        });
    let registration = init_agent_task_entity_sharding(
        &sharding,
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
        fx.router.clone(),
        settings,
    )
    .expect("task entity sharding initializes");
    let entity = registered_agent_task_entity_ref(&registration, &task_scope());
    let b = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);

    let reply = entity
        .ask(
            |reply_to| AgentTaskEntityMessage::Command {
                command: Box::new(wake_admission_command(b).expect("the command derives")),
                reply_to,
            },
            Duration::from_secs(2),
        )
        .await
        .expect("the task entity replies");

    assert!(
        matches!(reply, rakka_agent::AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    assert!(
        !holds_the_child(&fx, &a).await,
        "the actor's settle pass repaired the stranded result"
    );
}

#[tokio::test]
async fn a_live_goal_whose_ledger_the_charge_spends_applies_its_exhaustion_policy() {
    let (fx, metrics) = fixture();
    fx.instantiate_agent().await;
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the governed root is created");
    let a = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let b = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    admit(&fx, &a).await;
    admit(&fx, &b).await;
    assert_eq!(
        controller(&fx).await.pending(),
        std::slice::from_ref(&b),
        "b waits"
    );
    let goal_before = root(&fx)
        .await
        .goal_state
        .as_ref()
        .expect("the goal is governed")
        .status();
    strand_the_result(&fx, &a, refused_for_size()).await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the settle pass repairs the root");

    assert_eq!(stranded_count(&metrics), 1);
    let goal_after = root(&fx)
        .await
        .goal_state
        .as_ref()
        .expect("the goal is governed")
        .status();
    assert_ne!(
        goal_after, goal_before,
        "the worst-case charge leaves the ledger short with b waiting, so the goal's exhaustion policy moves it"
    );
}

/// A governed root whose goal allows one loop iteration in all, under the
/// exhaustion `action`, with its one epoch run to the end: the goal has spent
/// all it had, and the next occurrence cannot be paid for.
async fn spent_goal(fx: &Fixture, action: rakka_agent::AgentGoalExhaustionAction) {
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.allocation = rakka_agent::AgentBudgetAllocation {
        loop_iterations: Some(1),
        ..rakka_agent::AgentBudgetAllocation::unbounded()
    };
    spec.exhaustion.default = action;
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the governed root is created");
    let first = deliver(fx, 5).await;
    assert!(first.disposition.is_admission(), "{:?}", first.disposition);
    let (epoch, run) = epoch_scopes_for(first.disposition.wake_id());
    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch converges");
    assert!(controller(fx).await.active().is_empty(), "the epoch ended");
}

/// How much the delivery that finds the spent goal grows the root, measured
/// on a twin fixture: the parked occurrence and what the exhaustion policy
/// records.
async fn growth_of_the_exhausting_delivery(action: rakka_agent::AgentGoalExhaustionAction) -> i64 {
    let (twin, _metrics) = fixture();
    spent_goal(&twin, action).await;
    let before = root(&twin).await.materialized_size_bytes();
    let occurrence = deliver(&twin, 1_000_005).await;
    assert!(
        matches!(
            occurrence.disposition,
            AgentWakeDisposition::Deferred { .. }
        ),
        "{:?}",
        occurrence.disposition
    );
    let after = root(&twin).await.materialized_size_bytes();
    i64::try_from(after).expect("sizes fit") - i64::try_from(before).expect("sizes fit")
}

#[tokio::test]
async fn a_spent_goal_near_the_line_still_parks_at_the_occurrence_it_cannot_pay_for() {
    let action = rakka_agent::AgentGoalExhaustionAction::Park;
    let delta = growth_of_the_exhausting_delivery(action).await;
    let (fx, _metrics) = fixture();
    spent_goal(&fx, action).await;
    // The parked occurrence fits under the reserve line; what the exhaustion
    // policy records on top of it takes the record 16 bytes past it.
    pad_root_to(&fx, past_the_line_after(delta, 16)).await;

    let occurrence = deliver(&fx, 1_000_005).await;

    assert!(
        matches!(
            occurrence.disposition,
            AgentWakeDisposition::Deferred { .. }
        ),
        "{:?}",
        occurrence.disposition
    );
    let root = root(&fx).await;
    let goal = root.goal_state.as_ref().expect("the goal is governed");
    assert_eq!(goal.status(), rakka_agent::AgentGoalStatus::Waiting);
    assert!(
        matches!(
            goal.wait(),
            Some(rakka_agent::AgentGoalWaitReason::BudgetExhausted { .. })
        ),
        "the goal is parked for its budget, got {:?}",
        goal.wait()
    );
    assert_eq!(root.materialized_size_bytes(), LINE + 16);
}

#[tokio::test]
async fn a_spent_goal_near_the_line_still_terminates_at_the_occurrence_it_cannot_pay_for() {
    let action = rakka_agent::AgentGoalExhaustionAction::Terminate;
    let delta = growth_of_the_exhausting_delivery(action).await;
    let (fx, _metrics) = fixture();
    spent_goal(&fx, action).await;
    pad_root_to(&fx, past_the_line_after(delta, 16)).await;

    let occurrence = deliver(&fx, 1_000_005).await;

    assert!(
        matches!(
            occurrence.disposition,
            AgentWakeDisposition::Deferred { .. }
        ),
        "{:?}",
        occurrence.disposition
    );
    let root = root(&fx).await;
    assert!(
        root.goal_state
            .as_ref()
            .expect("the goal is governed")
            .status()
            .is_terminal(),
        "the goal ended"
    );
    assert!(root.status.is_terminal(), "the root ended with its goal");
}

// --- the end the pass finds reaches whoever waits on the root (#281) -------

/// A governed continuous root whose goal ends the root once its budget is
/// spent, with the wake due at 5 out and the wake due at 65,000 parked. With
/// `one_iteration`, the goal's whole budget is the one iteration the first
/// epoch spends.
async fn root_its_policy_ends(
    fx: &Fixture,
    one_iteration: bool,
    on_a_board: bool,
) -> AgentWakeBinding {
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    if one_iteration {
        spec.allocation = rakka_agent::AgentBudgetAllocation {
            loop_iterations: Some(1),
            ..rakka_agent::AgentBudgetAllocation::unbounded()
        };
    }
    spec.exhaustion.default = rakka_agent::AgentGoalExhaustionAction::Terminate;
    let mut command = continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(spec, true),
    );
    if on_a_board {
        let AgentTaskEntityCommand::Create { creation, .. } = &mut command else {
            panic!("the helper builds a creation");
        };
        creation.definition = task_definition();
        creation.team = Some(team_board::team_scope().team().clone());
    }
    fx.apply_task_command(command)
        .await
        .expect("the governed root is created");
    let a = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let b = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    admit(fx, &a).await;
    admit(fx, &b).await;
    let controller = controller(fx).await;
    assert_eq!(
        (controller.active().len(), controller.pending()),
        (1, std::slice::from_ref(&b)),
        "one occurrence is out, one is parked"
    );
    a
}

/// A human-owned finite task that depends on the root.
async fn dependent_on_the_root(fx: &Fixture) -> AgentTaskScope {
    const DEPENDENT: &str = "waiting";
    let scope = AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(DEPENDENT).expect("the task id is valid"),
    )
    .expect("the scope is valid");
    let mut command = continuous_control_creation_command(AgentGoalMode::Finite);
    let AgentTaskEntityCommand::Create {
        operation_id,
        creation,
    } = &mut command
    else {
        panic!("the helper builds a creation");
    };
    *operation_id =
        AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, DEPENDENT, "1"])
            .expect("the operation id derives");
    creation.goal = None;
    creation.dependencies = vec![rakka_agent::AgentTaskDependencyDeclaration::new(
        task_scope().task().clone(),
    )];
    fx.apply_task_command_at(&scope, command)
        .await
        .expect("the dependent is created");
    assert_eq!(status_at(fx, &scope).await, AgentTaskStatus::Blocked);
    scope
}

async fn status_at(fx: &Fixture, scope: &AgentTaskScope) -> AgentTaskStatus {
    state_at(fx, scope)
        .await
        .and_then(|state| state.status())
        .expect("the task is created")
}

/// How many exchanges the stored record at `scope` still owes.
async fn owed_at(fx: &Fixture, scope: &AgentTaskScope) -> usize {
    state_at(fx, scope)
        .await
        .expect("the task exists")
        .exchange_journal()
        .outstanding()
        .len()
}

async fn settle(fx: &Fixture, scope: &AgentTaskScope) -> rakka_agent::AgentTaskProgress {
    fx.settle_task_at(scope).await.expect("the task settles")
}

/// The pass settles a stranded epoch's end after its drive, the goal's policy
/// ends the root for its spent budget, and the end does not record what the
/// root's dependents are owed. The same pass works it out and sends it.
#[tokio::test]
async fn a_goal_the_pass_ends_over_its_budget_tells_its_dependents() {
    let (fx, _metrics) = fixture();
    let a = root_its_policy_ends(&fx, false, false).await;
    let waiting = dependent_on_the_root(&fx).await;
    strand_the_result(&fx, &a, refused_for_size()).await;

    let progress = settle(&fx, &task_scope()).await;

    assert_eq!(root(&fx).await.status, AgentTaskStatus::Failed);
    assert_eq!(progress.outstanding, 0);
    assert_eq!(status_at(&fx, &waiting).await, AgentTaskStatus::Cancelled);
}

/// The same end on a root a team's board governs: the board hears in the pass
/// that ends the root, and closes the entry.
#[tokio::test]
async fn a_goal_the_pass_ends_over_its_budget_closes_its_board_entry() {
    let (fx, _metrics) = fixture();
    team_board::create_the_team(&fx).await;
    let a = root_its_policy_ends(&fx, false, true).await;
    team_board::post_the_task(&fx).await;
    let open = team_board::entry(&fx)
        .await
        .expect("the board holds the entry");
    assert!(
        !matches!(open.status, rakka_agent::AgentTeamBoardEntryStatus::Done),
        "the entry is open"
    );
    strand_the_result(&fx, &a, refused_for_size()).await;

    let progress = settle(&fx, &task_scope()).await;

    let root = root(&fx).await;
    assert_eq!(root.status, AgentTaskStatus::Failed);
    assert_eq!(progress.outstanding, 0);
    assert!(root.team_terminal_notice_settled, "the board answered");
    assert_eq!(
        team_board::entry(&fx)
            .await
            .expect("the board holds the entry")
            .status,
        rakka_agent::AgentTeamBoardEntryStatus::Done
    );
}

/// The same policy, when a delivery brings the epoch's result. A delivery
/// sends nothing, so the host rule's one pass after it tells the dependent.
#[tokio::test]
async fn a_goal_a_delivery_ends_over_its_budget_tells_its_dependents_on_the_next_pass() {
    let (fx, _metrics) = fixture();
    let a = root_its_policy_ends(&fx, true, false).await;
    let waiting = dependent_on_the_root(&fx).await;

    let reply = hand_the_root(&fx, &epoch_result_for(&a), None).await;

    assert!(reply.result().is_accepted());
    assert_eq!(root(&fx).await.status, AgentTaskStatus::Failed);
    assert_eq!(owed_at(&fx, &task_scope()).await, 1);
    assert_eq!(status_at(&fx, &waiting).await, AgentTaskStatus::Blocked);

    let progress = settle(&fx, &task_scope()).await;
    assert_eq!(progress.outstanding, 0);
    assert_eq!(status_at(&fx, &waiting).await, AgentTaskStatus::Cancelled);
}

/// Only an end earns the second send. An epoch a pass promotes on an open
/// root is created by the next pass.
#[tokio::test]
async fn an_epoch_the_pass_promotes_is_created_on_the_next_pass() {
    let (fx, _metrics) = fixture();
    let (a, b) = live_world_on(&fx, true).await;
    strand_the_result(&fx, &a, refused_for_size()).await;
    let (epoch, _run) = epoch_scopes_for(b.wake_id());

    let progress = settle(&fx, &task_scope()).await;

    assert!(!root(&fx).await.status.is_terminal(), "the root is open");
    assert_eq!(
        controller(&fx)
            .await
            .active()
            .iter()
            .map(|active| active.binding().wake_id().clone())
            .collect::<Vec<_>>(),
        vec![b.wake_id().clone()],
        "the pass promoted the parked occurrence"
    );
    assert_eq!(progress.outstanding, 1);
    assert!(owes_a_creation(&fx).await);
    assert!(state_at(&fx, &epoch).await.is_none(), "not created yet");

    let progress = settle(&fx, &task_scope()).await;
    assert_eq!(progress.outstanding, 0);
    assert!(state_at(&fx, &epoch).await.is_some(), "created");
}

/// How many admissions `rakka.agent.epochs` counted, over its observations.
fn admissions_counted(metrics: &InMemoryMetricsRecorder) -> u64 {
    metrics
        .snapshot()
        .observations_named(METRIC_AGENT_EPOCHS)
        .iter()
        .filter(|observation| {
            observation
                .attributes()
                .iter()
                .any(|attribute| attribute.key() == "outcome" && attribute.value() == "admitted")
        })
        .map(|observation| observation.value() as u64)
        .sum()
}

/// The epoch the repair promotes counts as admitted, as one any other
/// transition admits does (issue #297). The repair settles the stranded
/// epoch, which frees the place, and the parked occurrence takes it. The
/// controller's own counter moved and the metric did not.
#[tokio::test]
async fn an_epoch_the_repair_promotes_is_counted_as_admitted() {
    let (fx, metrics) = fixture();
    let (a, b) = live_world_on(&fx, true).await;
    let admitted = controller(&fx).await.counters().admitted;
    assert_eq!(admissions_counted(&metrics), admitted, "the measure itself");
    strand_the_result(&fx, &a, refused_for_size()).await;

    settle(&fx, &task_scope()).await;

    let repaired = controller(&fx).await;
    assert_eq!(
        repaired
            .active()
            .iter()
            .map(|active| active.binding().wake_id().clone())
            .collect::<Vec<_>>(),
        vec![b.wake_id().clone()],
        "the repair promoted the parked occurrence"
    );
    assert_eq!(repaired.counters().admitted, admitted + 1);
    assert_eq!(admissions_counted(&metrics), admitted + 1);

    settle(&fx, &task_scope()).await;
    assert_eq!(
        admissions_counted(&metrics),
        admitted + 1,
        "a pass that admits nothing counts nothing"
    );
}

/// Why the host rule asks for a closed ledger. An epoch owes its result only
/// once its run's budget is home, so an ended epoch can report nothing owed
/// and still come to owe its result later.
#[tokio::test]
async fn an_ended_epoch_whose_budget_is_still_out_reports_nothing_owed_yet() {
    use common::ended_run::{twist, Twist};

    let (mut fx, _metrics) = fixture();
    create_root(&fx).await;
    let a = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, &a).await;
    let (epoch, run) = epoch_scopes_for(a.wake_id());
    let plain = fx.router.clone();
    twist(&mut fx, Twist::HoldSettlements);
    for _round in 0..16 {
        if status_at(&fx, &epoch).await.is_terminal() {
            break;
        }
        settle(&fx, &epoch).await;
        let mut entity = fx.run_at(&run);
        if entity.recover(fx.now()).await.is_ok() {
            entity
                .settle_side_effects(&fx.router, fx.now())
                .await
                .expect("the run settles");
            fx.dispatcher
                .drive(&mut entity, &fx.router, fx.now())
                .await
                .expect("the run's calls are driven");
        }
    }
    assert_eq!(status_at(&fx, &epoch).await, AgentTaskStatus::Completed);

    // However often the host settles the ended epoch, only its run can bring
    // the budget home.
    for _pass in 0..3 {
        let progress = settle(&fx, &epoch).await;
        assert_eq!(progress.outstanding, 0, "nothing is owed yet");
        let held = state_at(&fx, &epoch)
            .await
            .and_then(|state| state.snapshot())
            .expect("the epoch snapshots");
        assert_eq!(held.outstanding_escrow, 1, "the ledger says why");
    }
    assert_eq!(controller(&fx).await.active().len(), 1, "the slot is taken");

    // The run's budget comes home, and only now is the result owed.
    fx.router = plain;
    let mut entity = fx.run_at(&run);
    entity.recover(fx.now()).await.expect("the run recovers");
    entity
        .settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    let closed = state_at(&fx, &epoch)
        .await
        .and_then(|state| state.snapshot())
        .expect("the epoch snapshots");
    assert_eq!(closed.outstanding_escrow, 0);
    assert_eq!(owed_at(&fx, &epoch).await, 1, "the result is owed");
    assert_eq!(controller(&fx).await.active().len(), 1, "and not sent");

    let progress = settle(&fx, &epoch).await;
    assert_eq!(progress.outstanding, 0);
    assert!(
        controller(&fx).await.active().is_empty(),
        "the slot is free"
    );
}
