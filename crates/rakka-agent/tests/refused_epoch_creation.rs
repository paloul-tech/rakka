//! A refused epoch creation ends the epoch it would have started (issue
//! #246).
//!
//! A continuous goal's root owes each admitted epoch's creation to the
//! epoch's own derived task scope. When that target refuses, the root settles
//! the refusal as a failed epoch that consumed nothing: it releases the
//! occurrence, returns the epoch's escrow, records the refusal and counts it
//! toward the failure streak, so backoff and escalation govern a target that
//! refuses every time. The target answers `accepted` when the task already at
//! its scope is this root's own epoch for this wake, so a creation re-driven
//! after the target's exchange journal forgot the first delivery never reads
//! as a refusal while the epoch runs.
//!
//! Design: `docs/superpowers/specs/2026-12-01-refused-epoch-creation-design.md`.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::*;
use rakka_agent::testkit::{CrashPoint, ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    load_agent_task_state, wake_admission_command, AgentExchangeEnvelope, AgentExchangeParticipant,
    AgentExchangeState, AgentGoalId, AgentGoalMode, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskCreation,
    AgentTaskEntityCommand, AgentTaskHistoryKind, AgentTaskId, AgentTaskOutcome,
    AgentTaskOwnership, AgentTaskParticipant, AgentTaskState, AgentTaskStatus, AgentWakeBinding,
    AgentWakeControllerState, AgentWakeDisposition, AgentWakeId, AgentWakePolicy,
    AgentWakeScanOutcome, AgentWakeTimerStatus, ScheduleRevision,
    AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE, AGENT_TASK_CREATION_PAYLOAD_TYPE,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION, METRIC_AGENT_EPOCHS,
};
use rakka_core::InMemoryMetricsRecorder;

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

/// How many settled epochs the root counted as refused.
fn refused_count(metrics: &InMemoryMetricsRecorder) -> usize {
    metrics
        .snapshot()
        .observations_named(METRIC_AGENT_EPOCHS)
        .iter()
        .filter(|observation| {
            observation
                .attributes()
                .iter()
                .any(|attribute| attribute.key() == "outcome" && attribute.value() == "refused")
        })
        .count()
}

/// The root's history entries recording a refused creation.
async fn refusal_entries(fx: &Fixture) -> Vec<String> {
    history_entries(fx)
        .await
        .into_iter()
        .filter(|(kind, detail)| {
            *kind == AgentTaskHistoryKind::EpochSettled && detail.starts_with("creation-refused ")
        })
        .map(|(_, detail)| detail)
        .collect()
}

/// Whether the root still owes a creation exchange.
async fn owes_a_creation(fx: &Fixture) -> bool {
    state_at(fx, &task_scope())
        .await
        .expect("the root exists")
        .exchange_journal()
        .outstanding()
        .iter()
        .any(|pending| pending.envelope().kind() == rakka_agent::AgentExchangeKind::Creation)
}

async fn state_at(fx: &Fixture, scope: &rakka_agent::AgentTaskScope) -> Option<AgentTaskState> {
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
    let task = rakka_agent::epoch_task_id_for_wake(wake).expect("the epoch task derives");
    let run =
        rakka_agent::run_id_for_assignment(&task, rakka_agent::AgentAssignmentGeneration::new(1))
            .expect("the epoch run derives");
    rakka_agent::AgentEscrowChildId::for_run(&run).expect("the child id derives")
}

/// Admits the wake due at 5 while the transport loses its creation's first
/// delivery, and returns the creation the root still owes.
async fn outstanding_creation(fx: &Fixture, binding: &AgentWakeBinding) -> AgentExchangeEnvelope {
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    fx.apply_task_command(wake_admission_command(binding.clone()).expect("the command derives"))
        .await
        .expect("the admission applies");
    let state = state_at(fx, &task_scope()).await.expect("the root exists");
    let owed: Vec<_> = state
        .exchange_journal()
        .outstanding()
        .iter()
        .map(|pending| pending.envelope().clone())
        .filter(|envelope| envelope.kind() == rakka_agent::AgentExchangeKind::Creation)
        .collect();
    assert_eq!(owed.len(), 1, "the lost creation is still owed");
    owed.into_iter().next().expect("one creation")
}

/// Delivers `envelope` straight to the participant over the epoch scope's
/// loaded state, as a delivery whose journal entry has aged out reaches it.
async fn deliver_past_the_journal(
    fx: &Fixture,
    binding: &AgentWakeBinding,
    envelope: &AgentExchangeEnvelope,
) -> (
    AgentTaskState,
    AgentTaskState,
    rakka_agent::AgentExchangeResult,
) {
    let (epoch_scope, _run) = epoch_scopes_for(binding.wake_id());
    let mut state = state_at(fx, &epoch_scope)
        .await
        .expect("the epoch scope is taken");
    let before = state.clone();
    let transition = AgentTaskParticipant.apply(&mut state, envelope, fx.now());
    (before, state, transition.result().clone())
}

#[tokio::test]
async fn a_redelivered_creation_of_an_existing_epoch_is_accepted() {
    let (fx, _metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let envelope = outstanding_creation(&fx, &binding).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles and delivers the creation");

    let (before, after, result) = deliver_past_the_journal(&fx, &binding, &envelope).await;

    assert!(
        result.is_accepted(),
        "the root's own epoch is adopted, got {:?}",
        result.status().rejection_code()
    );
    assert_eq!(after, before, "adopting mutates nothing");
}

#[tokio::test]
async fn a_redelivered_creation_of_an_ended_epoch_is_accepted() {
    let (fx, _metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let envelope = outstanding_creation(&fx, &binding).await;
    let (epoch_scope, run_scope) = epoch_scopes_for(binding.wake_id());
    fx.pump_epoch(&epoch_scope, &run_scope)
        .await
        .expect("the epoch converges");
    assert_eq!(
        state_at(&fx, &epoch_scope)
            .await
            .and_then(|state| state.status()),
        Some(AgentTaskStatus::Completed)
    );

    let (before, after, result) = deliver_past_the_journal(&fx, &binding, &envelope).await;

    assert!(
        result.is_accepted(),
        "an ended epoch is still the root's own, got {:?}",
        result.status().rejection_code()
    );
    assert_eq!(after, before, "adopting mutates nothing");
    let outcome: AgentTaskOutcome = result
        .payload()
        .decode(AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE)
        .expect("the outcome decodes");
    assert_eq!(outcome.status, AgentTaskStatus::Completed);
}

#[tokio::test]
async fn a_squatter_at_the_epoch_scope_is_still_refused() {
    let (fx, _metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let envelope = outstanding_creation(&fx, &binding).await;
    squat(&fx, &binding).await;

    let (_before, _after, result) = deliver_past_the_journal(&fx, &binding, &envelope).await;

    assert_eq!(
        result.status().rejection_code(),
        Some("task-already-created")
    );
}

/// Takes the epoch scope with a task built from the root's own creation with
/// one bound field changed, so the adopt check sees a near-copy of its epoch.
async fn squat_with_one_field_changed(
    fx: &Fixture,
    binding: &AgentWakeBinding,
    envelope: &AgentExchangeEnvelope,
    change: impl FnOnce(&mut AgentTaskCreation),
) {
    let mut creation: AgentTaskCreation = envelope
        .payload()
        .decode(AGENT_TASK_CREATION_PAYLOAD_TYPE)
        .expect("the creation decodes");
    // Human-owned and unassigned, so the squatter owes no run of its own.
    creation.definition = creation
        .definition
        .with_ownership(AgentTaskOwnership::Human);
    creation.assignee = None;
    change(&mut creation);
    let (epoch_scope, _run) = epoch_scopes_for(binding.wake_id());
    fx.apply_task_command_at(
        &epoch_scope,
        AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, "squatter", "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(creation),
        },
    )
    .await
    .expect("the near-copy takes the epoch's scope");
}

/// The adopt check's three comparisons, one at a time: a task at the epoch's
/// scope that differs from the root's epoch in any one of them is not that
/// epoch.
#[tokio::test]
async fn a_task_differing_in_parent_goal_or_wake_is_still_refused() {
    type Change = fn(&mut AgentTaskCreation);
    let changes: [(&str, Change); 3] = [
        ("parent", |creation| {
            creation.parent = Some(AgentTaskId::new("another-root").expect("a valid task id"));
        }),
        ("goal", |creation| {
            creation.goal = Some(AgentGoalId::new("another-goal").expect("a valid goal id"));
        }),
        ("wake", |creation| {
            creation.wake = Some(AgentWakeId::new("wake-another").expect("a valid wake id"));
        }),
    ];
    for (field, change) in changes {
        let (fx, _metrics) = fixture();
        create_root(&fx).await;
        let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
        let envelope = outstanding_creation(&fx, &binding).await;
        squat_with_one_field_changed(&fx, &binding, &envelope, change).await;

        let (_before, _after, result) = deliver_past_the_journal(&fx, &binding, &envelope).await;

        assert_eq!(
            result.status().rejection_code(),
            Some("task-already-created"),
            "a task with another {field} is not the root's epoch"
        );
    }
}

#[tokio::test]
async fn a_refused_creation_frees_the_slot_and_returns_the_budget() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let available = root(&fx).await.escrow.available_allocation();
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    squat(&fx, &binding).await;

    admit(&fx, &binding).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    let root = root(&fx).await;
    let controller = root.wake_controller.clone().expect("the controller exists");
    assert!(controller.active().is_empty(), "the slot is free");
    assert!(
        root.escrow.child(&epoch_child(binding.wake_id())).is_none(),
        "the epoch's escrow is returned"
    );
    assert_eq!(root.escrow.available_allocation(), available);
    assert_eq!(controller.lifecycle().consecutive_failures(), 1);
    assert_eq!(
        refusal_entries(&fx).await,
        vec![format!(
            "creation-refused {} task-already-created",
            binding.wake_id()
        )]
    );
    assert_eq!(refused_count(&metrics), 1);
}

#[tokio::test]
async fn the_parked_occurrence_follows_after_the_backoff() {
    let (fx, _metrics) = fixture();
    create_root(&fx).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    squat(&fx, &first).await;
    // The first creation's delivery is lost, so the second occurrence parks
    // behind a slot that is still held; the second delivery's settle pass
    // then delivers the creation and meets the refusal.
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &first).await;
    admit(&fx, &second).await;

    let state = controller(&fx).await;
    assert!(state.active().is_empty(), "the refused wake released");
    assert_eq!(state.pending().len(), 1, "the backoff held the promotion");
    let until = state
        .lifecycle()
        .backoff_until()
        .expect("the backoff is in force");
    let slot = state
        .lifecycle()
        .rewakes()
        .backoff
        .expect("the backoff re-wake is owed");
    assert_eq!(slot.due_at, until);
    assert!(slot.parked, "the settle pass parked it durably");

    fx.clock.store(until.as_millis() + 1, Ordering::SeqCst);
    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the retry pass runs");
    assert_eq!(scan.outcomes.len(), 1);
    let AgentWakeScanOutcome::Dispositioned {
        disposition,
        marked,
        ..
    } = &scan.outcomes[0]
    else {
        panic!("the retry dispositions, got {:?}", scan.outcomes[0]);
    };
    assert!(matches!(disposition, AgentWakeDisposition::Retried { .. }));
    assert_eq!(*marked, AgentWakeTimerStatus::Fired);

    let state = controller(&fx).await;
    assert!(state.pending().is_empty());
    assert_eq!(state.active()[0].binding().wake_id(), second.wake_id());
    let (epoch_scope, _run) = epoch_scopes_for(second.wake_id());
    assert!(
        state_at(&fx, &epoch_scope).await.is_some(),
        "the retried promotion created its epoch"
    );
}

#[tokio::test]
async fn a_hand_release_before_the_refusal_still_returns_the_budget() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &binding).await;
    squat(&fx, &binding).await;
    assert!(
        owes_a_creation(&fx).await,
        "the lost creation is still owed"
    );

    fx.apply_task_command(AgentTaskEntityCommand::CompleteWakeOccurrence {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Command,
            [TENANT, TASK, "manual-release"],
        )
        .expect("the operation id derives"),
        wake: binding.wake_id().clone(),
    })
    .await
    .expect("the hand release applies");

    let root = root(&fx).await;
    assert!(
        root.escrow.child(&epoch_child(binding.wake_id())).is_none(),
        "the refusal returned the budget a hand release left out"
    );
    assert_eq!(
        root.wake_controller
            .expect("the controller exists")
            .lifecycle()
            .consecutive_failures(),
        1
    );
    assert_eq!(refused_count(&metrics), 1);
}

/// The world a lost creation leaves: the root holds the slot and owes the
/// creation, and a squatter waits at the epoch's scope to refuse it.
async fn world_owing_a_refused_creation(
) -> (Fixture, Arc<InMemoryMetricsRecorder>, AgentWakeBinding) {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &binding).await;
    squat(&fx, &binding).await;
    (fx, metrics, binding)
}

/// Asserts the refusal of `wakes` settled exactly once each.
async fn assert_settled_once(
    fx: &Fixture,
    metrics: &InMemoryMetricsRecorder,
    wakes: &[&AgentWakeBinding],
    counted: std::ops::RangeInclusive<usize>,
    window: &str,
) {
    let root = root(fx).await;
    let controller = root.wake_controller.clone().expect("the controller exists");
    assert!(
        controller.active().is_empty(),
        "{window}: the slots are free"
    );
    for binding in wakes {
        assert!(
            root.escrow.child(&epoch_child(binding.wake_id())).is_none(),
            "{window}: the escrow of {} is returned",
            binding.wake_id()
        );
    }
    assert_eq!(
        controller.lifecycle().consecutive_failures(),
        wakes.len() as u32,
        "{window}: each refusal counted once toward the streak"
    );
    assert_eq!(
        refusal_entries(fx).await.len(),
        wakes.len(),
        "{window}: one history entry per refusal"
    );
    let count = refused_count(metrics);
    assert!(
        counted.contains(&count),
        "{window}: {count} refused counts, expected {counted:?}"
    );
}

/// Every write of the settle pass that meets the refusal, killed on either
/// side of its compare-and-set or lost to a second writer: the next pass
/// settles the refusal, once. The window where the refusal itself settled but
/// the step did not commit is repaired from the still-active occurrence.
#[tokio::test]
async fn a_crash_after_the_drive_is_repaired_on_the_next_pass() {
    let (reference, _metrics, _binding) = world_owing_a_refused_creation().await;
    reference.tasks.reset_writes();
    reference
        .settle_task_at(&task_scope())
        .await
        .expect("the reference pass settles");
    let writes = reference.tasks.writes();

    let mut repaired_from_the_active_occurrence = false;
    for point in [
        CrashPoint::AfterWrite,
        CrashPoint::BeforeWrite,
        CrashPoint::ConflictBeforeWrite,
    ] {
        for nth in 1..=writes {
            let window = format!("{point:?} at write {nth}");
            let (fx, metrics, binding) = world_owing_a_refused_creation().await;
            fx.tasks.crash_at(nth, point);
            let _ = fx.settle_task_at(&task_scope()).await;
            fx.tasks.assert_crash_fired(nth, point);
            fx.tasks.survive();
            if controller(&fx).await.active().len() == 1 && !owes_a_creation(&fx).await {
                repaired_from_the_active_occurrence = true;
            }

            for _ in 0..2 {
                fx.settle_task_at(&task_scope())
                    .await
                    .unwrap_or_else(|error| panic!("{window}: the next pass settles: {error}"));
            }
            // A store that commits and then fails loses that commit's count:
            // the step learns of no commit, and the next pass finds nothing
            // left to settle. Telemetry, not correctness.
            let counted = if point == CrashPoint::AfterWrite {
                0..=1
            } else {
                1..=1
            };
            assert_settled_once(&fx, &metrics, &[&binding], counted, &window).await;
        }
    }
    assert!(
        repaired_from_the_active_occurrence,
        "some window left the refusal settled and the slot held"
    );
}

/// Two parallel epochs, both refused in one drive. A lost compare-and-set at
/// any write of that pass — including the drive's second settlement, after
/// the first refusal settled — leaves the refusals to the next pass, which
/// settles each once.
#[tokio::test]
async fn a_drive_that_fails_after_settling_the_refusal_leaves_it_for_the_next_pass() {
    async fn world() -> (
        Fixture,
        Arc<InMemoryMetricsRecorder>,
        AgentWakeBinding,
        AgentWakeBinding,
    ) {
        let (fx, metrics) = fixture();
        create_root_with(&fx, parallel_policy()).await;
        let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
        let second = scheduled_wake_binding(10, ScheduleRevision::INITIAL);
        fx.task_transport.inject(ExchangeFault::LoseEnvelope);
        admit(&fx, &first).await;
        fx.task_transport.inject(ExchangeFault::LoseEnvelope);
        fx.task_transport.inject(ExchangeFault::LoseEnvelope);
        admit(&fx, &second).await;
        squat(&fx, &first).await;
        squat(&fx, &second).await;
        assert_eq!(controller(&fx).await.active().len(), 2);
        (fx, metrics, first, second)
    }

    let (reference, _metrics, _first, _second) = world().await;
    reference.tasks.reset_writes();
    reference
        .settle_task_at(&task_scope())
        .await
        .expect("the reference pass settles");
    let writes = reference.tasks.writes();

    let mut failed_after_the_first_settled = false;
    for nth in 1..=writes {
        let window = format!("conflict at write {nth}");
        let (fx, metrics, first, second) = world().await;
        fx.tasks.crash_at(nth, CrashPoint::ConflictBeforeWrite);
        let failed = fx.settle_task_at(&task_scope()).await.is_err();
        fx.tasks
            .assert_crash_fired(nth, CrashPoint::ConflictBeforeWrite);
        fx.tasks.survive();
        let state = state_at(&fx, &task_scope()).await.expect("the root exists");
        let journal = state.exchange_journal();
        let owed_first = journal
            .pending_exchange(&epoch_creation_operation(&first))
            .is_some();
        let owed_second = journal
            .pending_exchange(&epoch_creation_operation(&second))
            .is_some();
        if failed && !owed_first && owed_second && controller(&fx).await.active().len() == 2 {
            failed_after_the_first_settled = true;
        }

        for _ in 0..2 {
            fx.settle_task_at(&task_scope())
                .await
                .unwrap_or_else(|error| panic!("{window}: the next pass settles: {error}"));
        }
        assert_settled_once(&fx, &metrics, &[&first, &second], 2..=2, &window).await;
    }
    assert!(
        failed_after_the_first_settled,
        "some window failed the drive after the first refusal settled"
    );
}

/// A Parallel policy admitting two epochs at once. Each epoch is bounded to
/// one loop iteration: a dimension an epoch budget leaves unbounded takes all
/// the root has left, which would leave nothing for the second epoch.
fn parallel_policy() -> AgentWakePolicy {
    let mut budget = rakka_agent::AgentBudgetAllocation::unbounded();
    budget.set(rakka_agent::AgentBudgetDimension::ModelCalls, Some(8));
    budget.set(rakka_agent::AgentBudgetDimension::LoopIterations, Some(1));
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

/// The operation id of the creation the root owes for `binding`'s epoch.
fn epoch_creation_operation(binding: &AgentWakeBinding) -> AgentOperationId {
    rakka_agent::epoch_admission_operation_id(&tenant(), &goal_id(), binding.wake_id())
        .expect("the operation id derives")
}

#[tokio::test]
async fn a_settled_refusal_is_settled_once() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    squat(&fx, &binding).await;
    admit(&fx, &binding).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    fx.tasks.reset_writes();
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles again");

    assert_eq!(fx.tasks.writes(), 0, "nothing is left to settle");
    assert_settled_once(&fx, &metrics, &[&binding], 1..=1, "after the third pass").await;
}

#[tokio::test]
async fn a_healthy_root_writes_nothing_on_its_settle_pass() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    fx.tasks.reset_writes();
    fx.settle_task_at(&task_scope())
        .await
        .expect("the idle root settles");
    assert_eq!(fx.tasks.writes(), 0, "an idle root writes nothing");

    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, &binding).await;
    fx.tasks.reset_writes();
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root with a running epoch settles");
    assert_eq!(
        fx.tasks.writes(),
        0,
        "a root with a running epoch writes nothing"
    );
    assert_eq!(refused_count(&metrics), 0);
}

#[tokio::test]
async fn an_accepted_creation_is_never_settled() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, &binding).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    let root = root(&fx).await;
    let controller = root.wake_controller.clone().expect("the controller exists");
    assert_eq!(
        controller.active().len(),
        1,
        "the running epoch holds its slot"
    );
    assert!(
        root.escrow.child(&epoch_child(binding.wake_id())).is_some(),
        "the running epoch holds its budget"
    );
    assert_eq!(controller.lifecycle().consecutive_failures(), 0);
    assert_eq!(refused_count(&metrics), 0);
    let (epoch_scope, _run) = epoch_scopes_for(binding.wake_id());
    assert!(
        state_at(&fx, &epoch_scope).await.is_some(),
        "the epoch exists"
    );
}
