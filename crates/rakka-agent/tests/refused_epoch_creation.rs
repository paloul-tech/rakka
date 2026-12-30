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

/// The same redelivery through the root's own settle pass: the reply to the
/// first delivery is lost, and the epoch's journal has forgotten it. The root
/// learns that its epoch runs. Neither task changes, and the root's history
/// records nothing.
#[tokio::test]
async fn an_adopted_epoch_leaves_the_root_as_it_was() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    fx.task_transport.inject(ExchangeFault::LoseReply);
    admit(&fx, &binding).await;
    let (epoch_scope, _run) = epoch_scopes_for(binding.wake_id());
    assert!(
        owes_a_creation(&fx).await,
        "the root never heard its creation was taken"
    );
    forget_exchanges_in(&fx.tasks, &epoch_scope.persistence_id()).await;
    let before = root(&fx).await;
    let epoch_before = state_at(&fx, &epoch_scope).await.expect("the epoch exists");
    let history = history_entries(&fx).await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles and sends the creation again");

    assert!(!owes_a_creation(&fx).await, "the creation is answered");
    assert_eq!(root(&fx).await, before, "the root's task is unchanged");
    assert_eq!(
        history_entries(&fx).await,
        history,
        "the root's history records nothing"
    );
    let epoch = state_at(&fx, &epoch_scope).await.expect("the epoch exists");
    assert_eq!(epoch.task(), epoch_before.task(), "the epoch is unchanged");
    assert_eq!(refused_count(&metrics), 0);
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

    // The refusal's backoff is in force though a hand freed the slot. Nothing
    // waits, so no re-wake is owed until an occurrence does.
    assert!(controller(&fx)
        .await
        .lifecycle()
        .rewakes()
        .backoff
        .is_none());
    let held = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    admit(&fx, &held).await;
    let state = controller(&fx).await;
    assert!(
        state.active().is_empty(),
        "the backoff holds the occurrence"
    );
    assert_eq!(state.pending().len(), 1);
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
    assert!(
        matches!(
            scan.outcomes.as_slice(),
            [AgentWakeScanOutcome::Dispositioned {
                disposition: AgentWakeDisposition::Retried { .. },
                marked: AgentWakeTimerStatus::Fired,
                ..
            }]
        ),
        "the re-wake was parked in the scanner's store: {:?}",
        scan.outcomes
    );
    let state = controller(&fx).await;
    assert!(state.pending().is_empty());
    assert_eq!(state.active()[0].binding().wake_id(), held.wake_id());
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
/// the step did not commit is repaired on the next pass.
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

fn operation(kind: AgentOperationKind, step: &str) -> AgentOperationId {
    AgentOperationId::new(kind, [TENANT, TASK, step]).expect("the operation id derives")
}

fn hand_release(binding: &AgentWakeBinding) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::CompleteWakeOccurrence {
        operation_id: operation(AgentOperationKind::Command, "manual-release"),
        wake: binding.wake_id().clone(),
    }
}

/// A wake policy whose failure streak escalates into a suspension after
/// `failures` failures.
fn escalating_policy(failures: u32) -> AgentWakePolicy {
    wake_policy()
        .with_failure_backoff(rakka_agent::AgentWakeBackoffPolicy {
            escalate_after_failures: Some(failures),
            ..rakka_agent::AgentWakeBackoffPolicy::DEFAULT
        })
        .expect("the backoff policy is valid")
}

/// The world #246's probe built: the root holds the first wake's slot and
/// owes its creation, a second occurrence parks behind it, and a squatter
/// waits at the first epoch's scope to refuse the creation.
async fn world_with_a_parked_second_occurrence() -> (
    Fixture,
    Arc<InMemoryMetricsRecorder>,
    AgentWakeBinding,
    AgentWakeBinding,
) {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &first).await;
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &second).await;
    squat(&fx, &first).await;
    (fx, metrics, first, second)
}

/// The state a build before issue #246 left behind, and #246's own probe:
/// the refusal settled, the slot still held, the escrow child still open, a
/// second occurrence parked. A crash at the write the settle-pass step makes
/// reproduces it, because that step is all a newer build adds. Any later
/// newer-build pass would settle it while the occurrence is still active, so the
/// world is handed over before one runs.
async fn world_an_older_build_left() -> (
    Fixture,
    Arc<InMemoryMetricsRecorder>,
    AgentWakeBinding,
    AgentWakeBinding,
) {
    let (reference, _metrics, _first, _second) = world_with_a_parked_second_occurrence().await;
    reference.tasks.reset_writes();
    reference
        .settle_task_at(&task_scope())
        .await
        .expect("the reference pass settles");
    let writes = reference.tasks.writes();
    for nth in 1..=writes {
        let (fx, metrics, first, second) = world_with_a_parked_second_occurrence().await;
        fx.tasks.crash_at(nth, CrashPoint::BeforeWrite);
        let _ = fx.settle_task_at(&task_scope()).await;
        fx.tasks.survive();
        let root = root(&fx).await;
        let held = root
            .wake_controller
            .as_ref()
            .is_some_and(|controller| controller.active().len() == 1);
        if held
            && !owes_a_creation(&fx).await
            && root.escrow.child(&epoch_child(first.wake_id())).is_some()
        {
            return (fx, metrics, first, second);
        }
    }
    panic!("no window left the refusal settled with the slot held");
}

#[tokio::test]
async fn the_stuck_state_an_older_build_left_is_repaired_after_a_hand_release() {
    let (fx, metrics, first, second) = world_an_older_build_left().await;
    assert_eq!(controller(&fx).await.pending().len(), 1);

    // The operator's hand release frees the slot; its settle pass finds the
    // refusal through the epoch's still-open escrow child, the only trace an
    // occurrence released by hand leaves.
    fx.apply_task_command(hand_release(&first))
        .await
        .expect("the hand release applies");

    let root = root(&fx).await;
    assert!(
        root.escrow.child(&epoch_child(first.wake_id())).is_none(),
        "the budget a hand release left out is returned"
    );
    let state = root.wake_controller.clone().expect("the controller exists");
    assert_eq!(state.lifecycle().consecutive_failures(), 1);
    let until = state
        .lifecycle()
        .backoff_until()
        .expect("the backoff is in force");
    assert!(
        state
            .lifecycle()
            .rewakes()
            .backoff
            .is_some_and(|slot| slot.parked),
        "the backoff re-wake is parked"
    );
    assert_eq!(state.pending().len(), 1, "the backoff holds the promotion");
    assert_eq!(refused_count(&metrics), 1);

    fx.clock.store(until.as_millis() + 1, Ordering::SeqCst);
    fx.wake_scanner()
        .scan_due()
        .await
        .expect("the retry pass runs");
    let state = controller(&fx).await;
    assert!(state.pending().is_empty());
    assert_eq!(state.active()[0].binding().wake_id(), second.wake_id());
}

#[tokio::test]
async fn a_running_epoch_released_by_hand_keeps_its_budget() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, &binding).await;
    let (epoch_scope, _run) = epoch_scopes_for(binding.wake_id());
    assert!(
        state_at(&fx, &epoch_scope).await.is_some(),
        "the epoch runs"
    );

    fx.apply_task_command(hand_release(&binding))
        .await
        .expect("the hand release applies");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    let root = root(&fx).await;
    assert!(
        root.escrow.child(&epoch_child(binding.wake_id())).is_some(),
        "the running epoch's budget waits for its result"
    );
    assert_eq!(
        root.wake_controller
            .expect("the controller exists")
            .lifecycle()
            .consecutive_failures(),
        0
    );
    assert_eq!(refused_count(&metrics), 0);
}

#[tokio::test]
async fn an_ended_goal_returns_the_budget_and_promotes_nothing() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &first).await;
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &second).await;
    squat(&fx, &first).await;
    let revision = controller(&fx).await.lifecycle().lifecycle_revision();

    fx.apply_task_command(AgentTaskEntityCommand::RetireContinuousGoal {
        operation_id: operation(AgentOperationKind::LifecycleTerminate, "retire"),
        expected_lifecycle_revision: revision,
        provenance: Box::new(provenance(13)),
    })
    .await
    .expect("the retire applies");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    let root = root(&fx).await;
    assert!(
        root.escrow.child(&epoch_child(first.wake_id())).is_none(),
        "the refused epoch's budget is returned"
    );
    let state = root.wake_controller.clone().expect("the controller exists");
    assert!(state.active().is_empty(), "nothing is active");
    let (second_epoch, _run) = epoch_scopes_for(second.wake_id());
    assert!(
        state_at(&fx, &second_epoch).await.is_none(),
        "the parked occurrence was not promoted"
    );
    assert_eq!(refused_count(&metrics), 1);
}

#[tokio::test]
async fn a_cancelling_root_admits_nothing_and_then_finalizes() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &first).await;
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &second).await;
    squat(&fx, &first).await;

    fx.apply_task_command(AgentTaskEntityCommand::Cancel {
        operation_id: operation(AgentOperationKind::Cancellation, "root-cancel"),
        reason: "operator".to_string(),
    })
    .await
    .expect("the cancel applies");

    let root_after = root(&fx).await;
    assert!(
        root_after
            .escrow
            .child(&epoch_child(first.wake_id()))
            .is_none(),
        "the refused epoch's budget is returned"
    );
    let state = root_after
        .wake_controller
        .clone()
        .expect("the controller exists");
    assert!(state.active().is_empty(), "nothing is admitted");
    let (second_epoch, _run) = epoch_scopes_for(second.wake_id());
    assert!(state_at(&fx, &second_epoch).await.is_none());
    assert_eq!(refused_count(&metrics), 1);

    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");
    assert_eq!(root(&fx).await.status, AgentTaskStatus::Cancelled);
}

/// Two parallel epochs refused in one pass: the step settles both in one
/// write. Against one refused epoch, the second costs the target's refusal
/// and the root's settlement of its reply, and nothing more.
#[tokio::test]
async fn two_refusals_settle_in_one_write() {
    async fn writes_of_the_pass(wakes: usize) -> (Fixture, Arc<InMemoryMetricsRecorder>, usize) {
        let (fx, metrics) = fixture();
        create_root_with(&fx, parallel_policy()).await;
        let bindings: Vec<_> = (0..wakes)
            .map(|index| scheduled_wake_binding(5 + index as u64, ScheduleRevision::INITIAL))
            .collect();
        for (index, binding) in bindings.iter().enumerate() {
            // Every creation owed so far is lost on this admission's pass.
            for _ in 0..=index {
                fx.task_transport.inject(ExchangeFault::LoseEnvelope);
            }
            admit(&fx, binding).await;
        }
        for binding in &bindings {
            squat(&fx, binding).await;
        }
        fx.tasks.reset_writes();
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
        let writes = fx.tasks.writes();
        (fx, metrics, writes)
    }

    let (_one, _metrics, one) = writes_of_the_pass(1).await;
    let (fx, metrics, two) = writes_of_the_pass(2).await;
    assert_eq!(
        two - one,
        2,
        "the second refusal adds its target's refusal and the reply's settlement only"
    );
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(6, ScheduleRevision::INITIAL);
    fx.settle_task_at(&task_scope())
        .await
        .expect("the history flushes");
    assert_settled_once(&fx, &metrics, &[&first, &second], 2..=2, "one write").await;
}

/// One parallel epoch runs while the other's creation is refused. The refusal
/// settles its own epoch only: the running one keeps its slot and its budget,
/// and its result is taken as usual.
#[tokio::test]
async fn a_refused_parallel_epoch_leaves_the_running_one_alone() {
    let (fx, metrics) = fixture();
    create_root_with(&fx, parallel_policy()).await;
    let running = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let refused = scheduled_wake_binding(6, ScheduleRevision::INITIAL);
    admit(&fx, &running).await;
    let before = root(&fx).await;
    let allocated = *before
        .escrow
        .child(&epoch_child(running.wake_id()))
        .expect("the running epoch's budget is out")
        .allocated();

    squat(&fx, &refused).await;
    admit(&fx, &refused).await;

    let after = root(&fx).await;
    let state = after
        .wake_controller
        .clone()
        .expect("the controller exists");
    let active: Vec<_> = state
        .active()
        .iter()
        .map(|occurrence| occurrence.binding().wake_id().clone())
        .collect();
    assert_eq!(active, [running.wake_id().clone()]);
    assert_eq!(state.lifecycle().consecutive_failures(), 1);
    assert_eq!(
        after
            .escrow
            .child(&epoch_child(running.wake_id()))
            .map(|child| *child.allocated()),
        Some(allocated),
        "the running epoch's budget stays out"
    );
    assert!(
        after
            .escrow
            .child(&epoch_child(refused.wake_id()))
            .is_none(),
        "the refused epoch's budget is home"
    );
    assert_eq!(
        after.escrow.consumed(),
        before.escrow.consumed(),
        "a refused epoch spends nothing"
    );
    assert_eq!(refusal_entries(&fx).await.len(), 1);
    assert_eq!(refused_count(&metrics), 1);

    let (epoch_scope, run_scope) = epoch_scopes_for(running.wake_id());
    fx.pump_epoch(&epoch_scope, &run_scope)
        .await
        .expect("the running epoch converges");

    let done = root(&fx).await;
    let state = done.wake_controller.clone().expect("the controller exists");
    assert!(state.active().is_empty(), "both slots are free");
    assert_eq!(
        state.lifecycle().consecutive_failures(),
        0,
        "the epoch that completed ends the streak"
    );
    assert_eq!(done.escrow.outstanding().count(), 0);
    assert_eq!(refused_count(&metrics), 1, "still one refused epoch");
}

#[tokio::test]
async fn refusals_escalate_into_suspension() {
    let (fx, _metrics) = fixture();
    create_root_with(&fx, escalating_policy(2)).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    squat(&fx, &first).await;
    squat(&fx, &second).await;
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &first).await;
    admit(&fx, &second).await;
    let state = controller(&fx).await;
    assert_eq!(state.lifecycle().consecutive_failures(), 1);
    let until = state
        .lifecycle()
        .backoff_until()
        .expect("the backoff is in force");

    fx.clock.store(until.as_millis() + 1, Ordering::SeqCst);
    fx.wake_scanner()
        .scan_due()
        .await
        .expect("the retry pass runs");

    let state = controller(&fx).await;
    assert_eq!(state.lifecycle().consecutive_failures(), 2);
    assert_eq!(
        state.lifecycle().status(),
        rakka_agent::AgentGoalLifecycleStatus::Suspended,
        "a target that refuses every epoch escalates instead of looping"
    );
    assert!(state.active().is_empty());
}

#[tokio::test]
async fn a_refusal_that_escalates_at_once_parks_no_rewake() {
    let (fx, _metrics) = fixture();
    create_root_with(&fx, escalating_policy(1)).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    squat(&fx, &first).await;
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &first).await;
    admit(&fx, &second).await;

    let state = controller(&fx).await;
    assert_eq!(
        state.lifecycle().status(),
        rakka_agent::AgentGoalLifecycleStatus::Suspended
    );
    assert!(
        state.lifecycle().rewakes().backoff.is_none(),
        "a suspended goal owes no backoff re-wake"
    );
    assert!(state.active().is_empty());
    assert_eq!(
        state.pending().len(),
        1,
        "the second occurrence waits for a resume"
    );
}

#[tokio::test]
async fn the_sharded_actor_settles_a_refused_creation() {
    use rakka_agent::{
        init_agent_task_entity_sharding, registered_agent_task_entity_ref, AgentTaskEntityMessage,
        AgentTaskEntityShardingSettings,
    };
    use rakka_core::ActorSystem;
    use rakka_sharding::{ClusterSharding, EntityTypeKey};
    use std::time::Duration;

    let (fx, _metrics) = fixture();
    fx.instantiate_agent().await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    squat(&fx, &binding).await;
    let system = ActorSystem::new("refused-epoch-creation-sharded");
    let sharding = ClusterSharding::get(&system);
    let key = EntityTypeKey::new("RakkaAgentTaskRefusedEpoch")
        .with_number_of_shards(4)
        .expect("the entity type key is valid");
    let settings = AgentTaskEntityShardingSettings::new(key)
        .with_idle_passivation(Duration::from_secs(60))
        .with_clock({
            let clock = fx.clock.clone();
            Arc::new(move || {
                rakka_agent_workflow::AgentTimestampMillis::new(
                    clock.fetch_add(1, Ordering::SeqCst),
                )
            })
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
    let send = |command: AgentTaskEntityCommand| {
        let entity = entity.clone();
        async move {
            entity
                .ask(
                    |reply_to| AgentTaskEntityMessage::Command {
                        command: Box::new(command),
                        reply_to,
                    },
                    Duration::from_secs(2),
                )
                .await
                .expect("the task entity replies")
        }
    };

    let created = send(continuous_control_creation_command(continuous_goal_mode(
        wake_policy(),
    )))
    .await;
    assert!(
        matches!(created, rakka_agent::AgentTaskEntityReply::Applied { .. }),
        "{created:?}"
    );
    let admitted =
        send(wake_admission_command(binding.clone()).expect("the command derives")).await;
    assert!(
        matches!(admitted, rakka_agent::AgentTaskEntityReply::Applied { .. }),
        "{admitted:?}"
    );

    let root = root(&fx).await;
    assert!(
        root.wake_controller
            .expect("the controller exists")
            .active()
            .is_empty(),
        "the actor's settle pass settled the refusal"
    );
    assert!(root.escrow.child(&epoch_child(binding.wake_id())).is_none());
}

/// More refusals than one transition may record history for. The controller
/// holds at most eight active epochs, but a hand release frees the place and
/// leaves the epoch's escrow child open, so a root can owe many more refused
/// epochs an end. The step stops before the settlement that would take its
/// write past `AGENT_TASK_MAX_HISTORY_PER_TRANSITION`, and the next pass
/// settles the rest, each once.
#[tokio::test]
async fn more_refusals_than_one_write_may_record_settle_across_passes() {
    const EPOCHS: usize = 40;
    let (fx, metrics) = fixture();
    fx.instantiate_agent().await;
    // An unbounded root, so its ledger pays for every epoch it reserves.
    let mut command = continuous_control_creation_command(continuous_goal_mode(wake_policy()));
    if let AgentTaskEntityCommand::Create { creation, .. } = &mut command {
        creation.definition = unbounded_task_definition().with_ownership(AgentTaskOwnership::Human);
    }
    fx.apply_task_command(command)
        .await
        .expect("the root is created");
    let bindings: Vec<_> = (0..EPOCHS)
        .map(|index| scheduled_wake_binding(5 + index as u64, ScheduleRevision::INITIAL))
        .collect();
    for (index, binding) in bindings.iter().enumerate() {
        // Every creation owed so far is lost on each of the two passes below.
        for _ in 0..=index {
            fx.task_transport.inject(ExchangeFault::LoseEnvelope);
        }
        admit(&fx, binding).await;
        for _ in 0..=index {
            fx.task_transport.inject(ExchangeFault::LoseEnvelope);
        }
        fx.apply_task_command(AgentTaskEntityCommand::CompleteWakeOccurrence {
            operation_id: operation(AgentOperationKind::Command, &format!("release-{index}")),
            wake: binding.wake_id().clone(),
        })
        .await
        .expect("the hand release applies");
    }
    let root_before = root(&fx).await;
    for binding in &bindings {
        assert!(root_before
            .escrow
            .child(&epoch_child(binding.wake_id()))
            .is_some());
        squat(&fx, binding).await;
    }

    fx.settle_task_at(&task_scope())
        .await
        .expect("the first pass settles");
    let state = state_at(&fx, &task_scope()).await.expect("the root exists");
    assert!(
        state.pending_history().is_empty(),
        "the pass publishes the settlements it recorded (issue #272)"
    );
    let recorded = refusal_entries(&fx).await.len();
    let root_after = root(&fx).await;
    let settled = bindings
        .iter()
        .filter(|binding| {
            root_after
                .escrow
                .child(&epoch_child(binding.wake_id()))
                .is_none()
        })
        .count();
    assert!(
        settled > 0 && settled < EPOCHS,
        "the first write settled {settled} of {EPOCHS}"
    );
    assert_eq!(recorded, settled, "one history entry per settlement");
    assert!(
        recorded <= rakka_agent::AGENT_TASK_MAX_HISTORY_PER_TRANSITION,
        "the step recorded {recorded} entries in one write"
    );

    fx.settle_task_at(&task_scope())
        .await
        .expect("the next pass settles");
    let root = root(&fx).await;
    for binding in &bindings {
        assert!(root.escrow.child(&epoch_child(binding.wake_id())).is_none());
    }
    assert_eq!(refusal_entries(&fx).await.len(), EPOCHS);
    assert_eq!(refused_count(&metrics), EPOCHS);
}

/// A root a person ended while its epoch's creation was still undelivered
/// takes the refusal as a settlement alone, as it takes an epoch's result
/// (issue #181): the budget comes back to the ended goal's ledger and the
/// refusal is recorded and counted, but no failure streak is counted and
/// nothing moves the ended status.
#[tokio::test]
async fn an_ended_root_takes_a_refusal_as_a_settlement_alone() {
    let (fx, metrics) = fixture();
    create_root(&fx).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    admit(&fx, &binding).await;
    squat(&fx, &binding).await;
    fx.task_transport.inject(ExchangeFault::LoseEnvelope);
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
            submitted_at: rakka_agent_workflow::AgentTimestampMillis::new(0),
        }),
    })
    .await
    .expect("the person's result applies");
    let ended = root(&fx).await;
    assert_eq!(
        ended.status,
        AgentTaskStatus::Completed,
        "the root has ended"
    );
    assert!(ended
        .escrow
        .child(&epoch_child(binding.wake_id()))
        .is_some());
    assert!(
        owes_a_creation(&fx).await,
        "the creation is still undelivered"
    );

    fx.settle_task_at(&task_scope())
        .await
        .expect("the ended root settles");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the history flushes");

    let root = root(&fx).await;
    assert_eq!(root.status, AgentTaskStatus::Completed);
    assert!(
        root.escrow.child(&epoch_child(binding.wake_id())).is_none(),
        "the budget comes back to the ended goal's ledger"
    );
    let controller = root.wake_controller.expect("the controller exists");
    assert!(controller.active().is_empty(), "the place is released");
    assert_eq!(
        controller.lifecycle().consecutive_failures(),
        0,
        "an ended goal counts no failure streak"
    );
    assert_eq!(refusal_entries(&fx).await.len(), 1);
    assert_eq!(refused_count(&metrics), 1);
}

/// A refusal that escalates the goal into suspension counts the lifecycle
/// transition its write commits, as an epoch's result does: an operator
/// alerting on `rakka.agent.goal.lifecycle{transition="suspended"}` hears of
/// a goal whose target refuses every epoch.
#[tokio::test]
async fn a_refusal_that_suspends_the_goal_counts_the_suspension() {
    let (fx, metrics) = fixture();
    create_root_with(&fx, escalating_policy(1)).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    squat(&fx, &binding).await;
    admit(&fx, &binding).await;
    assert_eq!(
        controller(&fx).await.lifecycle().status(),
        rakka_agent::AgentGoalLifecycleStatus::Suspended
    );

    let transitions: Vec<String> = metrics
        .snapshot()
        .observations_named(rakka_agent::METRIC_AGENT_GOAL_LIFECYCLE)
        .iter()
        .flat_map(|observation| {
            observation
                .attributes()
                .iter()
                .filter(|attribute| attribute.key() == "transition")
                .map(|attribute| attribute.value().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(transitions, vec!["suspended".to_string()]);
    assert_eq!(refused_count(&metrics), 1);
}

/// On a root that governs a goal contract, the same suspension parks the
/// contract `admission-suspended`, and that goal-status change is counted
/// too, as on an epoch's result.
#[tokio::test]
async fn a_refusal_that_suspends_a_governed_goal_counts_its_status_change() {
    let (fx, metrics) = fixture();
    fx.instantiate_agent().await;
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(escalating_policy(1)),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the governed root is created");
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    squat(&fx, &binding).await;
    let before = metrics
        .snapshot()
        .observations_named(rakka_agent::METRIC_AGENT_GOAL_STATUS)
        .len();
    admit(&fx, &binding).await;

    let transitions: Vec<String> = metrics
        .snapshot()
        .observations_named(rakka_agent::METRIC_AGENT_GOAL_STATUS)
        .iter()
        .skip(before)
        .flat_map(|observation| {
            observation
                .attributes()
                .iter()
                .filter(|attribute| attribute.key() == "transition")
                .map(|attribute| attribute.value().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(transitions, vec!["waiting".to_string()]);
    assert_eq!(refused_count(&metrics), 1);
}
