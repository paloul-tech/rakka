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

use std::sync::Arc;

use common::*;
use rakka_agent::testkit::{ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    load_agent_task_state, wake_admission_command, AgentExchangeEnvelope, AgentExchangeParticipant,
    AgentExchangeState, AgentGoalId, AgentGoalMode, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskCreation,
    AgentTaskEntityCommand, AgentTaskHistoryKind, AgentTaskId, AgentTaskOutcome,
    AgentTaskOwnership, AgentTaskParticipant, AgentTaskState, AgentTaskStatus, AgentWakeBinding,
    AgentWakeId, ScheduleRevision, AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE,
    AGENT_TASK_CREATION_PAYLOAD_TYPE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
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
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
}

async fn state_at(fx: &Fixture, scope: &rakka_agent::AgentTaskScope) -> Option<AgentTaskState> {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
}

/// The loaded root task.
#[allow(dead_code)]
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
#[allow(dead_code)]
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
#[allow(dead_code)]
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
