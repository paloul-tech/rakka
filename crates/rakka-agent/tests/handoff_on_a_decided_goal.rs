//! A handoff on a task whose goal is already decided (issue #274).
//!
//! A decided goal permits no assignment, so a handoff's target can never be
//! given the task. The task refuses the handoff, and the run that asked for it
//! carries on.

mod common;

use std::sync::Arc;

use common::{
    goal_spec_draft, goal_spec_with_handoff, goal_task_creation_command, handoff_config,
    handoff_target_run_scope, handoff_target_scope, handoff_tool_id, proposing_turn,
    task_definition, ApplyingHandoffExecutor, Fixture, HANDOFF_SKILL,
};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    AgentGoalTerminalReason, AgentHandoffStatus, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentRunStatus, AgentTaskEntityCommand, AgentTaskEntityReply,
    AgentTaskError, AgentTaskHistoryKind, AgentTaskStatus, AgentTaskTerminalReason,
    AgentToolCallId, AgentToolCallRequest, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use serde_json::json;

/// The code a handoff on a decided goal is refused with.
const GOAL_DECIDED: &str = "handoff-goal-decided";

/// Which kind of root the task is. The two end by different rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    OneOff,
    Continuous,
}

/// A turn that asks to hand the task off. `call` keeps the calls of one run
/// apart.
fn handoff_turn(call: u32) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Transferring the ticket to billing.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new(format!("call-{call}")).expect("the call id is valid"),
                handoff_tool_id(),
                json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
            )
            .expect("the tool call is bounded"),
        )
}

/// Three loop iterations a run, of twelve: a transfer is affordable while the
/// source still holds its share.
fn handoff_task_definition() -> rakka_agent::AgentTaskDefinition {
    let mut per_run = rakka_agent::AgentBudgetAllocation::unbounded();
    per_run.set(rakka_agent::AgentBudgetDimension::LoopIterations, Some(3));
    task_definition()
        .with_budgets(rakka_agent::AgentBudgetCeilings {
            max_loop_iterations: Some(12),
            ..rakka_agent::AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(per_run)
}

fn operation(kind: AgentOperationKind, name: &str) -> AgentOperationId {
    AgentOperationId::new(kind, [common::TENANT, common::TASK, name])
        .expect("the operation id derives")
}

/// A root whose run is accepted and has not worked yet, with an active goal, a
/// handoff target that exists, and a model that plays `turns` in order.
async fn world(kind: Kind, turns: Vec<AgentModelTurn>) -> (Fixture, Arc<ApplyingHandoffExecutor>) {
    let model = turns
        .into_iter()
        .fold(DeterministicModelAdapter::new(), |model, turn| {
            model.with_turn(turn)
        });
    let fixture =
        Fixture::new(ScriptedDispatcher::with_adapter(model)).with_delegation(handoff_config());
    let executor = ApplyingHandoffExecutor::over(&fixture);
    let _ = fixture
        .dispatcher
        .clone()
        .with_a2a_handoff_executor(executor.clone());
    fixture.instantiate_agent().await;
    let mut command = goal_task_creation_command(
        handoff_task_definition(),
        goal_spec_draft(goal_spec_with_handoff(), true),
    );
    if kind == Kind::Continuous {
        let AgentTaskEntityCommand::Create { creation, .. } = &mut command else {
            panic!("the helper builds a creation");
        };
        creation.goal_mode = common::continuous_goal_mode(common::wake_policy());
    }
    fixture
        .apply_task_command(command)
        .await
        .expect("the goal task should create");
    fixture.instantiate_agent_at(handoff_target_scope()).await;
    (fixture, executor)
}

/// Decides the goal, at whatever revision it stands.
async fn decide(
    fixture: &Fixture,
    reason: AgentGoalTerminalReason,
) -> Result<AgentTaskEntityReply, AgentTaskError> {
    let goal = fixture
        .task_snapshot()
        .await
        .goal_state
        .expect("the task has a goal");
    let evaluation = reason
        .requires_evaluation()
        .then(|| Box::new(common::goal_evaluation()));
    fixture
        .apply_task_command(AgentTaskEntityCommand::RecordGoalDecision {
            operation_id: operation(AgentOperationKind::Command, "decide"),
            decision: Box::new(rakka_agent::AgentGoalDecision {
                reason,
                evaluation,
                provenance: Some(Box::new(common::provenance(30))),
                expected_status_revision: goal.status_revision,
            }),
        })
        .await
}

/// Runs the model, the task and both runs until nothing is left to move. An
/// error is passed over: what each test asserts is where the task comes to
/// rest.
async fn drive(fixture: &Fixture) {
    for _ in 0..3 {
        let _ = fixture.pump().await;
        for _ in 0..6 {
            let _ = fixture.settle_task_at(&common::task_scope()).await;
            for scope in [common::run_scope(), handoff_target_run_scope()] {
                let now = fixture.now();
                let mut run = fixture.run_at(&scope);
                if run.recover(now).await.is_ok() {
                    let _ = run.settle_side_effects(&fixture.router, now).await;
                }
            }
        }
    }
}

/// How the source run's own record of its handoff stands.
async fn source_cell(fixture: &Fixture) -> Option<AgentHandoffStatus> {
    let mut run = fixture.run();
    run.recover(fixture.now())
        .await
        .expect("the source recovers");
    run.state()
        .expect("the source has state")
        .loop_state()
        .and_then(|loop_state| loop_state.handoff())
        .map(|cell| cell.status.clone())
}

async fn source_status(fixture: &Fixture) -> AgentRunStatus {
    fixture
        .run_snapshot()
        .await
        .expect("the source run exists")
        .status
}

/// Every row of the task's history: its kind and its detail.
async fn history(fixture: &Fixture) -> Vec<(AgentTaskHistoryKind, String)> {
    let mut rows = Vec::new();
    let mut cursor = Some(rakka_agent::AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = rakka_agent::AgentTaskHistoryStore::read(
            &fixture.history,
            &common::task_scope(),
            position,
        )
        .await
        .expect("the history reads");
        rows.extend(
            page.entries
                .iter()
                .map(|entry| (entry.kind, entry.detail.clone())),
        );
        cursor = page.next;
    }
    rows
}

/// The goal is decided while the root's run is at work, and the run then asks
/// to hand the task off. The task refuses, records nothing, and the run
/// proposes its own result, which is kept.
#[tokio::test]
async fn a_handoff_on_a_decided_goal_is_refused_and_the_run_finishes() {
    for kind in [Kind::OneOff, Kind::Continuous] {
        for reason in [
            AgentGoalTerminalReason::CriteriaSatisfied,
            AgentGoalTerminalReason::CriteriaNotMet,
        ] {
            let story = format!("{kind:?}, {}", reason.code());
            let (fixture, _executor) = world(kind, vec![handoff_turn(1), proposing_turn()]).await;
            decide(&fixture, reason).await.expect("the goal is decided");
            let decided = fixture.task_snapshot().await.goal_state;

            drive(&fixture).await;

            let task = fixture.task_snapshot().await;
            assert_eq!(task.status, AgentTaskStatus::Completed, "{story}");
            assert!(task.handoff.is_none(), "{story}: nothing was recorded");
            assert_eq!(
                task.handoffs, 0,
                "{story}: the refusal uses up no handoff of the task's"
            );
            assert_eq!(task.outstanding_escrow, 0, "{story}: the ledger closed");
            assert_eq!(
                task.goal_state
                    .map(|goal| (goal.status, goal.status_revision)),
                decided.map(|goal| (goal.status, goal.status_revision)),
                "{story}: the goal keeps its decision"
            );
            assert_eq!(
                source_status(&fixture).await,
                AgentRunStatus::Completed,
                "{story}"
            );
            let cell = source_cell(&fixture).await;
            assert!(
                matches!(
                    &cell,
                    Some(AgentHandoffStatus::Failed { code, .. }) if code == GOAL_DECIDED
                ),
                "{story}: the run is told why, got {cell:?}"
            );
            let history = history(&fixture).await;
            assert!(
                !history
                    .iter()
                    .any(|(kind, _)| *kind == AgentTaskHistoryKind::HandoffInitiated),
                "{story}: {history:?}"
            );
        }
    }
}

/// A run that has nothing of its own to propose after the refusal ends as any
/// run without a result does, and its task with it: a one-off task fails, and
/// a continuous one is cancelled for its decided goal.
#[tokio::test]
async fn a_run_that_cannot_finish_without_the_handoff_ends_by_its_own_rule() {
    for kind in [Kind::OneOff, Kind::Continuous] {
        let (fixture, _executor) = world(kind, vec![handoff_turn(1)]).await;
        decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
            .await
            .expect("the goal is decided");

        drive(&fixture).await;

        let task = fixture.task_snapshot().await;
        assert!(task.handoff.is_none(), "{kind:?}: nothing was recorded");
        assert_eq!(task.outstanding_escrow, 0, "{kind:?}: the ledger closed");
        match kind {
            Kind::OneOff => {
                assert_eq!(task.status, AgentTaskStatus::Failed);
                assert!(
                    matches!(
                        task.terminal_reason,
                        Some(AgentTaskTerminalReason::RunFailed { .. })
                    ),
                    "{:?}",
                    task.terminal_reason
                );
            }
            Kind::Continuous => {
                assert_eq!(task.status, AgentTaskStatus::Cancelled);
                assert_eq!(
                    task.terminal_reason,
                    Some(AgentTaskTerminalReason::CancellationRequested {
                        reason: "goal-criteria-not-met".to_string()
                    })
                );
            }
        }
    }
}

/// A model may ask again. Each try is refused, none is counted, and the run
/// still finishes.
#[tokio::test]
async fn a_run_that_hands_off_again_is_refused_again() {
    let (fixture, executor) = world(
        Kind::OneOff,
        vec![handoff_turn(1), handoff_turn(2), proposing_turn()],
    )
    .await;
    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");

    drive(&fixture).await;

    assert_eq!(
        executor.seen.lock().expect("the sends read").len(),
        2,
        "the run asked twice"
    );
    let task = fixture.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert!(task.handoff.is_none(), "nothing was recorded");
    assert_eq!(task.handoffs, 0);
    assert_eq!(source_status(&fixture).await, AgentRunStatus::Completed);
}
