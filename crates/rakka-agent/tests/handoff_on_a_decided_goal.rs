//! A handoff on a task whose goal is already decided (issue #274).
//!
//! A decided goal permits no assignment, so a handoff's target can never be
//! given the task. The task refuses the handoff, and the run that asked for it
//! carries on. A handoff that was already recorded, and still waited for its
//! target to be offered the task when the goal was decided, is released: it
//! resolves refused, and the task goes back to the agent that handed it off.

mod common;

use std::sync::Arc;

use common::{
    goal_spec_draft, goal_spec_with_handoff, goal_task_creation_command, handoff_config,
    handoff_target_run_scope, handoff_target_scope, handoff_tool_id, proposing_turn,
    task_definition, ApplyingHandoffExecutor, Fixture, HANDOFF_SKILL,
};
use rakka_agent::testkit::{CrashPoint, DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    AgentA2aHandoffFinding, AgentA2aHandoffSendExecutor, AgentAssignmentGeneration,
    AgentAssignmentStatus, AgentCheckpointDecision, AgentDispatchError, AgentDispatchFuture,
    AgentExchangeRouter, AgentGoalStatus, AgentGoalTerminalReason, AgentHandoffId,
    AgentHandoffRecord, AgentHandoffStatus, AgentModelTurn, AgentOperationId, AgentOperationKind,
    AgentReconciliationDecision, AgentRevisionNumber, AgentRunEffect, AgentRunEntityCommand,
    AgentRunScope, AgentRunStatus, AgentTaskContent, AgentTaskCreation,
    AgentTaskDependencyDeclaration, AgentTaskEntityCommand, AgentTaskEntityReply,
    AgentTaskEntityStore, AgentTaskError, AgentTaskHandoffStatus, AgentTaskHistoryKind,
    AgentTaskId, AgentTaskOwnership, AgentTaskScope, AgentTaskStatus, AgentTaskTerminalReason,
    AgentToolCallId, AgentToolCallRequest, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentEphemeralCredential, AgentTelemetryContext, PrincipalRef};
use serde_json::json;

/// The code a handoff on a decided goal is refused with, and released with.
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

/// The command that decides the goal, at whatever revision it stands.
async fn decision(fixture: &Fixture, reason: AgentGoalTerminalReason) -> AgentTaskEntityCommand {
    let goal = fixture
        .task_snapshot()
        .await
        .goal_state
        .expect("the task has a goal");
    let evaluation = reason
        .requires_evaluation()
        .then(|| Box::new(common::goal_evaluation()));
    AgentTaskEntityCommand::RecordGoalDecision {
        operation_id: operation(AgentOperationKind::Command, "decide"),
        decision: Box::new(rakka_agent::AgentGoalDecision {
            reason,
            evaluation,
            provenance: Some(Box::new(common::provenance(30))),
            expected_status_revision: goal.status_revision,
        }),
    }
}

/// Decides the goal, at whatever revision it stands.
async fn decide(
    fixture: &Fixture,
    reason: AgentGoalTerminalReason,
) -> Result<AgentTaskEntityReply, AgentTaskError> {
    let command = decision(fixture, reason).await;
    fixture.apply_task_command(command).await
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

// --- a handoff that waits when the goal is decided -------------------------

/// The task's handoff: how it stands, and whether its target was offered the
/// task.
async fn task_handoff(fixture: &Fixture) -> (AgentTaskHandoffStatus, Option<u64>) {
    let task = fixture.task_snapshot().await;
    let handoff = task.handoff.as_deref().expect("a handoff is recorded");
    (
        handoff.status.clone(),
        handoff
            .target_generation
            .map(AgentAssignmentGeneration::get),
    )
}

fn refused(code: &str) -> AgentTaskHandoffStatus {
    AgentTaskHandoffStatus::Refused {
        code: code.to_string(),
    }
}

fn cancelled_for(reason: &str) -> Option<AgentTaskTerminalReason> {
    Some(AgentTaskTerminalReason::CancellationRequested {
        reason: reason.to_string(),
    })
}

/// A suspended continuous root whose run handed it off. The handoff waits for
/// the goal to resume.
async fn suspended_world(turns: Vec<AgentModelTurn>) -> (Fixture, Arc<ApplyingHandoffExecutor>) {
    let (fixture, executor) = world(Kind::Continuous, turns).await;
    hand_off_while_suspended(&fixture).await;
    (fixture, executor)
}

async fn hand_off_while_suspended(fixture: &Fixture) {
    fixture
        .apply_task_command(AgentTaskEntityCommand::SuspendContinuousGoal {
            operation_id: operation(AgentOperationKind::LifecycleSuspend, "suspend"),
            expected_lifecycle_revision: AgentRevisionNumber::new(1),
            reason: None,
            provenance: Box::new(common::provenance(11)),
        })
        .await
        .expect("the goal is suspended");
    drive(fixture).await;
    assert_eq!(
        task_handoff(fixture).await,
        (AgentTaskHandoffStatus::Initiated, None),
        "the handoff waits"
    );
    assert_eq!(
        fixture.task_snapshot().await.status,
        AgentTaskStatus::Created
    );
}

/// A one-off root that was made to depend on another task after its run began,
/// and whose run then handed it off. The handoff waits for the dependency.
async fn blocked_world(turns: Vec<AgentModelTurn>) -> (Fixture, Arc<ApplyingHandoffExecutor>) {
    let (fixture, executor) = world(Kind::OneOff, turns).await;
    hand_off_while_blocked(&fixture).await;
    (fixture, executor)
}

async fn hand_off_while_blocked(fixture: &Fixture) {
    fixture
        .apply_task_command(AgentTaskEntityCommand::DeclareDependency {
            operation_id: operation(AgentOperationKind::Command, "declare"),
            declaration: Box::new(AgentTaskDependencyDeclaration::new(
                AgentTaskId::new("upstream-1").expect("the task id is valid"),
            )),
        })
        .await
        .expect("the dependency is declared");
    drive(fixture).await;
    assert_eq!(
        task_handoff(fixture).await,
        (AgentTaskHandoffStatus::Initiated, None),
        "the handoff waits"
    );
    assert_eq!(
        fixture.task_snapshot().await.status,
        AgentTaskStatus::Blocked
    );
}

/// A decided continuous root whose handoff still waits: what a build before
/// issue #274 leaves for good. Here the owner is lost right after the
/// decision's own write, before its next step.
async fn stranded_record() -> Fixture {
    let (fixture, _executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
    fixture.tasks.crash_at(1, CrashPoint::AfterWrite);
    let _ = decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet).await;
    fixture.tasks.assert_crash_fired(1, CrashPoint::AfterWrite);
    fixture.tasks.survive();
    let task = fixture.task_snapshot().await;
    assert_eq!(
        task.goal_state.expect("the task has a goal").status,
        AgentGoalStatus::Unsatisfied,
        "the decision is recorded"
    );
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert_eq!(
        task_handoff(&fixture).await,
        (AgentTaskHandoffStatus::Initiated, None),
        "the handoff is stranded"
    );
    fixture
}

/// Where a released task comes to rest when its run has a result to give.
async fn assert_released_and_finished(fixture: &Fixture, story: &str) {
    assert_eq!(
        task_handoff(fixture).await,
        (refused(GOAL_DECIDED), None),
        "{story}"
    );
    let task = fixture.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Completed, "{story}");
    assert_eq!(task.outstanding_escrow, 0, "{story}: the ledger closed");
    assert_eq!(task.handoffs, 1, "{story}: one handoff was recorded");
    assert_eq!(
        source_status(fixture).await,
        AgentRunStatus::Completed,
        "{story}"
    );
    assert_eq!(
        source_cell(fixture).await,
        Some(AgentHandoffStatus::Refused {
            code: GOAL_DECIDED.to_string()
        }),
        "{story}: the run is told why"
    );
}

/// A suspended goal is decided while a handoff waits on it. The handoff goes
/// back to its source in the command that decided the goal, and the source's
/// own result is kept.
#[tokio::test]
async fn a_handoff_stranded_by_a_later_decision_goes_back_to_its_source() {
    let (fixture, _executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;

    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");

    assert_eq!(
        task_handoff(&fixture).await,
        (refused(GOAL_DECIDED), None),
        "the decision's own command releases it"
    );
    let assignment = fixture
        .task_snapshot()
        .await
        .assignment
        .expect("the task is assigned again");
    assert_eq!(&assignment.agent, common::agent_scope().agent());
    assert_eq!(assignment.generation.get(), 1, "the source's own");
    assert_eq!(assignment.status, AgentAssignmentStatus::Accepted);

    drive(&fixture).await;

    assert_released_and_finished(&fixture, "after the drive").await;
    let history = history(&fixture).await;
    let refusals: Vec<_> = history
        .iter()
        .filter(|(kind, _)| *kind == AgentTaskHistoryKind::HandoffRefused)
        .collect();
    assert_eq!(refusals.len(), 1, "{history:?}");
    assert!(refusals[0].1.contains(GOAL_DECIDED), "{refusals:?}");
}

/// The same on a one-off root, whose handoff waits behind a dependency. The
/// rule that ends a decided one-off root with no assignment must not come
/// first: the release gives the task its assignment back.
#[tokio::test]
async fn a_one_off_task_with_a_stranded_handoff_goes_back_to_its_source() {
    let (fixture, _executor) = blocked_world(vec![handoff_turn(1), proposing_turn()]).await;

    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");
    drive(&fixture).await;

    assert_released_and_finished(&fixture, "one-off").await;
}

/// A handoff that waits on a goal nobody has decided still goes ahead.
#[tokio::test]
async fn a_suspended_goals_handoff_goes_ahead_when_the_goal_resumes() {
    let (fixture, _executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;

    fixture
        .apply_task_command(resume_command())
        .await
        .expect("the goal resumes");
    drive(&fixture).await;

    assert_eq!(
        task_handoff(&fixture).await,
        (AgentTaskHandoffStatus::Accepted, Some(2))
    );
    assert_eq!(source_status(&fixture).await, AgentRunStatus::HandedOff);
}

fn resume_command() -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::ResumeContinuousGoal {
        operation_id: operation(AgentOperationKind::LifecycleResume, "resume"),
        expected_lifecycle_revision: AgentRevisionNumber::new(2),
        provenance: Box::new(common::provenance(12)),
    }
}

/// A decision that ends the task itself still cancels it, handoff and all. The
/// handoff's code is what tells the cancel from the release: released first,
/// the task would end the same way.
#[tokio::test]
async fn a_decision_that_ends_the_task_still_cancels_it_while_a_handoff_waits() {
    for retire in [false, true] {
        let (fixture, _executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
        if retire {
            fixture
                .apply_task_command(AgentTaskEntityCommand::RetireContinuousGoal {
                    operation_id: operation(AgentOperationKind::LifecycleCommand, "retire"),
                    expected_lifecycle_revision: AgentRevisionNumber::new(2),
                    provenance: Box::new(common::provenance(13)),
                })
                .await
                .expect("the goal is retired");
        } else {
            decide(
                &fixture,
                AgentGoalTerminalReason::CancellationRequested {
                    reason: "operator".to_string(),
                },
            )
            .await
            .expect("the goal is cancelled");
        }
        drive(&fixture).await;

        assert_eq!(
            task_handoff(&fixture).await,
            (refused("task-cancel-requested"), None),
            "retire: {retire}"
        );
        assert_eq!(
            fixture.task_snapshot().await.status,
            AgentTaskStatus::Cancelled,
            "retire: {retire}"
        );
        assert_eq!(
            source_status(&fixture).await,
            AgentRunStatus::Cancelled,
            "retire: {retire}"
        );
    }
}

/// A send that is repeated past the journal's window is answered from the
/// record, not refused: a refusal would tell the run its transfer was never
/// recorded.
#[tokio::test]
async fn a_repeat_of_a_recorded_handoff_is_answered_after_the_decision() {
    let (fixture, executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");
    assert_eq!(
        task_handoff(&fixture).await,
        (refused(GOAL_DECIDED), None),
        "the handoff was released"
    );
    let record = executor.seen.lock().expect("the sends read")[0].clone();
    let released = fixture.task_snapshot().await;

    let reply = fixture
        .apply_task_command(AgentTaskEntityCommand::RecordHandoff {
            operation_id: operation(AgentOperationKind::Handoff, "past-the-window"),
            request: Box::new(ApplyingHandoffExecutor::request_for(&record)),
        })
        .await;

    assert!(
        matches!(reply, Ok(AgentTaskEntityReply::Applied { .. })),
        "{reply:?}"
    );
    let task = fixture.task_snapshot().await;
    assert_eq!(task.handoff, released.handoff, "the record stands");
    assert_eq!(task.assignment, released.assignment);
    assert_eq!(task.handoffs, 1);
}

/// A run the task has moved on from is told that, not that the goal is
/// decided: "the source keeps the task" would be untrue for it.
#[tokio::test]
async fn a_source_that_no_longer_holds_the_task_is_told_that_first() {
    let (fixture, executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");
    let record = executor.seen.lock().expect("the sends read")[0].clone();

    for (generation, code) in [(1, GOAL_DECIDED), (9, "handoff-source-not-current")] {
        let mut request = ApplyingHandoffExecutor::request_for(&record);
        request.handoff = AgentHandoffId::new("another-handoff").expect("the id is valid");
        request.source_generation = AgentAssignmentGeneration::new(generation);
        let reply = fixture
            .apply_task_command(AgentTaskEntityCommand::RecordHandoff {
                operation_id: operation(AgentOperationKind::Handoff, &format!("from-{generation}")),
                request: Box::new(request),
            })
            .await;
        assert!(
            matches!(&reply, Err(AgentTaskError::HandoffRefused { code: told, .. }) if *told == code),
            "generation {generation}: {reply:?}"
        );
    }
}

/// The source's agent is terminated while the handoff waits. The release gives
/// the task back to that agent, and the task is cancelled for it, rather than
/// left to a run that can do nothing.
///
/// A one-off root, because a suspended continuous one is cancelled for its
/// terminated agent before the goal is decided.
#[tokio::test]
async fn a_released_task_whose_source_agent_was_terminated_is_cancelled() {
    let (fixture, _executor) = blocked_world(vec![handoff_turn(1), proposing_turn()]).await;
    fixture.terminate_agent().await;
    drive(&fixture).await;
    assert_eq!(
        fixture.task_snapshot().await.status,
        AgentTaskStatus::Blocked,
        "the task still waits for its target"
    );

    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");
    drive(&fixture).await;

    assert_eq!(
        task_handoff(&fixture).await,
        (refused(GOAL_DECIDED), None),
        "the release came first"
    );
    let task = fixture.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, cancelled_for("agent-terminated"));
    assert_eq!(task.outstanding_escrow, 0, "the ledger closed");
    let source = source_status(&fixture).await;
    assert!(source.is_terminal(), "{source:?}");
}

/// The source run is cancelled while its handoff waits. It can't end before
/// the handoff is answered, and the release answers it.
#[tokio::test]
async fn a_released_task_whose_run_was_winding_down_ends() {
    let (fixture, _executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
    let mut run = fixture.run();
    run.recover(fixture.now())
        .await
        .expect("the source recovers");
    run.apply(
        AgentRunEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [common::TENANT, common::AGENT, "1"],
            )
            .expect("the operation id derives"),
            reason: "operator stopped the source".to_string(),
        },
        &fixture.router,
        fixture.now(),
    )
    .await
    .expect("the run's cancel applies");
    drop(run);
    drive(&fixture).await;
    assert_eq!(source_status(&fixture).await, AgentRunStatus::Cancelling);

    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");
    drive(&fixture).await;

    assert_eq!(task_handoff(&fixture).await, (refused(GOAL_DECIDED), None));
    assert_eq!(source_status(&fixture).await, AgentRunStatus::Cancelled);
    let task = fixture.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, cancelled_for("goal-criteria-not-met"));
    assert_eq!(task.outstanding_escrow, 0, "the ledger closed");
}

/// What an earlier build left stuck, one settle pass releases.
#[tokio::test]
async fn a_task_an_earlier_build_left_stranded_is_released_by_one_settle_pass() {
    let fixture = stranded_record().await;

    fixture
        .settle_task_at(&common::task_scope())
        .await
        .expect("the task should settle");

    assert_eq!(task_handoff(&fixture).await, (refused(GOAL_DECIDED), None));
    drive(&fixture).await;
    assert_released_and_finished(&fixture, "after one settle pass").await;
}

/// Looking at a stranded task, or sending it a command it refuses, puts no
/// agent back to work: neither runs a settle pass. An operator can read such a
/// task before deciding what to do with it.
#[tokio::test]
async fn a_read_or_a_refused_command_releases_nothing() {
    let fixture = stranded_record().await;
    let before = fixture.task_snapshot().await;

    fixture
        .apply_task_command(AgentTaskEntityCommand::Describe)
        .await
        .expect("the task describes itself");
    let goal = before.goal_state.clone().expect("the task has a goal");
    let reply = fixture
        .apply_task_command(AgentTaskEntityCommand::RecordGoalDecision {
            operation_id: operation(AgentOperationKind::Command, "decide-again"),
            decision: Box::new(rakka_agent::AgentGoalDecision {
                reason: AgentGoalTerminalReason::CriteriaSatisfied,
                evaluation: Some(Box::new(common::goal_evaluation())),
                provenance: Some(Box::new(common::provenance(31))),
                expected_status_revision: goal.status_revision,
            }),
        })
        .await;
    assert_eq!(
        reply.expect_err("the goal is decided already").code(),
        "goal-terminal"
    );

    let after = fixture.task_snapshot().await;
    assert_eq!(after.handoff, before.handoff);
    assert_eq!(after.assignment, before.assignment);
    assert_eq!(after.status, before.status);
}

/// A delivery makes local progress only. So one that reaches a stranded task
/// releases the handoff, and the run hears of it on the task's next settle
/// pass.
#[tokio::test]
async fn a_delivery_releases_the_handoff_and_the_next_pass_tells_the_run() {
    let fixture = stranded_record().await;

    // A new task that depends on the root registers itself with it.
    let dependent = AgentTaskScope::new(
        common::tenant(),
        AgentTaskId::new("dependent-1").expect("the task id is valid"),
    )
    .expect("the scope is valid");
    fixture
        .apply_task_command_at(
            &dependent,
            AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [common::TENANT, "dependent-1", "1"],
                )
                .expect("the operation id derives"),
                creation: Box::new(AgentTaskCreation {
                    definition: task_definition().with_ownership(AgentTaskOwnership::Human),
                    input: AgentTaskContent::inline(json!({ "ticket": 2 }))
                        .expect("the input is inline-bounded"),
                    assignee: None,
                    team: None,
                    goal: None,
                    goal_mode: Default::default(),
                    goal_spec: None,
                    parent: None,
                    dependencies: vec![AgentTaskDependencyDeclaration::new(
                        common::task_scope().task().clone(),
                    )],
                    escrow: None,
                    wake: None,
                    delegation: None,
                    telemetry: Default::default(),
                }),
            },
        )
        .await
        .expect("the dependent creates");

    assert_eq!(
        task_handoff(&fixture).await,
        (refused(GOAL_DECIDED), None),
        "the delivery released it"
    );
    assert!(
        matches!(
            source_cell(&fixture).await,
            Some(AgentHandoffStatus::Sent { .. })
        ),
        "the run has not heard"
    );

    fixture
        .settle_task_at(&common::task_scope())
        .await
        .expect("the task should settle");

    assert_eq!(
        source_cell(&fixture).await,
        Some(AgentHandoffStatus::Refused {
            code: GOAL_DECIDED.to_string()
        }),
        "the pass told it"
    );
    drive(&fixture).await;
    assert_released_and_finished(&fixture, "after a delivery").await;
}

/// An executor whose answer is lost after the transfer was recorded: the run
/// parks, not knowing.
struct LostAnswerExecutor(Arc<ApplyingHandoffExecutor>);

impl AgentA2aHandoffSendExecutor for LostAnswerExecutor {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        handoff: &'a AgentHandoffRecord,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aHandoffFinding> {
        Box::pin(async move {
            let _ = self.0.apply(handoff).await;
            Err(AgentDispatchError::Invocation {
                code: "handoff-unrecorded",
                message: "the answer was lost".to_string(),
            })
        })
    }
}

/// Fails the parked source run by an operator's decision, and brings its
/// budget home, with no pass of the task's.
async fn abandon_the_source(fixture: &Fixture) {
    let mut run = fixture.run();
    run.recover(fixture.now())
        .await
        .expect("the source recovers");
    let checkpoint_id = run
        .state()
        .expect("the source has state")
        .loop_state()
        .and_then(|held| held.open_checkpoints().first().cloned())
        .expect("the run is parked at a checkpoint")
        .checkpoint_id;
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &common::agent_scope(),
                "abandon",
            )
            .expect("the operation id derives"),
            checkpoint_id,
            resolver: PrincipalRef {
                principal_type: "user".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            decision: Box::new(AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::AbandonAndFail,
            )),
            telemetry: AgentTelemetryContext::default(),
        },
        &fixture.router,
        fixture.now(),
    )
    .await
    .expect("the run is abandoned");
    run.settle_side_effects(&fixture.router, fixture.now())
        .await
        .expect("the run should settle");
}

/// The source run ended before the goal was decided: its send's answer was
/// lost, and an operator gave it up. The release gives the task back to a run
/// that can't work, and the task still ends, by the rule for a run that ended.
#[tokio::test]
async fn a_released_task_whose_run_already_ended_ends_with_it() {
    for kind in [Kind::OneOff, Kind::Continuous] {
        let (fixture, executor) = world(kind, vec![handoff_turn(1), proposing_turn()]).await;
        let _ = fixture
            .dispatcher
            .clone()
            .with_a2a_handoff_executor(Arc::new(LostAnswerExecutor(executor)));
        match kind {
            Kind::OneOff => hand_off_while_blocked(&fixture).await,
            Kind::Continuous => hand_off_while_suspended(&fixture).await,
        }
        abandon_the_source(&fixture).await;
        assert_eq!(source_status(&fixture).await, AgentRunStatus::Failed);

        decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
            .await
            .expect("the goal is decided");

        assert_eq!(
            task_handoff(&fixture).await,
            (refused(GOAL_DECIDED), None),
            "{kind:?}"
        );
        let task = fixture.task_snapshot().await;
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
            // Its own ended run does not end a continuous root. Its decided
            // goal does, one pass after the release.
            Kind::Continuous => {
                assert_eq!(task.status, AgentTaskStatus::InProgress);
                fixture
                    .settle_task_at(&common::task_scope())
                    .await
                    .expect("the task should settle");
                let task = fixture.task_snapshot().await;
                assert_eq!(task.status, AgentTaskStatus::Cancelled);
                assert_eq!(task.terminal_reason, cancelled_for("goal-criteria-not-met"));
            }
        }
    }
}

/// The way out for an operator who does not want the agent back at work:
/// cancel the task instead. The handoff resolves for the cancellation, and the
/// run winds down without another turn.
#[tokio::test]
async fn a_stranded_task_can_be_cancelled_instead() {
    let fixture = stranded_record().await;

    fixture
        .apply_task_command(AgentTaskEntityCommand::Cancel {
            operation_id: operation(AgentOperationKind::Cancellation, "cancel-1"),
            reason: "operator".to_string(),
        })
        .await
        .expect("the cancel applies");
    drive(&fixture).await;

    assert_eq!(
        task_handoff(&fixture).await,
        (refused("task-cancel-requested"), None)
    );
    let task = fixture.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.outstanding_escrow, 0, "the ledger closed");
    assert_eq!(source_status(&fixture).await, AgentRunStatus::Cancelled);
}

/// The owner is lost at every write from the decision on. The next owner has
/// only the durable record and the decision's own command, sent again, and
/// every window comes to the same end.
#[tokio::test]
async fn a_release_converges_across_every_crash_point() {
    let (fixture, _executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
    fixture.tasks.reset_writes();
    fixture.runs.reset_writes();
    decide(&fixture, AgentGoalTerminalReason::CriteriaNotMet)
        .await
        .expect("the goal is decided");
    drive(&fixture).await;
    assert_released_and_finished(&fixture, "the crash-free reference").await;
    let task_writes = fixture.tasks.writes();
    let run_writes = fixture.runs.writes();
    assert!(
        task_writes >= 2 && run_writes >= 1,
        "the decision and the release are two writes of the task's, and the \
         answer is one of the run's; saw {task_writes} and {run_writes}"
    );

    for (on_tasks, writes) in [(true, task_writes), (false, run_writes)] {
        for point in 1..=writes {
            for window in [CrashPoint::BeforeWrite, CrashPoint::AfterWrite] {
                let (fixture, _executor) =
                    suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
                let command = decision(&fixture, AgentGoalTerminalReason::CriteriaNotMet).await;
                if on_tasks {
                    fixture.tasks.crash_at(point, window);
                } else {
                    fixture.runs.crash_at(point, window);
                }
                let _ = fixture.apply_task_command(command.clone()).await;
                drive(&fixture).await;
                let story = if on_tasks {
                    fixture.tasks.assert_crash_fired(point, window);
                    fixture.tasks.survive();
                    format!("task-store write {point}, {window:?}")
                } else {
                    fixture.runs.assert_crash_fired(point, window);
                    fixture.runs.survive();
                    format!("run-store write {point}, {window:?}")
                };

                let _ = fixture.apply_task_command(command).await;
                drive(&fixture).await;
                assert_released_and_finished(&fixture, &story).await;
            }
        }
    }
}

/// Applies `command` through an owner whose every delivery is lost: what the
/// command owes stays in the task's journal.
async fn apply_undelivered(fixture: &Fixture, command: AgentTaskEntityCommand) {
    let mut task = AgentTaskEntityStore::new(
        common::task_scope(),
        fixture.tasks.clone(),
        fixture.agents.clone(),
        fixture.history.clone(),
    )
    .with_wake_timers(fixture.rewake_parker.clone());
    task.recover(fixture.now())
        .await
        .expect("the task recovers");
    task.apply(command, &AgentExchangeRouter::new(), fixture.now())
        .await
        .expect("the command applies");
}

/// The goal is decided while the target's offer is on its way. The target's
/// own answer settles that handoff. Taken back, the task would leave a run
/// behind that holds budget and that nobody owns.
#[tokio::test]
async fn a_target_already_offered_the_task_is_left_alone() {
    let (fixture, _executor) = suspended_world(vec![handoff_turn(1), proposing_turn()]).await;
    apply_undelivered(&fixture, resume_command()).await;
    let command = decision(&fixture, AgentGoalTerminalReason::CriteriaNotMet).await;
    apply_undelivered(&fixture, command).await;

    assert_eq!(
        task_handoff(&fixture).await,
        (AgentTaskHandoffStatus::Initiated, Some(2)),
        "the offer stands"
    );
    let assignment = fixture
        .task_snapshot()
        .await
        .assignment
        .expect("the target is offered the task");
    assert_eq!(&assignment.agent, handoff_target_scope().agent());
    assert_eq!(assignment.status, AgentAssignmentStatus::Offered);

    drive(&fixture).await;

    assert_eq!(
        task_handoff(&fixture).await,
        (AgentTaskHandoffStatus::Accepted, Some(2))
    );
    assert_eq!(source_status(&fixture).await, AgentRunStatus::HandedOff);
}
