//! A deployment's work gate holds new work at the assignment decision (issue
//! #305).
//!
//! A deployment wires an [`rakka_agent::AgentWorkGate`] into every driver of
//! its tasks. The task asks it once its agent's own facts admit the work and
//! an assignment is still possible, naming only the task, the agent and why
//! the work arose. A hold records the refusal `work-held` with the gate's
//! code, spends no assignment and opens no escrow, and the next settle pass
//! asks again. A pending handoff the gate holds resolves refused instead,
//! and goes back to its source; a held board claim resolves the same way
//! (that case lives in `team_claim_assignment.rs`, beside its board).
//!
//! The decision keeps its order: the agent's own refusals come first (a
//! terminated agent still cancels its task), and exhausted assignments still
//! end the task (that case lives in `task_entity.rs`, beside the refusing run
//! probe it needs). A goal's deadline still ends a held task, and a hold never
//! applies the goal's exhaustion policy.
//!
//! Every test drives real entities over durable stores.

mod common;

use common::ended_run::{stored_task, task_history, task_revision};
use common::{
    agent_id, continuous_goal_mode, epoch_scopes_for, goal_id, goal_spec, goal_spec_draft,
    goal_spec_with_handoff, goal_task_creation_command, handoff_config, handoff_target_id,
    handoff_target_scope, handoff_tool_id, scheduled_wake_binding, schema, task_definition,
    task_definition_id, task_scope, wake_policy, ApplyingHandoffExecutor, Fixture, AGENT,
    HANDOFF_SKILL, TASK, TENANT,
};
use rakka_agent::testkit::{
    DeterministicModelAdapter, ScriptedDispatcher, ScriptedWorkAnswer, ScriptedWorkGate,
};
use rakka_agent::{
    load_agent_task_state, wake_admission_command, AgentAssignmentRefusalReason,
    AgentBudgetAllocation, AgentBudgetCeilings, AgentGoalLifecycleStatus, AgentGoalStatus,
    AgentGoalTerminalReason, AgentModelTurn, AgentOperationId, AgentOperationKind, AgentRunStatus,
    AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskCreation, AgentTaskDefinition,
    AgentTaskEntityCommand, AgentTaskHandoffStatus, AgentTaskHistoryKind, AgentTaskOwnership,
    AgentTaskResultCheck, AgentTaskResultRule, AgentTaskRuleId, AgentTaskStatus,
    AgentTaskTerminalReason, AgentToolCallId, AgentToolCallRequest, AgentWorkOrigin,
    ScheduleRevision, AGENT_WORK_HELD_CODE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use serde_json::json;
use std::sync::atomic::Ordering;
use std::sync::Arc;

const HOLD: &str = "monthly-allowance";

fn proposing_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "resolved" }))
                .expect("the proposal is inline-bounded"),
        )
}

fn fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::new().with_turn(proposing_turn()))
}

fn holding(code: &str) -> Arc<ScriptedWorkGate> {
    ScriptedWorkGate::new(ScriptedWorkAnswer::Hold(code.to_string()))
}

fn starting() -> ScriptedWorkAnswer {
    ScriptedWorkAnswer::Start(AgentBudgetCeilings::unbounded())
}

async fn settle(fx: &Fixture) {
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
}

/// The details of every `AssignmentRefused` row the task has published.
async fn refused_rows(fx: &Fixture) -> Vec<String> {
    task_history(fx)
        .await
        .into_iter()
        .filter(|entry| entry.kind == AgentTaskHistoryKind::AssignmentRefused)
        .map(|entry| entry.detail)
        .collect()
}

/// Asserts the task is held under `code`: not assigned, nothing spent, and
/// the hold on record.
fn assert_held(task: &AgentTask, code: &str) {
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert!(task.assignment.is_none());
    assert_eq!(
        task.assignment_generation.get(),
        0,
        "no generation is spent"
    );
    assert_eq!(task.assignments, 0);
    assert_eq!(task.escrow.outstanding().count(), 0, "no escrow is open");
    let refusal = task.last_refusal.as_ref().expect("the hold is on record");
    assert_eq!(refusal.agent, agent_id());
    assert_eq!(refusal.reason, AgentAssignmentRefusalReason::WorkHeld);
    assert_eq!(refusal.reason.code(), "work-held");
    assert_eq!(refusal.detail, code);
}

#[tokio::test]
async fn a_held_task_spends_no_assignment_and_a_later_pass_writes_nothing() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.create_task().await;

    let task = stored_task(&fx).await;
    assert_held(&task, HOLD);
    let requests = gate.requests();
    assert_eq!(requests[0].origin, AgentWorkOrigin::Root);
    assert_eq!(requests[0].task, task_scope());
    assert_eq!(requests[0].agent, agent_id());
    assert_eq!(refused_rows(&fx).await, [format!("work-held: {HOLD}")]);
    assert!(fx.run_snapshot().await.is_none(), "no run was created");

    // A later pass asks again, and, still held, writes nothing.
    let (revision, history) = (task_revision(&fx).await, task_history(&fx).await);
    let asked = gate.calls();
    settle(&fx).await;
    assert!(gate.calls() > asked, "the pass asks the gate again");
    assert_eq!(task_revision(&fx).await, revision);
    assert_eq!(task_history(&fx).await, history);
}

#[tokio::test]
async fn a_settle_pass_alone_starts_a_held_task_when_the_gate_opens() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.create_task().await;
    assert_held(&stored_task(&fx).await, HOLD);

    gate.answer(starting());
    settle(&fx).await;

    let task = stored_task(&fx).await;
    assert_eq!(task.assignment_generation.get(), 1);
    assert_eq!(task.assignments, 1);
    assert!(
        matches!(
            task.status,
            AgentTaskStatus::Assigned | AgentTaskStatus::InProgress
        ),
        "the task is assigned, got {:?}",
        task.status
    );
    assert!(
        task.last_refusal.is_none(),
        "the assignment clears the hold"
    );
    let last = gate.requests().pop().expect("the gate was asked");
    assert_eq!(last.origin, AgentWorkOrigin::Root);
}

#[tokio::test]
async fn a_changed_hold_code_is_recorded_once_per_change() {
    let gate = holding("a");
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.create_task().await;
    settle(&fx).await;

    gate.answer(ScriptedWorkAnswer::Hold("b".to_string()));
    settle(&fx).await;
    settle(&fx).await;

    assert_eq!(refused_rows(&fx).await, ["work-held: a", "work-held: b"]);
    assert_held(&stored_task(&fx).await, "b");
}

#[tokio::test]
async fn the_agents_own_refusal_comes_first_and_the_gate_is_not_asked() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.set_suspended(true, "suspend").await;
    fx.create_task().await;
    settle(&fx).await;

    let task = stored_task(&fx).await;
    let refusal = task.last_refusal.expect("the refusal is on record");
    assert_eq!(refusal.reason, AgentAssignmentRefusalReason::AgentNotActive);
    assert_eq!(
        gate.calls(),
        0,
        "the gate is not asked about a refused agent"
    );
}

#[tokio::test]
async fn a_terminated_agents_task_still_cancels_under_a_hold() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.create_task().await;
    assert_held(&stored_task(&fx).await, HOLD);
    let asked = gate.calls();

    fx.terminate_agent().await;
    settle(&fx).await;
    settle(&fx).await;

    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: "agent-terminated".to_string()
        })
    );
    assert_eq!(
        gate.calls(),
        asked,
        "a terminated agent is never asked about"
    );
}

#[tokio::test]
async fn a_human_owned_task_never_asks_the_gate() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.apply_task_command(AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("the operation id derives"),
        creation: Box::new(AgentTaskCreation {
            definition: task_definition().with_ownership(AgentTaskOwnership::Human),
            input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
            team: None,
            goal: None,
            goal_mode: Default::default(),
            goal_spec: None,
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    })
    .await
    .expect("the human-owned task creates");
    settle(&fx).await;

    let task = stored_task(&fx).await;
    assert!(task.last_refusal.is_none());
    assert_eq!(gate.calls(), 0);
}

#[tokio::test]
async fn an_epoch_is_asked_with_the_epoch_origin() {
    let gate = ScriptedWorkGate::new(starting());
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    // A human-owned control root: the only work it creates is its epochs.
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    assert_eq!(gate.calls(), 0, "the control root itself assigns nothing");

    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let (epoch, _run) = epoch_scopes_for(binding.wake_id());
    fx.apply_task_command(wake_admission_command(binding).expect("the admission derives"))
        .await
        .expect("the admission applies");
    fx.settle_task_at(&epoch).await.expect("the epoch settles");

    let requests = gate.requests();
    assert!(!requests.is_empty(), "the epoch's decision asked the gate");
    for request in &requests {
        assert_eq!(request.task, epoch, "only the epoch is asked about");
        assert_eq!(request.origin, AgentWorkOrigin::Epoch);
        assert_eq!(request.agent, agent_id());
    }
    let epoch_task = load_agent_task_state(&fx.tasks, &epoch, &AgentSchemaPolicy::default())
        .await
        .expect("the epoch loads")
        .expect("the epoch exists")
        .task()
        .expect("the epoch is created")
        .clone();
    assert_eq!(
        epoch_task.assignment_generation.get(),
        1,
        "a start assigns the epoch"
    );
}

// --- the handoff world -------------------------------------------------------

fn handoff_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Transferring the ticket to billing.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id should be valid"),
                handoff_tool_id(),
                json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
            )
            .expect("the tool call is bounded"),
        )
}

/// A world whose source hands the task off on turn one, and whose next turn
/// (the source's, after a refused transfer) proposes.
fn handoff_fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn(handoff_turn())
            .with_turn(proposing_turn()),
    ))
    .with_delegation(handoff_config())
}

/// The fixture definition with a bounded per-run allocation, so the task can
/// afford the target's generation beside the source's open escrow child.
fn handoff_task_definition() -> AgentTaskDefinition {
    let mut per_run = AgentBudgetAllocation::unbounded();
    per_run.set(rakka_agent::AgentBudgetDimension::LoopIterations, Some(3));
    task_definition()
        .with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(12),
            ..AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(per_run)
}

#[tokio::test]
async fn a_hold_on_a_handoff_resolves_it_refused_work_held() {
    // Root work starts; only the transfer's target is held.
    let gate = ScriptedWorkGate::new(starting());
    gate.answer_for(
        AgentWorkOrigin::HandoffTarget,
        ScriptedWorkAnswer::Hold(HOLD.to_string()),
    );
    let fx = handoff_fixture().with_work_gate(gate.clone());
    let executor = ApplyingHandoffExecutor::over(&fx);
    let _ = fx.dispatcher.clone().with_a2a_handoff_executor(executor);
    fx.instantiate_agent().await;
    fx.instantiate_agent_at(handoff_target_scope()).await;
    fx.apply_task_command(goal_task_creation_command(
        handoff_task_definition(),
        goal_spec_draft(goal_spec_with_handoff(), true),
    ))
    .await
    .expect("the goal task creates");

    // The source hands off; the transfer's own decision asks about the
    // target, the hold refuses it there, and the source takes the refusal as
    // its tool result and completes the task itself.
    fx.pump().await.expect("the loop converges");
    for _round in 0..2 {
        settle(&fx).await;
    }

    let task = stored_task(&fx).await;
    let handoff = task.handoff.as_deref().expect("the transfer is recorded");
    assert_eq!(
        handoff.status,
        AgentTaskHandoffStatus::Refused {
            code: AGENT_WORK_HELD_CODE.to_string()
        }
    );
    assert_eq!(
        handoff.target_generation, None,
        "the target was never offered"
    );
    assert_eq!(
        task.assignment_generation.get(),
        1,
        "only the source's generation was spent"
    );
    assert!(
        gate.requests().iter().any(|request| {
            request.origin == AgentWorkOrigin::HandoffTarget && request.agent == handoff_target_id()
        }),
        "the target was asked about as a handoff target"
    );
    assert!(
        gate.requests()
            .iter()
            .all(|request| request.origin != AgentWorkOrigin::HandoffTarget
                || request.agent == handoff_target_id()),
        "only the target is asked about as one"
    );
    assert!(
        task.last_refusal.is_none(),
        "the hold resolved the transfer; it is not the task's own refusal"
    );
    assert_eq!(task.status, AgentTaskStatus::Completed);
    let source = fx.run_snapshot().await.expect("the source run exists");
    assert_eq!(source.scope.agent().as_str(), AGENT);
    assert_eq!(source.status, AgentRunStatus::Completed);
}

// --- goals -------------------------------------------------------------------

#[tokio::test]
async fn a_goal_deadline_ends_a_held_task() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.deadline = Some(rakka_agent_workflow::AgentTimestampMillis::new(5_000));
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    assert_held(&stored_task(&fx).await, HOLD);

    fx.clock.store(6_000, Ordering::SeqCst);
    settle(&fx).await;

    // As a passed deadline ends any task: the goal expires and its task is
    // cancelled for it.
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: format!("goal-{}", AgentGoalTerminalReason::DeadlineExpired.code())
        })
    );
    let goal = task.goal_state.as_deref().expect("the goal record exists");
    assert_eq!(goal.status(), AgentGoalStatus::Expired);
    assert_eq!(task.assignments, 0, "the held task never ran");
}

/// A definition whose ceilings leave headroom above the goal's allocation,
/// the setup of `goal_budget.rs`.
fn roomy_definition() -> AgentTaskDefinition {
    AgentTaskDefinition::new(
        task_definition_id(),
        "Resolve one customer support ticket under the goal's allocation.",
        schema("ticket-input"),
        schema("ticket-result"),
    )
    .expect("task definition should be valid")
    .with_result_rule(AgentTaskResultRule::new(
        AgentTaskRuleId::new("answer-present").expect("rule id should be valid"),
        AgentTaskResultCheck::NonEmptyString {
            pointer: "/answer".to_string(),
        },
    ))
    .with_budgets(AgentBudgetCeilings {
        max_loop_iterations: Some(10),
        ..AgentBudgetCeilings::unbounded()
    })
}

#[tokio::test]
async fn a_held_task_does_not_apply_its_goals_exhaustion_policy() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    // An agent-owned continuous root whose goal holds nothing in the loop
    // dimension: unheld, its very first assignment refusal is permanent and
    // the goal's policy parks it.
    let mut spec = goal_spec();
    spec.allocation = AgentBudgetAllocation {
        loop_iterations: Some(0),
        ..AgentBudgetAllocation::unbounded()
    };
    fx.apply_task_command(AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("operation id should be derivable"),
        creation: Box::new(AgentTaskCreation {
            definition: roomy_definition(),
            input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: Some(agent_id()),
            team: None,
            goal: Some(goal_id()),
            goal_mode: continuous_goal_mode(wake_policy()),
            goal_spec: Some(Box::new(goal_spec_draft(spec, true))),
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    })
    .await
    .expect("the goal task creates");
    settle(&fx).await;

    let task = stored_task(&fx).await;
    assert_held(&task, HOLD);
    let goal = task.goal_state.as_deref().expect("the goal record exists");
    assert_eq!(
        goal.status(),
        AgentGoalStatus::Active,
        "the goal is not parked"
    );
    let admission = task
        .wake_controller
        .as_ref()
        .expect("the controller exists")
        .lifecycle();
    assert_eq!(admission.status(), AgentGoalLifecycleStatus::Active);

    // The setup is what it claims: once the gate opens, the same budget
    // refusal parks the goal under its policy.
    gate.answer(starting());
    settle(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(
        task.last_refusal.as_ref().map(|refusal| refusal.reason),
        Some(AgentAssignmentRefusalReason::BudgetUnavailable)
    );
    let goal = task.goal_state.as_deref().expect("the goal record exists");
    assert_eq!(goal.status(), AgentGoalStatus::Waiting);
}
