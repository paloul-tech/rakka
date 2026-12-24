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
//! A gate that cannot answer (an error, or a hold code out of bound) decides
//! nothing and fails nothing: a command's own transition commits undecided
//! and answers success, a settle pass and an exchange delivery carry on past
//! the skipped decision, nothing is recorded, and the next settle pass asks
//! again. The fault is counted on `rakka.agent.work_gate.faults`.
//!
//! Every test drives real entities over durable stores.

mod common;

use common::ended_run::{stored_state, stored_task, task_history, task_revision};
use common::failing_history::FailingSink;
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
    load_agent_run_state, load_agent_task_state, wake_admission_command,
    AgentAssignmentRefusalReason, AgentBudgetAllocation, AgentBudgetCeilings, AgentExchangeState,
    AgentGoalLifecycleStatus, AgentGoalStatus, AgentGoalTerminalReason, AgentModelTurn,
    AgentOperationId, AgentOperationKind, AgentRunStatus, AgentSchemaPolicy, AgentTask,
    AgentTaskContent, AgentTaskCreation, AgentTaskDefinition, AgentTaskEntityCommand,
    AgentTaskEntityReply, AgentTaskEntityStore, AgentTaskHandoffStatus, AgentTaskHistoryKind,
    AgentTaskOwnership, AgentTaskResultCheck, AgentTaskResultRule, AgentTaskRuleId, AgentTaskScope,
    AgentTaskStatus, AgentTaskTerminalReason, AgentToolCallId, AgentToolCallRequest,
    AgentWorkOrigin, ScheduleRevision, AGENT_WORK_HELD_CODE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_core::InMemoryMetricsRecorder;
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

// --- a gate that faults ------------------------------------------------------

/// The stable name of the work-gate fault counter.
const FAULTS: &str = "rakka.agent.work_gate.faults";

/// A gate that cannot answer: every ask is an error.
fn failing() -> Arc<ScriptedWorkGate> {
    ScriptedWorkGate::new(ScriptedWorkAnswer::Fail("unreachable".to_string()))
}

/// The fixture task's plain creation: root work for the fixture agent.
fn creation_command() -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("the operation id derives"),
        creation: Box::new(AgentTaskCreation {
            definition: task_definition(),
            input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: Some(agent_id()),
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
    }
}

/// Asserts nothing was decided about `task`: created, unassigned, nothing
/// spent, and no refusal on record.
fn assert_undecided(task: &AgentTask) {
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert!(task.assignment.is_none());
    assert_eq!(
        task.assignment_generation.get(),
        0,
        "no generation is spent"
    );
    assert_eq!(task.assignments, 0);
    assert_eq!(task.escrow.outstanding().count(), 0, "no escrow is open");
    assert!(
        task.last_refusal.is_none(),
        "nothing is recorded, got {:?}",
        task.last_refusal
    );
}

#[tokio::test]
async fn a_gate_fault_commits_a_create_undecided_and_answers_success() {
    let gate = failing();
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = fixture()
        .with_metrics(metrics.clone())
        .with_work_gate(gate.clone());
    fx.instantiate_agent().await;

    let reply = fx
        .apply_task_command(creation_command())
        .await
        .expect("a fault fails nothing");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "the creation committed, got {reply:?}"
    );

    assert_undecided(&stored_task(&fx).await);
    assert!(gate.calls() >= 1, "the gate was asked");
    assert!(
        refused_rows(&fx).await.is_empty(),
        "no refusal is published"
    );
    assert!(fx.run_snapshot().await.is_none(), "no run was created");
    let counted = metrics.snapshot().counter_total(FAULTS);
    assert!(counted >= 1.0, "the fault is counted");
    assert_eq!(counted, gate.calls() as f64, "each fault is counted once");
}

#[tokio::test]
async fn a_settle_pass_carries_on_past_a_gate_fault() {
    let gate = failing();
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;

    // The creation commits under the fault, and its own pass fails at the
    // publish with the history sink down, so its rows are owed.
    let sink = FailingSink::over(&fx, 1);
    let mut store = AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        sink.clone(),
    )
    .with_work_gate(gate.clone());
    store.recover(fx.now()).await.expect("the task recovers");
    let failed = store
        .apply(creation_command(), &fx.router, fx.now())
        .await
        .expect_err("the pass fails at the publish");
    assert_eq!(failed, FailingSink::error());
    assert!(
        !stored_state(&fx).await.pending_history().is_empty(),
        "the creation's rows are owed"
    );

    // The sink is back and the gate still faults. The pass asks it, skips
    // the decision, and carries on: it publishes the owed rows and returns
    // its progress.
    sink.restore();
    let asked = gate.calls();
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("a fault does not fail the pass");
    assert!(gate.calls() > asked, "the pass asked the gate");
    assert!(!progress.assigned);
    assert!(progress.history_flushed >= 1, "the owed rows are published");
    assert!(
        stored_state(&fx).await.pending_history().is_empty(),
        "nothing is left owed"
    );
    assert!(
        task_history(&fx)
            .await
            .iter()
            .any(|entry| entry.kind == AgentTaskHistoryKind::Created),
        "the creation's row is published"
    );
    assert!(refused_rows(&fx).await.is_empty(), "no refusal is recorded");
    assert_undecided(&stored_task(&fx).await);
}

#[tokio::test]
async fn the_first_settle_after_the_gate_recovers_starts_the_task() {
    let gate = failing();
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.apply_task_command(creation_command())
        .await
        .expect("the creation commits");
    settle(&fx).await;
    assert_undecided(&stored_task(&fx).await);

    gate.answer(starting());
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    assert!(progress.assigned, "this pass assigned the task");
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
    assert!(task.last_refusal.is_none());
}

#[tokio::test]
async fn an_out_of_bound_hold_code_is_a_fault_not_a_hold() {
    let gate = holding("Not Valid");
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = fixture()
        .with_metrics(metrics.clone())
        .with_work_gate(gate.clone());
    fx.instantiate_agent().await;

    let reply = fx
        .apply_task_command(creation_command())
        .await
        .expect("a fault fails nothing");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
    assert_undecided(&stored_task(&fx).await);
    assert!(refused_rows(&fx).await.is_empty(), "no hold is published");
    let counted = metrics.snapshot().counter_total(FAULTS);
    assert!(counted >= 1.0, "the bad code is counted as a fault");

    // A later pass asks again, faults again, and writes nothing.
    let (revision, history) = (task_revision(&fx).await, task_history(&fx).await);
    settle(&fx).await;
    assert!(metrics.snapshot().counter_total(FAULTS) > counted);
    assert_eq!(
        task_revision(&fx).await,
        revision,
        "the skipped decision writes nothing"
    );
    assert_eq!(task_history(&fx).await, history);
}

#[tokio::test]
async fn a_fault_keeps_a_recorded_hold_and_writes_nothing() {
    let gate = holding(HOLD);
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.create_task().await;
    assert_held(&stored_task(&fx).await, HOLD);

    // The gate fails: the skipped decision neither records nor clears.
    gate.answer(ScriptedWorkAnswer::Fail("unreachable".to_string()));
    let (revision, history) = (task_revision(&fx).await, task_history(&fx).await);
    let asked = gate.calls();
    settle(&fx).await;
    assert!(gate.calls() > asked, "the pass asked the gate");
    assert_held(&stored_task(&fx).await, HOLD);
    assert_eq!(task_revision(&fx).await, revision);
    assert_eq!(task_history(&fx).await, history);
}

/// The epoch task at `scope`.
async fn epoch_task(fx: &Fixture, scope: &AgentTaskScope) -> AgentTask {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the epoch loads")
        .expect("the epoch exists")
        .task()
        .expect("the epoch is created")
        .clone()
}

#[tokio::test]
async fn an_exchange_delivered_during_a_fault_still_replies() {
    let gate = failing();
    let fx = fixture().with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    // A human-owned control root asks about nothing itself, so the only
    // decision is the epoch's, made as the epoch accepts its creation.
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;

    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let (epoch, run) = epoch_scopes_for(binding.wake_id());
    let reply = fx
        .apply_task_command(wake_admission_command(binding).expect("the admission derives"))
        .await
        .expect("the admission applies");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));

    // The admission's pass delivered the epoch's creation exchange. The epoch
    // asked the gate as it accepted it, and the fault did not stop its reply.
    assert!(
        gate.requests()
            .iter()
            .any(|request| request.task == epoch && request.origin == AgentWorkOrigin::Epoch),
        "the delivery asked the gate about the epoch"
    );
    assert!(
        stored_state(&fx)
            .await
            .exchange_journal()
            .outstanding()
            .is_empty(),
        "the root's creation exchange was answered"
    );
    assert_undecided(&epoch_task(&fx, &epoch).await);
    // So a pass over the root, the gate still failing, has nothing to send.
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the root settles");
    assert_eq!((progress.failed, progress.outstanding), (0, 0));

    gate.answer(starting());
    let progress = fx.settle_task_at(&epoch).await.expect("the epoch settles");

    assert!(progress.assigned, "this pass assigned the epoch");
    assert_eq!(epoch_task(&fx, &epoch).await.assignment_generation.get(), 1);
    assert!(
        load_agent_run_state(&fx.runs, &run, &AgentSchemaPolicy::default())
            .await
            .expect("the run state loads")
            .is_some(),
        "the epoch's run started"
    );
}

#[tokio::test]
async fn a_handoff_during_a_fault_records_the_transfer_and_offers_the_target_later() {
    // Root work starts; only the gate's answer about the transfer's target
    // fails.
    let gate = ScriptedWorkGate::new(starting());
    gate.answer_for(
        AgentWorkOrigin::HandoffTarget,
        ScriptedWorkAnswer::Fail("unreachable".to_string()),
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

    // The source hands off. The transfer commits; the decision that would
    // offer the target is skipped, and every later pass skips it again.
    fx.pump().await.expect("the loop quiesces");
    for _round in 0..2 {
        settle(&fx).await;
    }

    let task = stored_task(&fx).await;
    let handoff = task.handoff.as_deref().expect("the transfer is recorded");
    assert_eq!(handoff.status, AgentTaskHandoffStatus::Initiated);
    assert_eq!(
        handoff.target_generation, None,
        "the target is not offered yet"
    );
    assert_eq!(
        task.assignment_generation.get(),
        1,
        "only the source's generation was spent"
    );
    assert!(task.last_refusal.is_none(), "nothing is recorded");
    assert!(
        gate.requests().iter().any(|request| {
            request.origin == AgentWorkOrigin::HandoffTarget && request.agent == handoff_target_id()
        }),
        "the target was asked about"
    );

    // The gate recovers: the next pass offers the target its generation.
    gate.answer(starting());
    settle(&fx).await;

    let task = stored_task(&fx).await;
    let handoff = task.handoff.as_deref().expect("the transfer is recorded");
    assert_eq!(
        handoff.target_generation.map(|generation| generation.get()),
        Some(2),
        "the target is offered the task"
    );
    assert_eq!(task.assignment_generation.get(), 2);
}
