//! The goal-scope budget-exhaustion policy: park, escalate, terminate, and
//! the one resume door that reactivates what a park stopped.
//!
//! Specification: section 8.1 ("durability does not authorize unbounded
//! compute: a budget or progress limit MUST park, escalate, or terminate
//! according to policy") and section 9.7 (hard ceilings deterministically
//! park, escalate, or terminate per persisted policy; the goal allocation
//! sits between the definition ceiling and the task's runs). The run-side
//! behavior — park, ask, stop on a zero grant — is scenario 52's, proven in
//! `escrow_ledger.rs` and unchanged here; what this file proves is the goal
//! scope's own reaction to the exhaustion it observes, and what the root task
//! then does about the run that spent the budget (issue #254): it lets the
//! run go and waits with its goal, and a top-up starts a new one.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use rakka_agent::testkit::{CrashPoint, InProcessRunEntityTransport, ScriptedDispatcher};
use rakka_agent::{
    load_agent_run_state, load_agent_task_state, run_id_for_assignment, run_outcome_operation_id,
    AgentAssignmentGeneration, AgentAssignmentStatus, AgentBudgetAllocation, AgentBudgetCeilings,
    AgentBudgetDimension, AgentEntityClass, AgentExchangeDeliveryError,
    AgentExchangeDeliveryFuture, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
    AgentExchangeReply, AgentExchangeResult, AgentExchangeTransport, AgentGoalDecision,
    AgentGoalExhaustionAction, AgentGoalLifecycleStatus, AgentGoalState, AgentGoalStatus,
    AgentGoalTerminalReason, AgentGoalWaitReason, AgentOperationId, AgentOperationKind,
    AgentRevisionNumber, AgentRunCancelReceipt, AgentRunScope, AgentRunStatus,
    AgentRunTerminalReason, AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskCreation,
    AgentTaskDefinition, AgentTaskDependencyDeclaration, AgentTaskDependencyOutcome,
    AgentTaskEntityCommand, AgentTaskEntityReply, AgentTaskError, AgentTaskHistoryCursor,
    AgentTaskHistoryEntry, AgentTaskHistoryKind, AgentTaskHistoryStore, AgentTaskId,
    AgentTaskLimits, AgentTaskResultCheck, AgentTaskResultRule, AgentTaskRuleId, AgentTaskState,
    AgentTaskStatus, AgentTaskTerminalReason, InMemoryAgentRunEffectSink,
    AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE, AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
    AGENT_RUN_END_UNREPORTED_CODE,
};
use rakka_persistence::{DurableStateStore, Revision};
use serde_json::json;

mod common;

use common::{
    agent_id, calling, committed_children, continuous_goal_mode, create_real_child,
    delegation_config, goal_evaluation, goal_id, goal_spec, goal_spec_draft,
    goal_task_creation_command, proposing_turn, provenance, schema, skill_id, task_definition_id,
    task_scope, tenant, wake_policy, Fixture, RunStore, SkillNamedExecutor, DELEGATION_TOOL, SKILL,
    TASK, TENANT,
};

fn fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::new())
}

fn operation(step: &str) -> AgentOperationId {
    AgentOperationId::new(AgentOperationKind::Command, [TENANT, TASK, step])
        .expect("the operation id derives")
}

/// A definition whose ceilings leave headroom above the goal's allocation, so
/// a resume's widening has room to grow into.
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

/// The fixture goal holding three loop iterations — all of which the first
/// run is escrowed, so its top-up ask is answered with nothing.
fn exhausted_goal(action: AgentGoalExhaustionAction) -> rakka_agent::AgentGoalSpec {
    let mut spec = goal_spec();
    spec.allocation = AgentBudgetAllocation {
        loop_iterations: Some(3),
        ..AgentBudgetAllocation::unbounded()
    };
    spec.exhaustion.default = action;
    spec
}

fn refused_code(result: Result<AgentTaskEntityReply, AgentTaskError>) -> String {
    match result {
        Err(error) => error.code().to_string(),
        Ok(other) => panic!("expected a refusal, got {other:?}"),
    }
}

fn applied(result: Result<AgentTaskEntityReply, AgentTaskError>) -> rakka_agent::AgentTaskOutcome {
    match result {
        Ok(AgentTaskEntityReply::Applied { outcome }) => outcome,
        other => panic!("expected the command to apply, got {other:?}"),
    }
}

async fn goal_record(fx: &Fixture) -> rakka_agent::AgentGoalState {
    let state = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the state exists");
    state
        .task()
        .expect("the task is created")
        .goal_state
        .as_deref()
        .expect("the goal record exists")
        .clone()
}

// --- the run that spent the budget (issue #254) ----------------------------

fn generation(number: u64) -> AgentAssignmentGeneration {
    AgentAssignmentGeneration::new(number)
}

/// The run that serves assignment generation `number` of the fixture task.
fn run_of(number: u64) -> AgentRunScope {
    let run =
        run_id_for_assignment(task_scope().task(), generation(number)).expect("the run id derives");
    AgentRunScope::new(tenant(), agent_id(), run).expect("the run scope is valid")
}

async fn stored_state(fx: &Fixture) -> AgentTaskState {
    load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the state exists")
}

async fn stored_task(fx: &Fixture) -> AgentTask {
    stored_state(fx)
        .await
        .task()
        .expect("the task is created")
        .clone()
}

fn goal_of(task: &AgentTask) -> &AgentGoalState {
    task.goal_state.as_deref().expect("the goal record exists")
}

async fn task_revision(fx: &Fixture) -> Option<Revision> {
    fx.tasks
        .load(&task_scope().persistence_id())
        .await
        .expect("the store loads")
        .map(|record| record.revision)
}

async fn run_status(fx: &Fixture, number: u64) -> Option<AgentRunStatus> {
    load_agent_run_state(&fx.runs, &run_of(number), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .and_then(|state| state.status())
}

/// Where the task's ask to its run `number` stands: how many times the
/// journal holds it unanswered, and how many times answered.
async fn asks(fx: &Fixture, number: u64) -> (usize, usize) {
    let operation =
        run_outcome_operation_id(&task_scope(), generation(number)).expect("the id derives");
    let encoded = serde_json::to_value(stored_state(fx).await).expect("the state encodes");
    let held = |list: &str| {
        encoded["journal"][list]
            .as_array()
            .expect("the journal holds the list")
            .iter()
            .filter(|entry| entry.to_string().contains(operation.as_str()))
            .count()
    };
    (held("pending"), held("settled"))
}

/// The run and the code of every assignment the task let go, in order.
async fn releases(fx: &Fixture) -> Vec<(AgentTaskStatus, AgentRunScope, String)> {
    history(fx)
        .await
        .into_iter()
        .filter(|entry| entry.kind == AgentTaskHistoryKind::AssignmentReleased)
        .map(|entry| {
            let agent = entry.agent.expect("the entry names the agent");
            let run = entry.run.expect("the entry names the run");
            (
                entry.status,
                AgentRunScope::new(tenant(), agent, run).expect("the run scope is valid"),
                entry.detail,
            )
        })
        .collect()
}

async fn history(fx: &Fixture) -> Vec<AgentTaskHistoryEntry> {
    let mut entries = Vec::new();
    let mut cursor = Some(AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = fx
            .history
            .read(&task_scope(), position)
            .await
            .expect("the history reads");
        entries.extend(page.entries);
        cursor = page.next;
    }
    entries
}

async fn create_goal_task(
    fx: &Fixture,
    definition: AgentTaskDefinition,
    spec: rakka_agent::AgentGoalSpec,
) {
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        definition,
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the creation applies");
}

/// Settles the run `number` and answers the calls it sent.
async fn drive_run(fx: &Fixture, number: u64) {
    let mut run = fx.run_at(&run_of(number));
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the dispatcher drives");
}

/// Settles the task until a pass writes nothing.
async fn settle_the_task(fx: &Fixture) {
    for _pass in 0..8 {
        let before = task_revision(fx).await;
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        if task_revision(fx).await == before {
            return;
        }
    }
    panic!("the task did not come to rest");
}

/// Drives the run `number` until it has ended on a spent budget and returned
/// it, with no settle pass of the task after that, and asserts the state every
/// test here starts from: the run ended `budget-exhausted`, and the task is
/// still in progress on it, with its ledger closed and its ask out.
async fn end_the_run_on_its_budget(fx: &Fixture, number: u64) -> AgentBudgetDimension {
    for _round in 0..64 {
        if run_status(fx, number)
            .await
            .is_some_and(AgentRunStatus::is_terminal)
        {
            if fx.task_snapshot().await.outstanding_escrow == 0 {
                break;
            }
        } else {
            fx.settle_task_at(&task_scope())
                .await
                .expect("the task settles");
        }
        drive_run(fx, number).await;
    }
    let mut run = fx.run_at(&run_of(number));
    run.recover(fx.now()).await.expect("the run recovers");
    let run = run
        .snapshot()
        .expect("the snapshot reads")
        .expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed);
    let Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) = run.terminal_reason else {
        panic!("the run spent its budget, got {:?}", run.terminal_reason);
    };

    let task = fx.task_snapshot().await;
    assert_eq!(task.outstanding_escrow, 0, "the run returned its budget");
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert_eq!(
        task.assignment
            .map(|assignment| (assignment.generation, assignment.status)),
        Some((generation(number), AgentAssignmentStatus::Accepted))
    );
    assert_eq!(asks(fx, number).await, (1, 0), "the ask is out, unanswered");
    exhaustion.dimension
}

/// [`end_the_run_on_its_budget`], and the goal is parked for what the run
/// spent.
async fn park_the_goal(fx: &Fixture, number: u64) {
    assert_eq!(
        end_the_run_on_its_budget(fx, number).await,
        AgentBudgetDimension::LoopIterations
    );
    let task = stored_task(fx).await;
    let goal = goal_of(&task);
    assert_eq!(goal.status(), AgentGoalStatus::Waiting);
    assert_eq!(
        goal.wait()
            .and_then(AgentGoalWaitReason::exhaustion)
            .map(|exhaustion| exhaustion.dimension),
        Some(AgentBudgetDimension::LoopIterations),
        "the goal waits for budget: {:?}",
        goal.wait()
    );
}

/// The settle pass that delivers the ask writes twice: the answer, then what
/// the task does about it. Loses the second, so the answer is on record and
/// nothing was done with it.
async fn answer_without_acting(fx: &Fixture, number: u64) {
    fx.tasks.crash_at(2, CrashPoint::BeforeWrite);
    fx.settle_task_at(&task_scope())
        .await
        .expect_err("the second write is lost");
    fx.tasks.assert_crash_fired(2, CrashPoint::BeforeWrite);
    fx.tasks.survive();
    assert_eq!(asks(fx, number).await, (0, 1), "the answer is on record");
    assert_eq!(
        stored_task(fx)
            .await
            .assignment
            .map(|assignment| assignment.generation),
        Some(generation(number)),
        "and the task still holds the run"
    );
}

/// A person grants the parked goal `iterations` more and resumes it.
async fn top_up(fx: &Fixture, step: &str, iterations: u64) -> rakka_agent::AgentTaskOutcome {
    let goal = goal_record(fx).await;
    let outcome = applied(
        fx.apply_task_command(AgentTaskEntityCommand::ResumeGoal {
            operation_id: operation(step),
            expected_status_revision: goal.status_revision(),
            top_up: Some(Box::new(AgentBudgetAllocation {
                loop_iterations: Some(iterations),
                ..AgentBudgetAllocation::unbounded()
            })),
            provenance: Box::new(provenance(81)),
        })
        .await,
    );
    assert_eq!(
        outcome.goal.expect("the goal outcome rides").status,
        AgentGoalStatus::Active
    );
    outcome
}

/// The task let the run `number` go for `code` and waits with its goal: it is
/// open, it holds no run, it is still its agent's, and a further pass writes
/// nothing.
async fn assert_let_go(fx: &Fixture, number: u64, code: &str) {
    let task = stored_task(fx).await;
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert!(task.assignment.is_none(), "the ended run is let go");
    assert!(task.terminal_reason.is_none() && task.cancellation.is_none());
    assert_eq!(task.assignee, Some(agent_id()), "the agent keeps the task");
    assert!(task.last_refusal.is_none(), "nobody refused anything");
    assert_eq!(u64::from(task.assignments), number, "nothing was assigned");
    assert_eq!(goal_of(&task).status(), AgentGoalStatus::Waiting);
    assert_eq!(asks(fx, number).await, (0, 1), "the run was asked once");
    let releases = releases(fx).await;
    assert_eq!(releases.len() as u64, number, "each run is let go once");
    assert_eq!(
        releases.last(),
        Some(&(AgentTaskStatus::Created, run_of(number), code.to_string()))
    );

    let before = task_revision(fx).await;
    for _pass in 0..3 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the waiting task settles");
    }
    assert_eq!(
        task_revision(fx).await,
        before,
        "a waiting task writes nothing"
    );
}

/// The task ended because its run `number` did, for `code`, and the goal it
/// holds ended with it. No further run was assigned.
async fn assert_ended_with_its_run(fx: &Fixture, number: u64, code: &str) {
    let task = stored_task(fx).await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::RunFailed {
            agent: agent_id(),
            run: run_of(number).run().clone(),
            code: code.to_string(),
            cause: None,
            reason: None,
        })
    );
    assert_eq!(u64::from(task.assignments), number, "no run was added");
    assert_eq!(
        goal_of(&task)
            .terminal()
            .map(|decision| decision.reason.clone()),
        Some(AgentGoalTerminalReason::ExecutionFailed {
            code: "run-failed".to_string()
        })
    );
}

/// The owner decides the goal for `reason` instead of topping it up.
async fn decide_the_goal(fx: &Fixture, reason: AgentGoalTerminalReason) {
    let goal = goal_record(fx).await;
    let status = reason.status();
    let outcome = applied(
        fx.apply_task_command(AgentTaskEntityCommand::RecordGoalDecision {
            operation_id: operation("decide"),
            decision: Box::new(AgentGoalDecision {
                reason,
                evaluation: Some(Box::new(goal_evaluation())),
                provenance: Some(Box::new(provenance(90))),
                expected_status_revision: goal.status_revision(),
            }),
        })
        .await,
    );
    assert_eq!(outcome.goal.expect("the goal outcome rides").status, status);
}

/// The task was cancelled because its goal was decided for `reason` while no
/// run held it. The goal keeps its own decision, no further run was assigned,
/// and a further pass writes nothing.
async fn assert_ended_with_its_goal(
    fx: &Fixture,
    assignments: u32,
    reason: AgentGoalTerminalReason,
) {
    let task = stored_task(fx).await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: format!("goal-{}", reason.code())
        })
    );
    assert_eq!(task.assignments, assignments, "no run was added");
    let goal = goal_of(&task);
    assert_eq!(goal.status(), reason.status());
    assert_eq!(
        goal.terminal().map(|decision| decision.reason.clone()),
        Some(reason),
        "the goal's own decision stands"
    );

    let before = task_revision(fx).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the ended task settles");
    assert_eq!(
        task_revision(fx).await,
        before,
        "an ended task writes nothing"
    );
}

/// Drives the run `number` until the task has completed with its result.
async fn complete_with_run(fx: &Fixture, number: u64) {
    let _ = fx.dispatcher.clone().with_turn(proposing_turn());
    for _round in 0..16 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        if stored_task(fx).await.status.is_terminal() {
            break;
        }
        drive_run(fx, number).await;
    }
    assert_eq!(stored_task(fx).await.status, AgentTaskStatus::Completed);
    assert_eq!(
        run_status(fx, number).await,
        Some(AgentRunStatus::Completed)
    );
}

/// What a test changes on the way between the task and its run.
enum Change {
    /// Every answer to the ask is rewritten before the task reads it.
    Receipt(fn(&mut AgentRunCancelReceipt)),
    /// Every top-up request is refused before it reaches the task, so the
    /// goal never hears that its budget ran out.
    RefuseTopUps,
    /// No settlement reaches the task, so an ended run keeps its budget.
    HoldSettlements,
    /// The ask reaches another run store, where the run has no record.
    AskTo(Arc<dyn AgentExchangeTransport>),
}

/// One of the fixture's routes, with one [`Change`].
struct ChangedRoute {
    inner: Arc<dyn AgentExchangeTransport>,
    change: Change,
}

impl AgentExchangeTransport for ChangedRoute {
    fn deliver<'a>(
        &'a self,
        envelope: &'a AgentExchangeEnvelope,
    ) -> AgentExchangeDeliveryFuture<'a> {
        Box::pin(async move {
            match &self.change {
                Change::Receipt(rewrite) if envelope.kind() == AgentExchangeKind::RunCancel => {
                    let reply = self.inner.deliver(envelope).await?;
                    let mut receipt: AgentRunCancelReceipt = reply
                        .result()
                        .payload()
                        .decode(AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE)
                        .expect("the receipt decodes");
                    rewrite(&mut receipt);
                    let payload = AgentExchangePayload::encode(
                        AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
                        &receipt,
                    )
                    .expect("the receipt encodes");
                    Ok(AgentExchangeReply::applied(
                        envelope,
                        AgentExchangeResult::accepted(payload),
                        reply.replied_at(),
                    ))
                }
                Change::RefuseTopUps if envelope.kind() == AgentExchangeKind::BudgetAllocation => {
                    Ok(AgentExchangeReply::applied(
                        envelope,
                        AgentExchangeResult::rejected(
                            "task-state-too-large",
                            "the task could not record the grant",
                            AgentExchangePayload::empty(AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE),
                        ),
                        envelope.created_at(),
                    ))
                }
                Change::HoldSettlements
                    if envelope.kind() == AgentExchangeKind::BudgetSettlement =>
                {
                    Err(AgentExchangeDeliveryError::new(
                        "held",
                        "the settlement is held back",
                    ))
                }
                Change::AskTo(elsewhere) if envelope.kind() == AgentExchangeKind::RunCancel => {
                    elsewhere.deliver(envelope).await
                }
                _ => self.inner.deliver(envelope).await,
            }
        })
    }
}

fn change(fx: &mut Fixture, change: Change) {
    let (class, inner): (_, Arc<dyn AgentExchangeTransport>) = match &change {
        Change::Receipt(_) | Change::AskTo(_) => {
            (AgentEntityClass::Run, Arc::new(fx.run_transport.clone()))
        }
        Change::RefuseTopUps | Change::HoldSettlements => {
            (AgentEntityClass::Task, Arc::new(fx.task_transport.clone()))
        }
    };
    fx.router = fx
        .router
        .clone()
        .with_route(class, Arc::new(ChangedRoute { inner, change }));
}

/// The answer an earlier build's run gives: it leaves out how it ended.
fn without_an_end(receipt: &mut AgentRunCancelReceipt) {
    assert!(receipt.end.is_some(), "there was a report to leave out");
    receipt.end = None;
}

#[tokio::test]
async fn a_zero_grant_top_up_parks_the_goal_and_a_topped_up_resume_reactivates_it() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        roomy_definition(),
        goal_spec_draft(exhausted_goal(AgentGoalExhaustionAction::Park), true),
    ))
    .await
    .expect("the creation applies");
    fx.pump()
        .await
        .expect("the run asks, is refused, and stops");

    // The run's half is unchanged: it stops with its original exhaustion.
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed);

    // What is new: the goal observed its own ceiling in the same transition
    // that answered the ask with nothing, and its policy parked it.
    let goal = goal_record(&fx).await;
    assert_eq!(goal.status(), AgentGoalStatus::Waiting);
    let Some(AgentGoalWaitReason::BudgetExhausted { exhaustion }) = goal.wait() else {
        panic!("expected a budget park, got {:?}", goal.wait());
    };
    assert_eq!(exhaustion.dimension, AgentBudgetDimension::LoopIterations);

    // A parked goal spends nothing: the task lets its ended run go, and no
    // second assignment generation is consumed by any number of settle
    // sweeps.
    end_the_run_on_its_budget(&fx, 1).await;
    settle_the_task(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.assignments, 1);
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert!(task.assignment.is_none(), "the ended run is let go");

    // A resume that widens nothing is refused with the exhaustion still in
    // force: resuming into the same wall would only re-park.
    let refusal = fx
        .apply_task_command(AgentTaskEntityCommand::ResumeGoal {
            operation_id: operation("resume-bare"),
            expected_status_revision: goal.status_revision(),
            top_up: None,
            provenance: Box::new(provenance(80)),
        })
        .await;
    assert_eq!(refused_code(refusal), "task-goal-resume-unrelieved");

    // The owner grants more; the widening stays under the definition ceiling,
    // the goal reactivates, and the next assignment commits with it.
    let resume = AgentTaskEntityCommand::ResumeGoal {
        operation_id: operation("resume"),
        expected_status_revision: goal.status_revision(),
        top_up: Some(Box::new(AgentBudgetAllocation {
            loop_iterations: Some(5),
            ..AgentBudgetAllocation::unbounded()
        })),
        provenance: Box::new(provenance(81)),
    };
    let outcome = applied(fx.apply_task_command(resume.clone()).await);
    assert_eq!(
        outcome.goal.expect("the goal outcome rides").status,
        AgentGoalStatus::Active
    );
    // The ended run was let go while the goal was parked (issue #254), so the
    // task is assignable and the resume's own transition assigns a new run.
    assert_eq!(outcome.status, AgentTaskStatus::Assigned);
    assert_eq!(
        stored_task(&fx)
            .await
            .assignment
            .expect("the new run is assigned")
            .generation,
        AgentAssignmentGeneration::new(2)
    );

    // Replaying the resume answers from the record and widens nothing twice.
    let reply = fx
        .apply_task_command(resume)
        .await
        .expect("the replay answers");
    assert!(matches!(reply, AgentTaskEntityReply::Duplicate { .. }));
    let state = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the state exists");
    let escrow = &state.task().expect("the task is created").escrow;
    assert_eq!(
        escrow.allocation().loop_iterations,
        Some(8),
        "one widening: three original plus the five granted, once"
    );
}

#[tokio::test]
async fn a_terminate_policy_fails_the_goal_and_the_root_task_together() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        roomy_definition(),
        goal_spec_draft(exhausted_goal(AgentGoalExhaustionAction::Terminate), true),
    ))
    .await
    .expect("the creation applies");
    fx.pump()
        .await
        .expect("the run asks, is refused, and stops");

    let goal = goal_record(&fx).await;
    assert_eq!(goal.status(), AgentGoalStatus::Failed);
    assert_eq!(
        goal.terminal().map(|decision| decision.reason.code()),
        Some("budget-exhausted")
    );

    let state = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the state exists");
    let task = state.task().expect("the task is created");
    assert_eq!(task.status, AgentTaskStatus::Failed);
    let Some(AgentTaskTerminalReason::GoalBudgetExhausted { exhaustion }) = &task.terminal_reason
    else {
        panic!(
            "expected the goal's exhaustion, got {:?}",
            task.terminal_reason
        );
    };
    assert_eq!(exhaustion.dimension, AgentBudgetDimension::LoopIterations);
}

#[tokio::test]
async fn an_escalate_policy_parks_with_the_escalation_on_record() {
    let fx = fixture();
    fx.instantiate_agent().await;
    let mut spec = exhausted_goal(AgentGoalExhaustionAction::Escalate);
    spec.escalation =
        Some(rakka_agent::AgentPolicyRef::new("page-the-owner").expect("the policy ref is valid"));
    fx.apply_task_command(goal_task_creation_command(
        roomy_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the creation applies");
    fx.pump()
        .await
        .expect("the run asks, is refused, and stops");

    // Escalation is the durable record plus the same park: goal-scope HITL
    // wiring is a later slice, and until then nothing pretends otherwise.
    let goal = goal_record(&fx).await;
    assert_eq!(goal.status(), AgentGoalStatus::Waiting);
    let Some(AgentGoalWaitReason::Escalated { exhaustion }) = goal.wait() else {
        panic!("expected an escalated park, got {:?}", goal.wait());
    };
    assert_eq!(exhaustion.dimension, AgentBudgetDimension::LoopIterations);
}

#[tokio::test]
async fn a_permanent_assignment_refusal_parks_a_continuous_goal_and_suspends_admission() {
    let fx = fixture();
    fx.instantiate_agent().await;
    // An agent-owned continuous root whose goal holds nothing in the loop
    // dimension: the very first assignment refusal is permanent — zero
    // headroom and no outstanding child whose return could restore any.
    let mut spec = goal_spec();
    spec.allocation = AgentBudgetAllocation {
        loop_iterations: Some(0),
        ..AgentBudgetAllocation::unbounded()
    };
    let creation = AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("operation id should be derivable"),
        creation: Box::new(AgentTaskCreation {
            definition: roomy_definition(),
            input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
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
    };
    let outcome = applied(fx.apply_task_command(creation).await);
    assert_eq!(
        outcome.goal.expect("the goal outcome rides").status,
        AgentGoalStatus::Waiting
    );

    // The park closed continuous admission in the same compare-and-set, so
    // triggers coalesce and nothing spends.
    let state = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the state exists");
    let task = state.task().expect("the task is created");
    let gate = task
        .wake_controller
        .as_ref()
        .expect("the controller exists")
        .lifecycle();
    assert_eq!(gate.status(), AgentGoalLifecycleStatus::Suspended);
    assert_eq!(gate.suspended_reason(), Some("budget-exhausted"));

    // The gate's own resume does not own a budget park.
    let refusal = fx
        .apply_task_command(AgentTaskEntityCommand::ResumeContinuousGoal {
            operation_id: operation("gate-resume"),
            expected_lifecycle_revision: gate.lifecycle_revision(),
            provenance: Box::new(provenance(90)),
        })
        .await;
    assert_eq!(refused_code(refusal), "task-goal-wait-owned-elsewhere");

    // One resume lifts both: the ledger widens, the goal reactivates, the
    // admission gate resumes, and the assignment commits with it.
    let goal = goal_record(&fx).await;
    let outcome = applied(
        fx.apply_task_command(AgentTaskEntityCommand::ResumeGoal {
            operation_id: operation("resume"),
            expected_status_revision: goal.status_revision(),
            top_up: Some(Box::new(AgentBudgetAllocation {
                loop_iterations: Some(2),
                ..AgentBudgetAllocation::unbounded()
            })),
            provenance: Box::new(provenance(91)),
        })
        .await,
    );
    assert_eq!(
        outcome.goal.expect("the goal outcome rides").status,
        AgentGoalStatus::Active
    );
    assert_eq!(outcome.status, AgentTaskStatus::Assigned);

    let state = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the state exists");
    let gate = state
        .task()
        .expect("the task is created")
        .wake_controller
        .as_ref()
        .expect("the controller exists")
        .lifecycle();
    assert_eq!(gate.status(), AgentGoalLifecycleStatus::Active);
}

// --- the task lets its ended run go (issue #254) ---------------------------

/// The goal's policy is to wait for a person, so the run that spent the budget
/// does not end its task. The task lets the run go and waits, and the top-up
/// assigns a new one, which does the work.
#[tokio::test]
async fn a_parked_goal_is_released_and_a_top_up_starts_generation_2() {
    for action in [
        AgentGoalExhaustionAction::Park,
        AgentGoalExhaustionAction::Escalate,
    ] {
        let fx = fixture();
        create_goal_task(&fx, roomy_definition(), exhausted_goal(action)).await;
        park_the_goal(&fx, 1).await;
        settle_the_task(&fx).await;
        assert_let_go(&fx, 1, "budget-exhausted").await;

        let outcome = top_up(&fx, "resume", 5).await;
        assert_eq!(
            outcome.status,
            AgentTaskStatus::Assigned,
            "{action:?}: the top-up assigns the new run in its own transition"
        );
        let after_top_up = stored_task(&fx).await;
        let assignment = after_top_up.assignment.expect("the new run is assigned");
        assert_eq!(assignment.generation, generation(2));
        assert_eq!(&assignment.run, run_of(2).run());

        complete_with_run(&fx, 2).await;
        assert_eq!(asks(&fx, 2).await, (0, 0), "a completed run is not asked");
        assert_eq!(releases(&fx).await.len(), 1, "{action:?}: one release");
    }
}

/// Every run that spends what it was given is asked under its own id and let
/// go, and every top-up starts the next one. When the last assignment is
/// spent a top-up could start nothing, so the task ends with the last run.
#[tokio::test]
async fn each_top_up_starts_one_run_until_no_assignment_is_left() {
    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    assert_eq!(stored_task(&fx).await.definition.limits.max_assignments, 3);

    for (number, iterations) in [(1, 5), (2, 2)] {
        park_the_goal(&fx, number).await;
        settle_the_task(&fx).await;
        assert_let_go(&fx, number, "budget-exhausted").await;
        top_up(&fx, &format!("resume-{number}"), iterations).await;
    }
    park_the_goal(&fx, 3).await;
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 3, "budget-exhausted").await;
    for number in 1..=3 {
        assert_eq!(
            asks(&fx, number).await,
            (0, 1),
            "run {number} is asked once"
        );
    }
    assert_eq!(
        releases(&fx).await.len(),
        2,
        "the last run ended its task instead"
    );
}

/// A top-up could start nothing, so the goal does not wait for one.
#[tokio::test]
async fn a_parked_goal_with_no_assignment_left_ends() {
    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition().with_limits(AgentTaskLimits::new().with_max_assignments(1)),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;
    assert!(releases(&fx).await.is_empty());
}

/// How far the task has got with its ended run when the top-up lands.
#[derive(Debug, Clone, Copy)]
enum TopUpFinds {
    /// The run ended and still holds its budget, so nobody was asked.
    BudgetHeld,
    /// The ask is out. The command's own settle pass brings the answer.
    AskOut,
    /// The answer is on record and the write that acts on it was lost.
    Answered,
}

/// The goal is active again when the answer is read, so nothing on it says it
/// waits for budget. The resume on its record says the person asked for more
/// work, and the task starts it.
#[tokio::test]
async fn a_top_up_that_lands_before_the_answer_starts_generation_2() {
    use AgentGoalExhaustionAction::{Escalate, Park};
    for (found, action) in [
        (TopUpFinds::BudgetHeld, Park),
        (TopUpFinds::AskOut, Park),
        (TopUpFinds::Answered, Park),
        (TopUpFinds::Answered, Escalate),
    ] {
        let mut fx = fixture();
        let unchanged = fx.router.clone();
        create_goal_task(&fx, roomy_definition(), exhausted_goal(action)).await;
        match found {
            TopUpFinds::BudgetHeld => {
                change(&mut fx, Change::HoldSettlements);
                fx.pump().await.expect("the run asks, and stops");
                assert_eq!(run_status(&fx, 1).await, Some(AgentRunStatus::Failed));
                assert_eq!(
                    goal_record(&fx).await.wait().map(AgentGoalWaitReason::code),
                    Some("budget-exhausted")
                );
                assert_eq!(fx.task_snapshot().await.outstanding_escrow, 1);
                assert_eq!(asks(&fx, 1).await, (0, 0), "nobody was asked");
            }
            TopUpFinds::AskOut => park_the_goal(&fx, 1).await,
            TopUpFinds::Answered => {
                park_the_goal(&fx, 1).await;
                answer_without_acting(&fx, 1).await;
            }
        }
        let outcome = top_up(&fx, "resume", 5).await;
        assert_eq!(
            outcome.status,
            AgentTaskStatus::InProgress,
            "{found:?}: the top-up found the task still on its ended run"
        );
        if matches!(found, TopUpFinds::BudgetHeld) {
            fx.router = unchanged;
            assert_eq!(
                end_the_run_on_its_budget(&fx, 1).await,
                AgentBudgetDimension::LoopIterations
            );
        }
        settle_the_task(&fx).await;

        let task = stored_task(&fx).await;
        assert_eq!(
            task.status,
            AgentTaskStatus::InProgress,
            "{found:?}: {:?}",
            task.terminal_reason
        );
        assert_eq!(
            task.assignment.map(|assignment| assignment.generation),
            Some(generation(2)),
            "{found:?}"
        );
        assert_eq!(task.assignments, 2, "{found:?}");
        assert_eq!(
            releases(&fx).await,
            vec![(
                AgentTaskStatus::Created,
                run_of(1),
                "budget-exhausted".to_string()
            )],
            "{found:?}"
        );
        complete_with_run(&fx, 2).await;
    }
}

/// A run replica that predates the report leaves out how its run ended. The
/// goal is parked, and that alone is reason to keep its task open.
#[tokio::test]
async fn a_parked_goal_survives_an_answer_without_an_end() {
    let mut fx = fixture();
    change(&mut fx, Change::Receipt(without_an_end));
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    assert_let_go(&fx, 1, AGENT_RUN_END_UNREPORTED_CODE).await;

    top_up(&fx, "resume", 5).await;
    assert_eq!(
        stored_task(&fx)
            .await
            .assignment
            .map(|assignment| assignment.generation),
        Some(generation(2))
    );
}

/// Once the goal is active again, only the run's own report says that its
/// budget ran out. An answer without one ends the task.
#[tokio::test]
async fn a_topped_up_goal_ends_on_an_answer_without_an_end() {
    let mut fx = fixture();
    change(&mut fx, Change::Receipt(without_an_end));
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    park_the_goal(&fx, 1).await;
    top_up(&fx, "resume", 5).await;
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 1, AGENT_RUN_END_UNREPORTED_CODE).await;
}

/// More budget does not help a run that failed for another reason, whether
/// the goal is still parked or was topped up already.
#[tokio::test]
async fn a_run_that_failed_for_another_reason_ends_its_task() {
    for topped_up in [false, true] {
        let mut fx = fixture();
        change(
            &mut fx,
            Change::Receipt(|receipt| {
                let end = receipt.end.as_mut().expect("the run reports its end");
                end.code = "effect-failed".to_string();
            }),
        );
        create_goal_task(
            &fx,
            roomy_definition(),
            exhausted_goal(AgentGoalExhaustionAction::Park),
        )
        .await;
        park_the_goal(&fx, 1).await;
        if topped_up {
            top_up(&fx, "resume", 5).await;
        }
        settle_the_task(&fx).await;
        assert_ended_with_its_run(&fx, 1, "effect-failed").await;
    }
}

/// The run's record is gone, so its address refuses the ask. Nothing says the
/// run ended on its budget, and nothing ever will, so the task ends even while
/// its goal is parked.
#[tokio::test]
async fn a_refused_ask_ends_the_task_of_a_parked_goal() {
    for topped_up in [false, true] {
        let mut fx = fixture();
        let elsewhere = InProcessRunEntityTransport::new(
            RunStore::new(),
            InMemoryAgentRunEffectSink::new(),
            fx.router.clone(),
            fx.clock.clone(),
        );
        change(&mut fx, Change::AskTo(Arc::new(elsewhere.clone())));
        create_goal_task(
            &fx,
            roomy_definition(),
            exhausted_goal(AgentGoalExhaustionAction::Park),
        )
        .await;
        park_the_goal(&fx, 1).await;
        if topped_up {
            top_up(&fx, "resume", 5).await;
        }
        settle_the_task(&fx).await;
        assert_eq!(elsewhere.acceptances(), 1, "the empty store was asked");
        assert_ended_with_its_run(&fx, 1, "run-cancel-unassigned").await;
    }
}

/// A run somebody cancelled cancels its task, whatever its goal waits for.
#[tokio::test]
async fn a_cancelled_run_cancels_the_task_of_a_parked_goal() {
    let mut fx = fixture();
    change(
        &mut fx,
        Change::Receipt(|receipt| receipt.status = AgentRunStatus::Cancelled),
    );
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(goal_of(&task).status(), AgentGoalStatus::Cancelled);
    assert!(releases(&fx).await.is_empty());
}

/// Elapsed time is not a quantity anybody can grant, so a run that passed its
/// deadline ends its task under a policy that parks. That is as true of a run
/// a top-up started, whose goal a person did resume.
#[tokio::test]
async fn a_wall_clock_end_does_not_wait() {
    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition().with_budgets(AgentBudgetCeilings {
            max_wall_clock_millis: Some(0),
            ..AgentBudgetCeilings::unbounded()
        }),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::WallClock
    );
    assert_eq!(goal_record(&fx).await.status(), AgentGoalStatus::Active);
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;

    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition().with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(10),
            max_wall_clock_millis: Some(100_000),
            ..AgentBudgetCeilings::unbounded()
        }),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    top_up(&fx, "resume", 5).await;
    settle_the_task(&fx).await;
    assert!(
        run_status(&fx, 2)
            .await
            .is_some_and(|status| !status.is_terminal()),
        "the new run is at work"
    );
    fx.clock.fetch_add(200_000, Ordering::SeqCst);
    assert_eq!(
        end_the_run_on_its_budget(&fx, 2).await,
        AgentBudgetDimension::WallClock
    );
    assert_eq!(goal_record(&fx).await.status(), AgentGoalStatus::Active);
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 2, "budget-exhausted").await;
}

/// A person activated the goal and nobody ever resumed it. The run's top-up
/// request is refused, not granted nothing, so the goal never parks. A new run
/// would be one nobody asked for.
#[tokio::test]
async fn a_budget_end_on_a_goal_only_ever_activated_ends_it() {
    let mut fx = fixture();
    change(&mut fx, Change::RefuseTopUps);
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        roomy_definition(),
        goal_spec_draft(exhausted_goal(AgentGoalExhaustionAction::Park), false),
    ))
    .await
    .expect("the creation applies");
    assert_eq!(goal_record(&fx).await.status(), AgentGoalStatus::Proposed);
    applied(
        fx.apply_task_command(AgentTaskEntityCommand::ActivateGoal {
            operation_id: operation("activate"),
            expected_status_revision: AgentRevisionNumber::INITIAL,
            provenance: Box::new(provenance(10)),
        })
        .await,
    );

    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::LoopIterations
    );
    let goal = goal_record(&fx).await;
    assert_eq!(goal.status(), AgentGoalStatus::Active, "it never parked");
    assert!(goal.changed_by().is_some(), "a person activated it");
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;
}

/// The goal parked on its iterations and a person resumed it. The next run
/// spends its model calls, which the policy says to stop for, and the task
/// refuses the top-up that would have stopped it. The policy for what was
/// spent decides, not the resume.
#[tokio::test]
async fn a_resumed_goal_does_not_wait_for_what_its_policy_terminates_on() {
    let mut fx = fixture();
    let mut spec = exhausted_goal(AgentGoalExhaustionAction::Park);
    spec.allocation.model_calls = Some(4);
    spec.exhaustion.overrides.insert(
        AgentBudgetDimension::ModelCalls,
        AgentGoalExhaustionAction::Terminate,
    );
    create_goal_task(&fx, roomy_definition(), spec).await;
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    assert_let_go(&fx, 1, "budget-exhausted").await;
    top_up(&fx, "resume", 5).await;

    change(&mut fx, Change::RefuseTopUps);
    assert_eq!(
        end_the_run_on_its_budget(&fx, 2).await,
        AgentBudgetDimension::ModelCalls
    );
    assert_eq!(goal_record(&fx).await.status(), AgentGoalStatus::Active);
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 2, "budget-exhausted").await;
}

/// A goal that is decided needs no more work. A person resumed it and then
/// recorded it satisfied, so its record names a person and a late revision;
/// but letting the run go would leave the task waiting for an assignment that
/// a decided goal never permits.
#[tokio::test]
async fn a_goal_satisfied_after_a_top_up_does_not_wait() {
    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    top_up(&fx, "resume", 5).await;
    let goal = goal_record(&fx).await;
    applied(
        fx.apply_task_command(AgentTaskEntityCommand::RecordGoalDecision {
            operation_id: operation("satisfied"),
            decision: Box::new(AgentGoalDecision {
                reason: AgentGoalTerminalReason::CriteriaSatisfied,
                evaluation: Some(Box::new(goal_evaluation())),
                provenance: Some(Box::new(provenance(90))),
                expected_status_revision: goal.status_revision(),
            }),
        })
        .await,
    );

    end_the_run_on_its_budget(&fx, 2).await;
    let goal = goal_record(&fx).await;
    assert_eq!(goal.status(), AgentGoalStatus::Satisfied);
    assert!(goal.changed_by().is_some(), "a person decided it");
    settle_the_task(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(
        task.terminal_reason.as_ref().map(|reason| reason.code()),
        Some("run-failed")
    );
    assert_eq!(
        goal_of(&task).status(),
        AgentGoalStatus::Satisfied,
        "the goal's own decision stands"
    );
}

/// A dependency was declared while the run was working, so the task the run
/// leaves behind is blocked. The top-up makes the goal active and assigns
/// nothing; the dependency's completion does.
#[tokio::test]
async fn a_release_with_an_open_dependency_is_blocked() {
    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    let upstream = AgentTaskId::new("upstream").expect("the task id is valid");
    applied(
        fx.apply_task_command(AgentTaskEntityCommand::DeclareDependency {
            operation_id: operation("declare"),
            declaration: Box::new(AgentTaskDependencyDeclaration::new(upstream.clone())),
        })
        .await,
    );
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;

    let parked = stored_task(&fx).await;
    assert_eq!(parked.status, AgentTaskStatus::Blocked);
    assert!(parked.assignment.is_none(), "the ended run is let go");
    assert_eq!(
        releases(&fx).await,
        vec![(
            AgentTaskStatus::Blocked,
            run_of(1),
            "budget-exhausted".to_string()
        )]
    );

    let outcome = top_up(&fx, "resume", 5).await;
    assert_eq!(outcome.status, AgentTaskStatus::Blocked);
    settle_the_task(&fx).await;
    assert_eq!(stored_task(&fx).await.assignments, 1);

    let outcome = applied(
        fx.apply_task_command(AgentTaskEntityCommand::RecordDependencyOutcome {
            operation_id: operation("resolve"),
            dependency: upstream,
            outcome: AgentTaskDependencyOutcome::Completed,
        })
        .await,
    );
    assert_eq!(outcome.status, AgentTaskStatus::Assigned);
    assert_eq!(
        stored_task(&fx)
            .await
            .assignment
            .map(|assignment| assignment.generation),
        Some(generation(2))
    );
}

/// The owner decides a waiting goal instead of topping it up. Its run is
/// gone, and a decided goal gets no new one, so nothing but the decision is
/// left to end the task. It ends cancelled, whichever way the goal went.
#[tokio::test]
async fn a_goal_decided_after_its_run_was_let_go_ends_its_task() {
    for reason in [
        AgentGoalTerminalReason::CriteriaNotMet,
        AgentGoalTerminalReason::CriteriaSatisfied,
    ] {
        let fx = fixture();
        create_goal_task(
            &fx,
            roomy_definition(),
            exhausted_goal(AgentGoalExhaustionAction::Park),
        )
        .await;
        park_the_goal(&fx, 1).await;
        settle_the_task(&fx).await;
        assert_let_go(&fx, 1, "budget-exhausted").await;

        decide_the_goal(&fx, reason.clone()).await;
        settle_the_task(&fx).await;
        assert_ended_with_its_goal(&fx, 1, reason).await;
    }
}

/// The same decision one step earlier: the run has answered, and the task has
/// not acted on it. The task still holds the run, so it ends for the run's
/// reason, not for the goal's.
#[tokio::test]
async fn a_goal_decided_before_its_run_was_let_go_leaves_the_task_to_its_run() {
    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    park_the_goal(&fx, 1).await;
    answer_without_acting(&fx, 1).await;

    decide_the_goal(&fx, AgentGoalTerminalReason::CriteriaNotMet).await;
    settle_the_task(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::RunFailed {
            agent: agent_id(),
            run: run_of(1).run().clone(),
            code: "budget-exhausted".to_string(),
            cause: None,
            reason: None,
        })
    );
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);
    assert!(releases(&fx).await.is_empty(), "the run was never let go");
    assert_eq!(goal_of(&task).status(), AgentGoalStatus::Unsatisfied);
}

/// A released task that a dependency blocks ends with its goal too. The
/// dependency is not waited for: it would start nothing.
#[tokio::test]
async fn a_decided_goal_ends_a_released_task_that_is_blocked() {
    let fx = fixture();
    create_goal_task(
        &fx,
        roomy_definition(),
        exhausted_goal(AgentGoalExhaustionAction::Park),
    )
    .await;
    applied(
        fx.apply_task_command(AgentTaskEntityCommand::DeclareDependency {
            operation_id: operation("declare"),
            declaration: Box::new(AgentTaskDependencyDeclaration::new(
                AgentTaskId::new("upstream").expect("the task id is valid"),
            )),
        })
        .await,
    );
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    let parked = stored_task(&fx).await;
    assert_eq!(parked.status, AgentTaskStatus::Blocked);
    assert!(parked.assignment.is_none(), "the ended run is let go");

    decide_the_goal(&fx, AgentGoalTerminalReason::CriteriaNotMet).await;
    settle_the_task(&fx).await;
    assert_ended_with_its_goal(&fx, 1, AgentGoalTerminalReason::CriteriaNotMet).await;
}

/// The run delegated part of its work and then spent its budget. The child
/// works on under its own task's budget: neither letting the run go nor the
/// run the top-up starts cancels it.
#[tokio::test]
async fn children_the_old_run_left_open_are_not_cancelled() {
    let fx = Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(calling(
                DELEGATION_TOOL,
                json!({ "skill": SKILL, "input": { "text": "hello" } }),
            ))
            .with_a2a_send_executor(SkillNamedExecutor::new()),
    )
    .with_delegation(delegation_config());
    let mut spec = exhausted_goal(AgentGoalExhaustionAction::Park);
    spec.allowed_skills = [skill_id()].into_iter().collect();
    create_goal_task(&fx, roomy_definition(), spec).await;
    let mut children = Vec::new();
    for _round in 0..8 {
        drive_run(&fx, 1).await;
        children = committed_children(&fx).await;
        if !children.is_empty() {
            break;
        }
    }
    let [(delegation, child)] = children.as_slice() else {
        panic!("the run delegated once, got {children:?}");
    };
    assert!(!run_status(&fx, 1)
        .await
        .expect("the run exists")
        .is_terminal());
    create_real_child(&fx, delegation, child, SKILL).await;
    let child_scope =
        rakka_agent::AgentTaskScope::new(tenant(), child.clone()).expect("the scope is valid");

    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    assert_let_go(&fx, 1, "budget-exhausted").await;
    top_up(&fx, "resume", 5).await;
    complete_with_run(&fx, 2).await;
    for _pass in 0..3 {
        drive_run(&fx, 1).await;
    }

    // The old run owes its child no cancel, and the child never got one.
    let old = load_agent_run_state(&fx.runs, &run_of(1), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists");
    let cell = old
        .loop_state()
        .expect("the loop exists")
        .delegation(delegation)
        .expect("the delegation is on record");
    assert!(cell.cancel.is_none(), "{:?}", cell.cancel);
    assert!(cell.result.is_none(), "the child has not reported");
    let journal = serde_json::to_value(&old).expect("the state encodes")["journal"].to_string();
    assert!(
        journal.contains("\"budget-return\"") && !journal.contains("\"delegation-cancel\""),
        "the journal names the kinds it holds, and a cancel is not one: {journal}"
    );
    let child = load_agent_task_state(&fx.tasks, &child_scope, &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the child exists")
        .task()
        .expect("the child is created")
        .clone();
    assert_eq!(child.status, AgentTaskStatus::WaitingForInput);
    assert!(child.cancellation.is_none());
}
