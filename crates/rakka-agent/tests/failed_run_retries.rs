//! A task that opted in starts another run when one fails (issue #254).
//!
//! A retry repeats work with nobody watching, so the task starts one only when
//! everything allows it: the run's own report says its work can be done again,
//! a retry and an assignment are left, the ledger can pay for another run, and
//! the goal the task holds still wants work. A missing fact means no.
//!
//! Every test opts in unless it says otherwise, and drives real task and run
//! entities over durable stores. A test of a refusal reads back from the
//! stored records what stood in the way, and asserts that it is exactly the
//! one thing the test is named for: see [`Barrier`]. A cancelled run is turned
//! away by its status before any of those is looked at, so its test finds none.

mod common;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use common::ended_run::*;
use common::*;
use rakka_agent::testkit::{
    sweep_crash_points, DeterministicModelAdapter, InProcessRunEntityTransport, ScriptedDispatcher,
};
use rakka_agent::{
    load_agent_run_state, load_agent_task_state, run_id_for_assignment, wake_admission_command,
    AgentApprovalDecision, AgentAssignmentStatus, AgentBudgetAllocation, AgentBudgetCeilings,
    AgentBudgetDimension, AgentCheckpointDecision, AgentEffectPolicies, AgentEffectSpec,
    AgentEpochSpec, AgentExchangeKind, AgentExchangeResult, AgentExchangeTransport,
    AgentFailureReason, AgentGoalDecision, AgentGoalStatus, AgentGoalTerminalReason,
    AgentModelTurn, AgentModelUsage, AgentOperationId, AgentOperationKind, AgentRunCancelReceipt,
    AgentRunEffect, AgentRunEffectOutcome, AgentRunEndReport, AgentRunEntityCommand, AgentRunScope,
    AgentRunStatus, AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskDefinition,
    AgentTaskEntityCommand, AgentTaskHistoryKind, AgentTaskLimits, AgentTaskScope, AgentTaskStatus,
    AgentTaskTerminalReason, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    AgentWakeControllerState, InMemoryAgentRunEffectSink, ScheduleRevision,
    AGENT_RUN_CANCELLED_REASON, AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
    AGENT_RUN_END_UNREPORTED_CODE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::PrincipalRef;
use rakka_persistence::{DurableStateStore, Revision};
use serde_json::json;

const TOOL: &str = "lookup";

// --- the world -------------------------------------------------------------

fn call() -> AgentModelTurn {
    calling(TOOL, json!({ "n": 1 }))
}

/// A world whose one tool is declared `spec` and is down.
fn world(dispatcher: ScriptedDispatcher, spec: AgentEffectSpec) -> Fixture {
    Fixture::with_sink(
        dispatcher.with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
        InMemoryAgentRunEffectSink::new(),
        AgentEffectPolicies::new()
            .with_tool_spec(AgentToolId::new(TOOL).expect("the tool id is valid"), spec)
            .expect("the tool spec is valid"),
        Arc::new(AtomicU64::new(1)),
    )
}

/// A world in which every run calls the tool first, however many there are.
fn every_run_fails(spec: AgentEffectSpec) -> Fixture {
    world(
        ScriptedDispatcher::with_adapter(DeterministicModelAdapter::new().with_turn_for(1, call())),
        spec,
    )
}

/// A world in which the first run calls a read-only tool, and the next one
/// proposes its result without it.
fn the_first_run_fails() -> Fixture {
    world(
        ScriptedDispatcher::new()
            .with_turn(call())
            .with_turn(proposing_turn()),
        AgentEffectSpec::read_only(),
    )
}

/// The fixture definition, opted in to `retries`, with `assignments` in all.
fn opted_in(retries: u32, assignments: u32) -> AgentTaskDefinition {
    task_definition().with_limits(
        AgentTaskLimits::new()
            .with_max_assignments(assignments)
            .with_max_run_retries(retries),
    )
}

async fn start(fx: &Fixture, definition: AgentTaskDefinition) {
    fx.instantiate_agent().await;
    fx.create_task_with(definition).await;
}

/// [`start`], and the task holds an active goal.
async fn start_with_goal(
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
    .expect("the goal task is created");
}

// --- driving ---------------------------------------------------------------

/// Settles `run` and answers the calls it sent. Does nothing for a run that
/// was never assigned.
async fn drive_run(fx: &Fixture, run: &AgentRunScope) -> Result<(), String> {
    if run_status(fx, run).await.is_none() {
        return Ok(());
    }
    let mut entity = fx.run_at(run);
    let code = |error: rakka_agent::AgentRunError| error.code().to_string();
    entity.recover(fx.now()).await.map_err(code)?;
    entity
        .settle_side_effects(&fx.router, fx.now())
        .await
        .map_err(code)?;
    fx.dispatcher
        .drive(&mut entity, &fx.router, fx.now())
        .await
        .map_err(code)?;
    Ok(())
}

/// Settles the task and drives each of `runs`, until a whole round writes
/// nothing to any of their records.
async fn try_drive_to_rest(fx: &Fixture, runs: &[AgentRunScope]) -> Result<(), String> {
    for _round in 0..64 {
        let before = revisions(fx, runs).await;
        fx.settle_task_at(&task_scope()).await?;
        for run in runs {
            drive_run(fx, run).await?;
        }
        if revisions(fx, runs).await == before {
            return Ok(());
        }
    }
    Err("the task and its runs did not come to rest".to_string())
}

async fn revisions(fx: &Fixture, runs: &[AgentRunScope]) -> Vec<Option<Revision>> {
    let mut revisions = vec![task_revision(fx).await];
    for run in runs {
        let record = fx.runs.load(&run.persistence_id()).await;
        revisions.push(
            record
                .expect("the store loads")
                .map(|stored| stored.revision),
        );
    }
    revisions
}

/// Every run the fixture agent can get for the task in these tests.
fn runs() -> Vec<AgentRunScope> {
    (1..=5).map(run_of).collect()
}

async fn drive_to_rest(fx: &Fixture) {
    try_drive_to_rest(fx, &runs())
        .await
        .expect("the task and its runs come to rest");
}

/// Drives run `number` until it has ended and returned its budget, with no
/// settle pass of the task after that. The task still holds the run, and has
/// not read how it ended.
async fn end_run(fx: &Fixture, number: u64) {
    let run = run_of(number);
    for _round in 0..32 {
        let ended = run_status(fx, &run)
            .await
            .is_some_and(AgentRunStatus::is_terminal);
        if ended && fx.task_snapshot().await.outstanding_escrow == 0 {
            break;
        }
        if !ended {
            fx.settle_task_at(&task_scope())
                .await
                .expect("the task settles");
        }
        drive_run(fx, &run).await.expect("the run is driven");
    }
    let task = stored_task(fx).await;
    assert_eq!(task.escrow.outstanding().count(), 0, "its budget came back");
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert_eq!(held(&task), Some((number, AgentAssignmentStatus::Accepted)));
    assert_eq!(asks(fx, number).await, (1, 0), "the ask is out, unanswered");
}

/// The tool calls the first run holds.
async fn tool_calls_of_the_first_run(fx: &Fixture) -> Vec<AgentRunEffect> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.state()
        .expect("the state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .filter(|effect| effect.request.tool_call().is_some())
        .cloned()
        .collect()
}

/// Records `outcome` as the result of `call` on the first run.
async fn land(fx: &Fixture, call: &AgentRunEffect, outcome: AgentRunEffectOutcome) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: call
                .result_operation_id(&run_of(1))
                .expect("the operation id derives"),
            effect_id: call.effect_id.clone(),
            generation: call.generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(outcome),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the result records");
}

/// The generation and the status of the assignment the task holds.
fn held(task: &AgentTask) -> Option<(u64, AgentAssignmentStatus)> {
    task.assignment
        .as_ref()
        .map(|assignment| (assignment.generation.get(), assignment.status))
}

// --- what stood in the way -------------------------------------------------

/// One thing that forbids a retry.
#[derive(Debug, PartialEq, Eq)]
enum Barrier {
    /// The run did not say how it ended.
    NoReport,
    /// The run said that its work must not be repeated by itself.
    NotRepeatable,
    /// Every retry the definition allows was used, or it allows none.
    RetriesSpent,
    /// Every assignment was used.
    AssignmentsSpent,
    /// The ledger can't pay for another run.
    BudgetSpent,
    /// The goal was decided before the run ended.
    GoalDecided,
}

/// How run `number` said it ended, in the answer the task holds.
async fn report(fx: &Fixture, number: u64) -> Option<AgentRunEndReport> {
    let state = stored_state(fx).await;
    let answers = asks_in(&state, "settled", generation(number));
    let [answer] = answers.as_slice() else {
        panic!("run {number} answered once, got {answers:?}");
    };
    let result: AgentExchangeResult =
        serde_json::from_value(answer["result"].clone()).expect("the result decodes");
    result
        .payload()
        .decode::<AgentRunCancelReceipt>(AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE)
        .ok()
        .and_then(|receipt| receipt.end)
}

/// Everything that stood in the way of a retry when run `number` ended, read
/// from the record of the task it ended.
async fn barriers(fx: &Fixture, number: u64) -> Vec<Barrier> {
    let task = stored_task(fx).await;
    let mut barriers = Vec::new();
    match report(fx, number).await {
        None => barriers.push(Barrier::NoReport),
        Some(end) if !end.repeatable => barriers.push(Barrier::NotRepeatable),
        Some(_) => {}
    }
    if task.run_retries >= task.definition.limits.max_run_retries {
        barriers.push(Barrier::RetriesSpent);
    }
    if task.assignments >= task.definition.limits.max_assignments {
        barriers.push(Barrier::AssignmentsSpent);
    }
    let wanted = task.definition.run_allocation_request();
    let affordable = wanted.narrowed_to(&task.escrow.available_allocation());
    if affordable.first_empty_for(&wanted).is_some() {
        barriers.push(Barrier::BudgetSpent);
    }
    let ended_with_the_task = AgentGoalTerminalReason::ExecutionFailed {
        code: "run-failed".to_string(),
    };
    if task
        .goal_state
        .as_deref()
        .and_then(|goal| goal.terminal())
        .is_some_and(|decision| decision.reason != ended_with_the_task)
    {
        barriers.push(Barrier::GoalDecided);
    }
    barriers
}

fn run_failed(
    run: &AgentRunScope,
    code: &str,
    cause: Option<&str>,
    reason: Option<AgentFailureReason>,
) -> Option<AgentTaskTerminalReason> {
    Some(AgentTaskTerminalReason::RunFailed {
        agent: run.agent().clone(),
        run: run.run().clone(),
        code: code.to_string(),
        cause: cause.map(ToString::to_string),
        reason,
    })
}

/// The task ended with its first run and started no other, for `reason`, and
/// `barrier` is the only thing that stood in the way of a retry.
async fn assert_not_retried(
    fx: &Fixture,
    barrier: Barrier,
    reason: Option<AgentTaskTerminalReason>,
) {
    drive_to_rest(fx).await;
    let task = stored_task(fx).await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(task.terminal_reason, reason);
    assert_eq!(task.assignments, 1, "no run was added");
    assert_eq!(task.run_retries, 0);
    assert!(releases(fx).await.is_empty(), "the run was not let go");
    assert_eq!(barriers(fx, 1).await, vec![barrier]);
}

// --- retried ---------------------------------------------------------------

/// The last run is the one the task names when it ends. Its ledger could pay
/// for more of them, and an assignment is left: only the limit stops it.
#[tokio::test]
async fn a_failed_run_is_retried_up_to_its_limit() {
    let fx = every_run_fails(AgentEffectSpec::read_only());
    start(
        &fx,
        opted_in(2, 4).with_budgets(AgentBudgetCeilings::unbounded()),
    )
    .await;
    drive_to_rest(&fx).await;

    let task = stored_task(&fx).await;
    assert_eq!(task.assignments, 3);
    assert_eq!(task.run_retries, 2);
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(
        task.terminal_reason,
        run_failed(&run_of(3), "effect-failed", Some("tool-unavailable"), None)
    );
    assert_eq!(barriers(&fx, 3).await, vec![Barrier::RetriesSpent]);
    assert_eq!(fx.dispatcher.tool_calls(), 3, "each run called the tool");
    assert_eq!(
        releases(&fx).await,
        [1, 2].map(|number| (
            AgentTaskStatus::Created,
            run_of(number),
            "effect-failed".to_string()
        )),
        "the first two runs were let go, and the last one ended the task"
    );
    for number in 1..=3 {
        assert_eq!(
            asks(&fx, number).await,
            (0, 1),
            "run {number} is asked once"
        );
    }
}

#[tokio::test]
async fn a_retry_that_succeeds_completes_the_task() {
    let fx = the_first_run_fails();
    start(&fx, opted_in(2, 4)).await;
    drive_to_rest(&fx).await;

    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!(
        task.accepted_result.expect("the result is accepted").run,
        Some(run_of(2).run().clone())
    );
    assert_eq!(task.assignments, 2);
    assert_eq!(task.run_retries, 1);
    assert_eq!(
        run_status(&fx, &run_of(1)).await,
        Some(AgentRunStatus::Failed)
    );
    assert_eq!(asks(&fx, 2).await, (0, 0), "a completed run is not asked");
}

/// The pass that lets the failed run go publishes the release. It starts no
/// new run: the next pass does.
#[tokio::test]
async fn the_pass_that_lets_a_failed_run_go_publishes_it() {
    let fx = the_first_run_fails();
    start(&fx, opted_in(2, 4)).await;
    end_run(&fx, 1).await;
    let progress = settle_and_publish(&fx).await;
    assert!(!progress.assigned, "the retry starts on the next pass");
    let task = stored_task(&fx).await;
    assert_eq!((task.assignments, task.run_retries), (1, 1));
    assert_eq!(
        releases(&fx).await,
        vec![(
            AgentTaskStatus::Created,
            run_of(1),
            "effect-failed".to_string()
        )]
    );
}

/// The retry waits as any assignment does. It was counted when the failed run
/// was let go, and starting it counts nothing more.
#[tokio::test]
async fn a_retry_waits_for_a_suspended_agent() {
    let fx = the_first_run_fails();
    start(&fx, opted_in(2, 4)).await;
    end_run(&fx, 1).await;
    fx.set_suspended(true, "suspend").await;
    drive_to_rest(&fx).await;

    let waiting = stored_task(&fx).await;
    assert_eq!(waiting.status, AgentTaskStatus::Created);
    assert!(waiting.awaits_assignment(), "the task is assignable");
    assert_eq!(waiting.assignee, Some(agent_id()));
    assert_eq!(waiting.assignments, 1, "nothing was assigned");
    assert_eq!(waiting.run_retries, 1);
    assert_eq!(
        waiting
            .last_refusal
            .expect("the assignment was refused")
            .reason
            .code(),
        "agent-not-active"
    );

    fx.set_suspended(false, "resume").await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert_eq!(
        held(&stored_task(&fx).await),
        Some((2, AgentAssignmentStatus::Accepted))
    );
    drive_to_rest(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!((task.assignments, task.run_retries), (2, 1));
}

/// The target of an accepted handoff owns the task. When its run fails, the
/// retry is the target's, not the agent's that handed the task over.
#[tokio::test]
async fn a_retry_goes_to_the_agent_whose_run_failed() {
    let fx = world(
        ScriptedDispatcher::new()
            .with_turn(calling(
                HANDOFF_TOOL,
                json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
            ))
            .with_turn(call())
            .with_turn(proposing_turn()),
        AgentEffectSpec::read_only(),
    )
    .with_delegation(handoff_config());
    let _ = fx
        .dispatcher
        .clone()
        .with_a2a_handoff_executor(ApplyingHandoffExecutor::over(&fx));
    fx.instantiate_agent_at(handoff_target_scope()).await;
    // A bounded allocation for each run, so the task can pay for the target's
    // while the source's is still open.
    let mut per_run = AgentBudgetAllocation::unbounded();
    per_run.set(AgentBudgetDimension::LoopIterations, Some(3));
    start_with_goal(
        &fx,
        opted_in(1, 4)
            .with_budgets(AgentBudgetCeilings {
                max_loop_iterations: Some(12),
                ..AgentBudgetCeilings::unbounded()
            })
            .with_run_allocation(per_run),
        goal_spec_with_handoff(),
    )
    .await;

    let target = |number| {
        let run = run_id_for_assignment(task_scope().task(), generation(number))
            .expect("the run id derives");
        AgentRunScope::new(tenant(), handoff_target_id(), run).expect("the run scope is valid")
    };
    try_drive_to_rest(&fx, &[run_of(1), target(2), run_of(3), target(3)])
        .await
        .expect("the task and its runs come to rest");

    assert_eq!(
        run_status(&fx, &run_of(1)).await,
        Some(AgentRunStatus::HandedOff)
    );
    assert_eq!(
        run_status(&fx, &target(2)).await,
        Some(AgentRunStatus::Failed)
    );
    assert_eq!(
        releases(&fx).await,
        vec![(
            AgentTaskStatus::Created,
            target(2),
            "effect-failed".to_string()
        )]
    );
    assert_eq!(
        run_status(&fx, &target(3)).await,
        Some(AgentRunStatus::Completed)
    );
    assert_eq!(run_status(&fx, &run_of(3)).await, None);
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!(task.assignee, Some(handoff_target_id()));
    assert_eq!((task.assignments, task.run_retries), (3, 1));
}

/// A goal that waits for budget lets its run go too, but a person starts the
/// next one. That spends an assignment and no retry.
#[tokio::test]
async fn a_release_for_budget_is_not_a_retry() {
    let empty = || AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION);
    let fx = world(
        ScriptedDispatcher::new()
            .with_turn(empty())
            .with_turn(empty())
            .with_turn(empty())
            .with_turn(call())
            .with_turn(proposing_turn()),
        AgentEffectSpec::read_only(),
    );
    let mut spec = goal_spec();
    spec.allocation.loop_iterations = Some(3);
    start_with_goal(
        &fx,
        opted_in(1, 3).with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(10),
            ..AgentBudgetCeilings::unbounded()
        }),
        spec,
    )
    .await;
    drive_to_rest(&fx).await;
    let parked = stored_task(&fx).await;
    assert_eq!(parked.status, AgentTaskStatus::Created);
    assert_eq!((parked.assignments, parked.run_retries), (1, 0));
    let goal = parked.goal_state.expect("the goal is on record");
    assert_eq!(goal.status(), AgentGoalStatus::Waiting);

    fx.apply_task_command(AgentTaskEntityCommand::ResumeGoal {
        operation_id: operation("top-up"),
        expected_status_revision: goal.status_revision(),
        top_up: Some(Box::new(AgentBudgetAllocation {
            loop_iterations: Some(5),
            ..AgentBudgetAllocation::unbounded()
        })),
        provenance: Box::new(provenance(81)),
    })
    .await
    .expect("the top-up applies");
    drive_to_rest(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!((task.assignments, task.run_retries), (3, 1));
    assert_eq!(
        releases(&fx).await,
        vec![
            (
                AgentTaskStatus::Created,
                run_of(1),
                "budget-exhausted".to_string()
            ),
            (
                AgentTaskStatus::Created,
                run_of(2),
                "effect-failed".to_string()
            ),
        ]
    );
}

fn operation(step: &str) -> AgentOperationId {
    AgentOperationId::new(AgentOperationKind::Command, [TENANT, TASK, step])
        .expect("the operation id derives")
}

/// The old run's last messages arrive again while the new one is at work.
/// Neither may touch the new run's budget or its assignment, whether the task
/// still remembers the messages or has long forgotten them.
#[tokio::test]
async fn a_late_settlement_from_the_old_run_moves_nothing() {
    let mut fx = the_first_run_fails();
    let copies = Arc::new(Mutex::new(Vec::new()));
    twist(&mut fx, Twist::KeepCopies(copies.clone()));
    start(&fx, opted_in(1, 3)).await;
    end_run(&fx, 1).await;
    for _pass in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    let working = stored_task(&fx).await;
    assert_eq!(held(&working), Some((2, AgentAssignmentStatus::Accepted)));
    assert_eq!(
        working.escrow.outstanding().count(),
        1,
        "run 2 holds its budget"
    );
    let late: Vec<_> = copies
        .lock()
        .expect("the copies are not poisoned")
        .iter()
        .filter(|message| {
            matches!(
                message.kind(),
                AgentExchangeKind::BudgetSettlement | AgentExchangeKind::BudgetReturn
            )
        })
        .cloned()
        .collect();
    assert_eq!(
        late.len(),
        2,
        "run 1 settled and returned, and run 2 neither"
    );

    for forgotten in [false, true] {
        if forgotten {
            forget_exchanges_in(&fx.tasks, &task_scope().persistence_id()).await;
        }
        for message in &late {
            let reply = fx
                .task_transport
                .deliver(message)
                .await
                .expect("the message is delivered");
            assert_eq!(
                reply.result().is_accepted(),
                !forgotten,
                "{} (forgotten: {forgotten}): answered from the journal, or \
                 refused by a ledger that no longer holds run 1",
                message.kind()
            );
            assert_eq!(
                stored_task(&fx).await,
                working,
                "{} (forgotten: {forgotten}) moved something",
                message.kind()
            );
        }
    }

    drive_to_rest(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!((task.assignments, task.run_retries), (2, 1));
    assert_eq!(task.escrow.outstanding().count(), 0);
}

// --- not retried -----------------------------------------------------------

#[tokio::test]
async fn retries_are_off_by_default() {
    let fx = every_run_fails(AgentEffectSpec::read_only());
    start(
        &fx,
        task_definition().with_limits(AgentTaskLimits::new().with_max_assignments(4)),
    )
    .await;
    assert_not_retried(
        &fx,
        Barrier::RetriesSpent,
        run_failed(&run_of(1), "effect-failed", Some("tool-unavailable"), None),
    )
    .await;
    assert_eq!(fx.dispatcher.tool_calls(), 1);
}

/// An idempotent call is keyed to its run, so a new run would make the target
/// do the work again.
#[tokio::test]
async fn an_unsafe_call_is_not_retried() {
    for spec in [
        AgentEffectSpec::idempotent(1).expect("the spec is valid"),
        AgentEffectSpec::non_idempotent(),
    ] {
        let fx = every_run_fails(spec);
        start(&fx, opted_in(1, 3)).await;
        assert_not_retried(
            &fx,
            Barrier::NotRepeatable,
            run_failed(&run_of(1), "effect-failed", Some("tool-unavailable"), None),
        )
        .await;
        assert_eq!(fx.dispatcher.tool_calls(), 1, "the call was made once");
    }
}

#[tokio::test]
async fn a_definitive_failure_is_not_retried() {
    let fx = every_run_fails(AgentEffectSpec::read_only());
    start(&fx, opted_in(1, 3)).await;

    // The model answers, and the host refuses the call it asked for.
    drive_run(&fx, &run_of(1)).await.expect("the run is driven");
    let decided = AgentFailureReason::definitive("egress-denied");
    let calls = tool_calls_of_the_first_run(&fx).await;
    assert_eq!(calls.len(), 1, "the tool call is held");
    land(
        &fx,
        &calls[0],
        AgentRunEffectOutcome::failed("egress-denied", "the host refused")
            .with_reason(Some(decided.clone())),
    )
    .await;

    assert_not_retried(
        &fx,
        Barrier::NotRepeatable,
        run_failed(
            &run_of(1),
            "effect-failed",
            Some("egress-denied"),
            Some(decided),
        ),
    )
    .await;
}

/// A run whose record is too full for its next call fails, and the same work
/// would fill a new run's record the same way (issue #266). Its one call is a
/// read that succeeded, so nothing else forbids the retry.
#[tokio::test]
async fn a_full_record_is_not_retried() {
    let fx = every_run_fails(AgentEffectSpec::read_only());
    start(&fx, opted_in(1, 2)).await;

    drive_run(&fx, &run_of(1)).await.expect("the run is driven");
    let calls = tool_calls_of_the_first_run(&fx).await;
    assert_eq!(calls.len(), 1, "the tool call is held");
    fill_to(&fx, OVER).await;
    land(
        &fx,
        &calls[0],
        AgentRunEffectOutcome::Tool {
            call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
            content: AgentTaskContent::inline(json!({ "found": true }))
                .expect("the content is inline-bounded"),
        },
    )
    .await;

    assert_not_retried(
        &fx,
        Barrier::NotRepeatable,
        run_failed(
            &run_scope(),
            "effect-failed",
            Some("run-state-too-large"),
            None,
        ),
    )
    .await;
}

#[tokio::test]
async fn a_denial_is_not_retried() {
    let fx = every_run_fails(AgentEffectSpec::read_only().with_checkpoint_required());
    start(&fx, opted_in(1, 3)).await;
    drive_to_rest(&fx).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let open = run
        .state()
        .expect("the state reads")
        .loop_state()
        .expect("the loop exists")
        .open_checkpoints()
        .to_vec();
    assert_eq!(open.len(), 1, "the call waits for a person");
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &agent_scope(),
                "denial",
            )
            .expect("the decision key derives"),
            checkpoint_id: open[0].checkpoint_id.clone(),
            resolver: PrincipalRef {
                principal_type: "user".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            decision: Box::new(AgentCheckpointDecision::Approval(
                AgentApprovalDecision::Deny {
                    reason: "no".to_string(),
                },
            )),
            telemetry: Default::default(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the denial applies");

    assert_not_retried(
        &fx,
        Barrier::NotRepeatable,
        run_failed(&run_of(1), "effect-failed", Some("checkpoint-denied"), None),
    )
    .await;
    assert_eq!(fx.dispatcher.tool_calls(), 0, "the call was never made");
}

/// The run passed its deadline before it called anything. Its ledger could pay
/// for another, but only a failed call is worth repeating.
#[tokio::test]
async fn a_spent_budget_is_not_retried() {
    let fx = every_run_fails(AgentEffectSpec::read_only());
    start(
        &fx,
        opted_in(1, 3).with_budgets(AgentBudgetCeilings {
            max_wall_clock_millis: Some(0),
            ..AgentBudgetCeilings::unbounded()
        }),
    )
    .await;
    assert_not_retried(
        &fx,
        Barrier::NotRepeatable,
        run_failed(&run_of(1), "budget-exhausted", None, None),
    )
    .await;
}

/// The run's own report would have allowed a retry. An older replica leaves it
/// out, or the answer can't be read, and the task does not guess.
#[tokio::test]
async fn an_unreported_end_is_not_retried() {
    for lost in [
        Twist::Receipt(Box::new(|receipt| {
            assert!(receipt.end.as_ref().is_some_and(|end| end.repeatable));
            without_an_end(receipt);
        })),
        Twist::EmptyReceipt,
    ] {
        let mut fx = every_run_fails(AgentEffectSpec::read_only());
        twist(&mut fx, lost);
        start(&fx, opted_in(1, 3)).await;
        assert_not_retried(
            &fx,
            Barrier::NoReport,
            run_failed(&run_of(1), AGENT_RUN_END_UNREPORTED_CODE, None, None),
        )
        .await;
    }
}

/// The run's record is gone, so nothing says what it did.
#[tokio::test]
async fn a_refused_ask_is_not_retried() {
    let mut fx = every_run_fails(AgentEffectSpec::read_only());
    let elsewhere = InProcessRunEntityTransport::new(
        RunStore::new(),
        InMemoryAgentRunEffectSink::new(),
        fx.router.clone(),
        fx.clock.clone(),
    );
    twist(&mut fx, Twist::AskTo(Arc::new(elsewhere)));
    start(&fx, opted_in(1, 3)).await;
    assert_not_retried(
        &fx,
        Barrier::NoReport,
        run_failed(&run_of(1), "run-cancel-unassigned", None, None),
    )
    .await;
}

/// A read-only call fails while another is still out, so the run winds down
/// and waits for it. A person cancels the run meanwhile. The run keeps the
/// failure as its reason, and that failure alone would be retried: the same
/// world without the cancel is. But a person stopped this work, so the task
/// does not start it again.
#[tokio::test]
async fn a_run_cancelled_while_it_fails_is_not_retried() {
    for cancelled in [true, false] {
        let fx = world(
            ScriptedDispatcher::new()
                .with_turn(
                    call().with_tool_call(
                        AgentToolCallRequest::new(
                            AgentToolCallId::new("second").expect("the call id is valid"),
                            AgentToolId::new(TOOL).expect("the tool id is valid"),
                            json!({ "n": 2 }),
                        )
                        .expect("the tool call is bounded"),
                    ),
                )
                .with_turn(proposing_turn()),
            AgentEffectSpec::read_only(),
        );
        start(&fx, opted_in(1, 3)).await;
        drive_run(&fx, &run_of(1)).await.expect("the run is driven");
        let calls = tool_calls_of_the_first_run(&fx).await;
        assert_eq!(calls.len(), 2, "both calls are out");
        let down = || AgentRunEffectOutcome::failed("tool-unavailable", "the tool is down");
        land(&fx, &calls[0], down()).await;
        let failing = fx.run_snapshot().await.expect("the run exists");
        assert_eq!(failing.status, AgentRunStatus::Cancelling);
        assert_eq!(failing.outstanding_effects, 1, "the second is still out");

        if cancelled {
            let mut run = fx.run();
            run.recover(fx.now()).await.expect("the run recovers");
            run.apply(
                AgentRunEntityCommand::Cancel {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::Cancellation,
                        [TENANT, AGENT, "1"],
                    )
                    .expect("the operation id derives"),
                    reason: "operator stopped the run".to_string(),
                },
                &fx.router,
                fx.now(),
            )
            .await
            .expect("the cancel is accepted");
        }
        land(&fx, &calls[1], down()).await;
        assert_eq!(
            run_status(&fx, &run_of(1)).await,
            Some(AgentRunStatus::Failed),
            "the run ends on its failure, cancelled or not"
        );

        if cancelled {
            assert_not_retried(
                &fx,
                Barrier::NotRepeatable,
                run_failed(&run_of(1), "effect-failed", Some("tool-unavailable"), None),
            )
            .await;
        } else {
            drive_to_rest(&fx).await;
            let task = stored_task(&fx).await;
            assert_eq!(task.status, AgentTaskStatus::Completed);
            assert_eq!((task.assignments, task.run_retries), (2, 1));
        }
    }
}

/// The task reads that a run was cancelled before it reads the run's report.
/// The answer here is made up to show that order: no real run answers that it
/// was cancelled and that its work can be repeated. What a real cancel does is
/// in [`a_run_cancelled_while_it_fails_is_not_retried`].
#[tokio::test]
async fn a_cancelled_run_is_not_retried() {
    let mut fx = every_run_fails(AgentEffectSpec::read_only());
    twist(
        &mut fx,
        Twist::Receipt(Box::new(|receipt| {
            assert!(receipt.end.as_ref().is_some_and(|end| end.repeatable));
            receipt.status = AgentRunStatus::Cancelled;
        })),
    );
    start(&fx, opted_in(1, 3)).await;
    drive_to_rest(&fx).await;
    assert!(barriers(&fx, 1).await.is_empty(), "nothing else forbids it");
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: AGENT_RUN_CANCELLED_REASON.to_string()
        })
    );
    assert_eq!((task.assignments, task.run_retries), (1, 0));
}

/// The first run refused its assignment, which spent one. The second fails
/// with a retry left and no assignment to start it with, so the task ends for
/// the run's reason and not because its assignments ran out.
#[tokio::test]
async fn a_task_with_no_assignment_left_is_not_retried() {
    let mut fx = every_run_fails(AgentEffectSpec::read_only());
    twist(&mut fx, Twist::RefuseAssignment(run_of(1)));
    start(&fx, opted_in(1, 2)).await;
    drive_to_rest(&fx).await;

    assert_eq!(barriers(&fx, 2).await, vec![Barrier::AssignmentsSpent]);
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(
        task.terminal_reason,
        run_failed(&run_of(2), "effect-failed", Some("tool-unavailable"), None)
    );
    assert_eq!((task.assignments, task.run_retries), (2, 0));
    assert_eq!(
        releases(&fx).await,
        vec![(
            AgentTaskStatus::Created,
            run_of(1),
            "run-generation-conflict".to_string()
        )],
        "only the run that refused was let go"
    );
}

/// Every run has returned its budget, so what the ledger can't pay for now it
/// never can. The task ends instead of waiting to be assigned.
#[tokio::test]
async fn a_retry_the_ledger_cannot_pay_for_ends_the_task() {
    let fx = every_run_fails(AgentEffectSpec::read_only());
    start(
        &fx,
        opted_in(1, 3).with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(3),
            max_model_calls: Some(1),
            ..AgentBudgetCeilings::unbounded()
        }),
    )
    .await;
    assert_not_retried(
        &fx,
        Barrier::BudgetSpent,
        run_failed(&run_of(1), "effect-failed", Some("tool-unavailable"), None),
    )
    .await;
    assert!(!stored_task(&fx).await.awaits_assignment());
}

/// A failed run's own turn counts against what the next one may spend (issue
/// #357). Each run here spends 3 and fails in that turn, under a cap of 5. The
/// second starts with the 2 that are left and passes the cap by its one turn,
/// and there is no third. Uncharged, every retry started with all 5.
#[tokio::test]
async fn a_failed_runs_unfinished_turn_counts_against_the_next() {
    let turn = call().with_usage(AgentModelUsage {
        input_tokens: 10,
        output_tokens: 5,
        cost_micros: 3,
        ..AgentModelUsage::default()
    });
    let fx = world(
        ScriptedDispatcher::with_adapter(DeterministicModelAdapter::new().with_turn_for(1, turn)),
        AgentEffectSpec::read_only(),
    );
    start(
        &fx,
        opted_in(3, 4).with_budgets(AgentBudgetCeilings {
            max_cost_micros: Some(5),
            ..AgentBudgetCeilings::unbounded()
        }),
    )
    .await;
    drive_to_rest(&fx).await;

    let mut held = Vec::new();
    for number in 1..=4 {
        let state = load_agent_run_state(&fx.runs, &run_of(number), &AgentSchemaPolicy::default())
            .await
            .expect("the run's record reads");
        if let Some(run) = state.as_ref().and_then(|state| state.run()) {
            held.push(run.loop_state.budget().allocation().cost_micros);
        }
    }
    assert_eq!(held, [Some(5), Some(2)], "what each run was given");
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(task.escrow.consumed().cost_micros, 6);
}

/// The owner decides the goal `CriteriaSatisfied` through the task.
async fn satisfy_the_goal(fx: &Fixture) {
    let goal = stored_task(fx).await.goal_state.expect("the goal exists");
    fx.apply_task_command(AgentTaskEntityCommand::RecordGoalDecision {
        operation_id: operation("satisfied"),
        decision: Box::new(AgentGoalDecision {
            reason: AgentGoalTerminalReason::CriteriaSatisfied,
            evaluation: Some(Box::new(goal_evaluation())),
            provenance: Some(Box::new(provenance(90))),
            expected_status_revision: goal.status_revision(),
        }),
    })
    .await
    .expect("the decision applies");
}

/// The goal is satisfied while the run is still at work, and then the run
/// fails. A decided goal gets no new run, so the task ends at once. The same
/// world with the goal left active is retried.
#[tokio::test]
async fn a_satisfied_goal_is_not_retried() {
    for satisfied in [true, false] {
        let fx = the_first_run_fails();
        start_with_goal(&fx, opted_in(1, 3), goal_spec()).await;
        drive_run(&fx, &run_of(1)).await.expect("the run is driven");
        assert!(run_status(&fx, &run_of(1))
            .await
            .is_some_and(|status| !status.is_terminal()));
        if satisfied {
            satisfy_the_goal(&fx).await;
        }
        drive_to_rest(&fx).await;

        let task = stored_task(&fx).await;
        let goal = task.goal_state.as_deref().expect("the goal exists");
        if satisfied {
            assert_not_retried(
                &fx,
                Barrier::GoalDecided,
                run_failed(&run_of(1), "effect-failed", Some("tool-unavailable"), None),
            )
            .await;
            assert_eq!(goal.status(), AgentGoalStatus::Satisfied);
        } else {
            assert_eq!(task.status, AgentTaskStatus::Completed);
            assert_eq!((task.assignments, task.run_retries), (2, 1));
        }
    }
}

/// The goal is decided after the failed run was let go and before the next one
/// started. The task ends with its goal, as any root that holds no run does.
#[tokio::test]
async fn a_goal_decided_before_the_retry_starts_ends_the_task() {
    let fx = the_first_run_fails();
    start_with_goal(&fx, opted_in(1, 3), goal_spec()).await;
    end_run(&fx, 1).await;
    fx.set_suspended(true, "suspend").await;
    drive_to_rest(&fx).await;
    let waiting = stored_task(&fx).await;
    assert!(waiting.awaits_assignment(), "the retry waits for its agent");
    assert_eq!(waiting.run_retries, 1);

    satisfy_the_goal(&fx).await;
    drive_to_rest(&fx).await;
    let task = stored_task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: "goal-criteria-satisfied".to_string()
        })
    );
    assert_eq!(task.assignments, 1, "the retry never started");
}

// --- an epoch --------------------------------------------------------------

async fn controller_of(fx: &Fixture) -> AgentWakeControllerState {
    stored_task(fx)
        .await
        .wake_controller
        .expect("the controller exists")
}

async fn epoch_task(fx: &Fixture, epoch: &AgentTaskScope) -> AgentTask {
    load_agent_task_state(&fx.tasks, epoch, &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .expect("the epoch exists")
        .task()
        .expect("the epoch is created")
        .clone()
}

/// An epoch is a finite task like any other, and its definition is what opts
/// it in. Its goal hears nothing of a run that is retried: the streak moves
/// once, when the last run fails.
#[tokio::test]
async fn a_failed_epoch_is_retried_before_it_is_reported() {
    let fx = every_run_fails(AgentEffectSpec::read_only());
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode_with_epoch(
        wake_policy(),
        Some(AgentEpochSpec {
            definition: opted_in(1, 3),
            assignee: agent_id(),
            observation_scope: None,
        }),
    ))
    .await;
    let wake = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    fx.apply_task_command(wake_admission_command(wake.clone()).expect("derives"))
        .await
        .expect("the wake is delivered");
    let (epoch, first) = epoch_scopes_for(wake.wake_id());
    let second = AgentRunScope::new(
        tenant(),
        agent_id(),
        run_id_for_assignment(epoch.task(), generation(2)).expect("the run id derives"),
    )
    .expect("the run scope is valid");

    fx.pump_epoch(&epoch, &first)
        .await
        .expect("the first run ends");
    for _pass in 0..3 {
        fx.settle_task_at(&epoch).await.expect("the epoch settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
    assert_eq!(run_status(&fx, &first).await, Some(AgentRunStatus::Failed));
    assert!(
        run_status(&fx, &second)
            .await
            .is_some_and(|status| !status.is_terminal()),
        "the retry is at work"
    );
    let retrying = epoch_task(&fx, &epoch).await;
    assert_eq!(retrying.status, AgentTaskStatus::InProgress);
    assert_eq!((retrying.assignments, retrying.run_retries), (2, 1));
    let controller = controller_of(&fx).await;
    assert_eq!(controller.lifecycle().consecutive_failures(), 0);
    assert_eq!(controller.active().len(), 1, "the epoch keeps its slot");

    fx.pump_epoch(&epoch, &second)
        .await
        .expect("the second run ends");
    for _pass in 0..3 {
        fx.settle_task_at(&epoch).await.expect("the epoch settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
    let ended = epoch_task(&fx, &epoch).await;
    assert_eq!(ended.status, AgentTaskStatus::Failed);
    assert_eq!(
        ended.terminal_reason,
        run_failed(&second, "effect-failed", Some("tool-unavailable"), None)
    );
    let controller = controller_of(&fx).await;
    assert_eq!(controller.lifecycle().consecutive_failures(), 1);
    assert!(controller.active().is_empty(), "the slot is free");
}

// --- owner loss ------------------------------------------------------------

/// Creates the task and drives it and its runs to rest, whatever fails on the
/// way.
async fn run_the_flow(fx: &Fixture) -> Result<(), String> {
    fx.create_task_with(opted_in(1, 3)).await;
    try_drive_to_rest(fx, &runs()).await
}

/// The owner of the task is lost at each of its writes in turn, before and
/// after the write lands. The retry is counted in the write that lets the run
/// go, so no loss counts it twice or starts a run it did not count.
#[tokio::test]
async fn a_crash_at_any_task_write_counts_each_retry_once() {
    let reference = every_run_fails(AgentEffectSpec::read_only());
    reference.instantiate_agent().await;
    reference.tasks.reset_writes();
    run_the_flow(&reference).await.expect("the flow converges");
    let writes = reference.tasks.writes();
    let task = stored_task(&reference).await;
    assert_eq!((task.assignments, task.run_retries), (2, 1));
    let expected = without_times(&task);

    let fired = Arc::new(AtomicUsize::new(0));
    sweep_crash_points(writes, |nth, point| {
        let expected = expected.clone();
        let fired = fired.clone();
        async move {
            let fx = every_run_fails(AgentEffectSpec::read_only());
            fx.instantiate_agent().await;
            fx.tasks.crash_at(nth, point);
            let _ = run_the_flow(&fx).await;
            let record = fx.tasks.load(&task_scope().persistence_id()).await;
            if let Some(record) = record.expect("the store loads") {
                // An entry can be flushed and still owed, so count each once.
                let mut released: Vec<_> = task_history(&fx)
                    .await
                    .into_iter()
                    .chain(record.state.pending_history().to_vec())
                    .filter(|entry| entry.kind == AgentTaskHistoryKind::AssignmentReleased)
                    .map(|entry| entry.sequence)
                    .collect();
                released.sort_unstable();
                released.dedup();
                assert_eq!(
                    record.state.task().expect("the task exists").run_retries as usize,
                    released.len(),
                    "{point:?} at write {nth}: the count and the release are one write"
                );
            }
            for _attempt in 0..2 {
                let _ = run_the_flow(&fx).await;
            }
            fx.tasks.assert_crash_fired(nth, point);
            fired.fetch_add(1, Ordering::SeqCst);
            fx.tasks.survive();
            run_the_flow(&fx)
                .await
                .unwrap_or_else(|error| panic!("{point:?} at write {nth}: {error}"));
            assert_eq!(
                without_times(&stored_task(&fx).await),
                expected,
                "{point:?} at write {nth}"
            );
            assert_eq!(
                (
                    releases(&fx).await.len(),
                    unpublished(&stored_state(&fx).await)
                ),
                (1, vec![]),
                "{point:?} at write {nth}: the release is published once"
            );
            assert_eq!(
                fx.dispatcher.tool_calls(),
                2,
                "{point:?} at write {nth}: one call for each run"
            );
        }
    })
    .await;
    assert_eq!(fired.load(Ordering::SeqCst), writes * 2);
}
