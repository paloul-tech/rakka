//! Every run is bound to the budgets of the agent it is assigned to (issue
//! #257, part 4).
//!
//! An assignment narrows the task definition's run request to the agent's
//! conserved ceilings, and the task's limits to the agent's elapsed limit,
//! active limit and limit on calls at once. That one narrowed request is what
//! the decision checks, what the settle pass predicts the decision from, and
//! what the task's ledger debits, so a task wider than its agent keeps the
//! rest for a later run. Where the agent's figure can bind, the run's escrow
//! records it as a cap, and a ledger holding a cap is stamped version 3.
//!
//! A run that reaches its cap and asks for more is granted none. That is a
//! per-run limit, not the goal's budget running out: the goal's policy is not
//! asked, and the task acts on the run's end by issue #254's rule, unless its
//! own ledger is empty too.
//!
//! A deployment's work gate can cap each run as well (issue #305). Its
//! "start" carries ceilings that compose with the agent's by minimum in the
//! same three places: the run's request, its limits and its escrow cap. The
//! run's escrow records, per capped dimension, whose figure the cap is: the
//! agent's, the deployment's, or both when they are equal. A run stopped at
//! its cap says whose it was on the task, its snapshot and its goal-view node,
//! and neither that nor the escrow's record stamps the task's version.
//!
//! Every test drives real task, agent and run entities over durable stores.
//! Between them they cover each way a run is assigned: the first run, a retry
//! after the agent was republished, a handoff's target, a board claim and an
//! epoch's run.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use common::ended_run::{
    asks, generation, releases, run_of, run_status, stored_state, task_history, task_revision,
    twist, Twist,
};
use common::*;
use rakka_agent::testkit::{
    DeterministicModelAdapter, ExchangeFault, ScriptedDispatcher, ScriptedWorkAnswer,
    ScriptedWorkGate,
};
use rakka_agent::{
    assemble_agent_goal_view, assignment_operation_id, load_agent_run_state, run_id_for_assignment,
    AgentAssignmentGeneration, AgentAssignmentRefusalReason, AgentAssignmentStatus,
    AgentAuthorityEnvelope, AgentBudgetAllocation, AgentBudgetCeilings, AgentBudgetDimension,
    AgentBudgetGrant, AgentBudgetLedgerOutcome, AgentBudgetLimits, AgentBudgetTopUpRequest,
    AgentCoordinationCapabilityKind, AgentDefinition, AgentDefinitionId, AgentEffectPolicies,
    AgentEffectSpec, AgentEntityAddress, AgentEntityCommand, AgentEntityReply, AgentEntityStore,
    AgentEpochSpec, AgentEscrowChildId, AgentEscrowLedger, AgentExchangeEnvelope,
    AgentExchangeKind, AgentExchangePayload, AgentExchangeState, AgentExchangeTransport,
    AgentGoalExhaustionAction, AgentGoalId, AgentGoalState, AgentGoalStatus, AgentGoalTaskNode,
    AgentGoalTerminalReason, AgentGoalWaitReason, AgentId, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentRevisionNumber, AgentRunAssignment, AgentRunBudget, AgentRunCapBinder,
    AgentRunEntityCommand, AgentRunScope, AgentRunStatus, AgentRunTerminalReason,
    AgentSchemaPolicy, AgentScope, AgentTask, AgentTaskContent, AgentTaskCreation,
    AgentTaskDefinition, AgentTaskEntityCommand, AgentTaskEntityReply, AgentTaskError,
    AgentTaskHandoffStatus, AgentTaskHistoryKind, AgentTaskLimits, AgentTaskOperationalSnapshot,
    AgentTaskOutcome, AgentTaskSnapshot, AgentTaskStatus, AgentTaskTerminalReason,
    AgentTeamCreation, AgentTeamEntityCommand, AgentTeamId, AgentTeamPolicy, AgentTeamScope,
    AgentToolCallId, AgentToolCallRequest, AgentToolId, AgentWakePolicy, AgentWakeScanOutcome,
    AgentWakeTriggerKind, AgentWorkOrigin, InMemoryAgentRunEffectSink, ScheduleRevision,
    AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE, AGENT_BUDGET_TOP_UP_PAYLOAD_TYPE,
    AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentCorrelationId, AgentTimestampMillis};
use rakka_persistence::{DurableStateStore, Revision};
use serde_json::{json, Value};

/// The escrow key of the fixture task's first run.
const RUN_KEY: &str = "ticket-1-gen-1";

/// The one tool the model calls in these tests.
const TOOL: &str = "lookup";

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

/// Ceilings that bound tool calls alone.
fn tool_calls(limit: u32) -> AgentBudgetCeilings {
    AgentBudgetCeilings {
        max_tool_calls: Some(limit),
        ..AgentBudgetCeilings::unbounded()
    }
}

/// An agent envelope that declares the fixture's task definition, under
/// `budgets`.
fn envelope(budgets: AgentBudgetCeilings) -> AgentAuthorityEnvelope {
    let mut envelope = AgentAuthorityEnvelope::empty();
    envelope.task_definitions.insert(task_definition_id());
    envelope.budgets = budgets;
    envelope
}

/// Instantiates the fixture agent under `budgets`.
async fn agent(fx: &Fixture, budgets: AgentBudgetCeilings) {
    fx.instantiate_agent_with_envelope(envelope(budgets)).await;
}

/// The fixture's task definition under `budgets`, and no other ceiling.
fn definition(budgets: AgentBudgetCeilings) -> AgentTaskDefinition {
    task_definition().with_budgets(budgets)
}

/// Publishes a new definition of the fixture agent under `budgets`, as an
/// operator does. The task runs under an attended operation class, so no
/// admission has to follow a widening.
async fn publish(fx: &Fixture, budgets: AgentBudgetCeilings, key: &str) {
    let mut agent = AgentEntityStore::new(agent_scope(), fx.agents.clone());
    agent.recover().await.expect("the agent recovers");
    let definition = AgentDefinition::new(
        AgentDefinitionId::new("support-v1").expect("definition id should be valid"),
        "Resolves customer support tickets end to end.",
        envelope(budgets),
    )
    .expect("the agent definition is valid");
    let reply = agent
        .apply(AgentEntityCommand::PublishDefinition {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::DefinitionUpdate,
                &agent_scope(),
                key,
            )
            .expect("the operation id derives"),
            definition: Box::new(definition),
            provenance: Box::new(provenance(50)),
            expected_revision: None,
        })
        .await
        .expect("the publication is taken");
    assert!(
        matches!(reply, AgentEntityReply::Applied { .. }),
        "the definition is published: {reply:?}"
    );
}

/// The task's stored record as JSON, read without a schema check, so a stamp
/// the code never wrote cannot be asserted into existence.
async fn stored_task(fx: &Fixture) -> Value {
    let record = fx
        .tasks
        .load(&task_scope().persistence_id())
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    serde_json::to_value(&record.state).expect("the task state serializes")
}

/// The task as recovery loads it.
async fn task(fx: &Fixture) -> AgentTask {
    stored_state(fx)
        .await
        .task()
        .expect("the task is created")
        .clone()
}

/// The ledger of `run`, as the run's record holds it.
async fn grant_of(fx: &Fixture, run: &AgentRunScope) -> AgentRunBudget {
    *load_agent_run_state(&fx.runs, run, &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run accepted its assignment")
        .loop_state()
        .expect("the run holds its loop")
        .budget()
}

/// The tool calls `run` holds.
async fn tool_calls_of(fx: &Fixture, run: &AgentRunScope) -> Option<u64> {
    grant_of(fx, run)
        .await
        .allocation()
        .get(AgentBudgetDimension::ToolCalls)
}

/// Whether `run` has a record.
async fn exists(fx: &Fixture, run: &AgentRunScope) -> bool {
    fx.runs
        .load(&run.persistence_id())
        .await
        .expect("the run store loads")
        .is_some()
}

/// Effect policies under which [`TOOL`] is read-only.
fn read_only_tool() -> AgentEffectPolicies {
    AgentEffectPolicies::new()
        .with_tool_spec(
            AgentToolId::new(TOOL).expect("the tool id is valid"),
            AgentEffectSpec::read_only(),
        )
        .expect("the tool spec is valid")
}

/// A world whose first run calls the read-only [`TOOL`], which is down, and
/// whose next run proposes without it. A task that opted in retries the
/// first run (issue #254).
fn the_first_run_fails() -> Fixture {
    Fixture::with_sink(
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })))
            .with_turn(proposing_turn())
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
        InMemoryAgentRunEffectSink::new(),
        read_only_tool(),
        Arc::new(AtomicU64::new(1)),
    )
}

/// The fixture's task definition under `budgets`, opted in to two retries.
fn retried(budgets: AgentBudgetCeilings) -> AgentTaskDefinition {
    definition(budgets).with_limits(
        AgentTaskLimits::new()
            .with_max_assignments(4)
            .with_max_run_retries(2),
    )
}

/// The record revisions of the task and of each of `runs`.
async fn revisions(fx: &Fixture, runs: &[AgentRunScope]) -> Vec<Option<Revision>> {
    let mut revisions = vec![task_revision(fx).await];
    for run in runs {
        revisions.push(
            fx.runs
                .load(&run.persistence_id())
                .await
                .expect("the run store loads")
                .map(|stored| stored.revision),
        );
    }
    revisions
}

/// Settles the task and drives each of `runs` that exists, until a whole
/// round writes nothing to any of their records.
async fn drive_to_rest(fx: &Fixture, runs: &[AgentRunScope]) {
    for _round in 0..64 {
        let before = revisions(fx, runs).await;
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        for run in runs {
            if !exists(fx, run).await {
                continue;
            }
            let mut entity = fx.run_at(run);
            entity.recover(fx.now()).await.expect("the run recovers");
            entity
                .settle_side_effects(&fx.router, fx.now())
                .await
                .expect("the run settles");
            fx.dispatcher
                .drive(&mut entity, &fx.router, fx.now())
                .await
                .expect("the dispatcher drives the run");
        }
        if revisions(fx, runs).await == before {
            return;
        }
    }
    panic!("the task and its runs did not come to rest");
}

// ---------------------------------------------------------------------------
// The first run
// ---------------------------------------------------------------------------

/// A task wider than its agent: the run's grant carries the agent's figures
/// in every bound dimension, conserved and limits alike (design case 1). The
/// task's ledger is debited only what the run may use, and records the cap.
#[tokio::test]
async fn a_run_gets_its_agents_figures_where_the_task_allows_more() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    agent(
        &fx,
        AgentBudgetCeilings {
            max_tool_calls: Some(4),
            max_tokens: Some(1_000),
            max_wall_clock_millis: Some(30_000),
            max_active_millis: Some(20_000),
            max_concurrent_effects: Some(1),
            ..AgentBudgetCeilings::unbounded()
        },
    )
    .await;
    fx.create_task_with(definition(AgentBudgetCeilings {
        max_tool_calls: Some(50),
        max_wall_clock_millis: Some(60_000),
        ..AgentBudgetCeilings::unbounded()
    }))
    .await;

    let run = fx.run_snapshot().await.expect("the run accepted");
    assert_eq!(
        run.budget.allocation().get(AgentBudgetDimension::ToolCalls),
        Some(4)
    );
    assert_eq!(
        run.budget.allocation().get(AgentBudgetDimension::Tokens),
        Some(1_000)
    );
    assert_eq!(run.budget.limits().max_wall_clock_millis, Some(30_000));
    assert_eq!(run.budget.limits().max_active_millis, Some(20_000));
    assert_eq!(run.budget.limits().max_concurrent_effects, Some(1));

    let stored = stored_task(&fx).await;
    assert_eq!(stored["task"]["escrow"]["schema_version"], json!(3));
    let task = task(&fx).await;
    assert_eq!(
        task.escrow.available(AgentBudgetDimension::ToolCalls),
        Some(46),
        "the task's escrow is debited only the agent's 4 tool calls"
    );
    let child = AgentEscrowChildId::for_run(run_of(1).run()).expect("the child id derives");
    assert_eq!(
        task.escrow.child(&child).and_then(|escrow| escrow.cap()),
        Some(&AgentBudgetAllocation {
            tool_calls: Some(4),
            tokens: Some(1_000),
            ..AgentBudgetAllocation::unbounded()
        }),
        "the cap holds the agent's figures where they bind, and nothing else"
    );
}

/// An agent wider than its task: the grant is the task's, as before (design
/// case 2). No cap is recorded, and the ledger keeps its old version.
#[tokio::test]
async fn a_run_gets_its_tasks_figures_where_the_agent_allows_more() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    agent(&fx, tool_calls(100)).await;
    fx.create_task_with(definition(tool_calls(5))).await;

    let run = fx.run_snapshot().await.expect("the run accepted");
    assert_eq!(
        run.budget.allocation().get(AgentBudgetDimension::ToolCalls),
        Some(5)
    );
    let task = stored_task(&fx).await;
    assert!(
        task["task"]["escrow"]["outstanding"][RUN_KEY].is_object(),
        "the run's escrow is outstanding"
    );
    assert!(task["task"]["escrow"]["outstanding"][RUN_KEY]
        .get("cap")
        .is_none());
    assert_eq!(task["task"]["escrow"]["schema_version"], json!(1));
}

/// The task's own run request is narrower than the agent in one dimension and
/// wider in another: each dimension takes the smaller figure.
#[tokio::test]
async fn each_dimension_takes_the_smaller_of_the_task_request_and_the_agent() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    agent(
        &fx,
        AgentBudgetCeilings {
            max_tool_calls: Some(6),
            max_tokens: Some(3_000),
            ..AgentBudgetCeilings::unbounded()
        },
    )
    .await;
    fx.create_task_with(
        definition(AgentBudgetCeilings::unbounded()).with_run_allocation(AgentBudgetAllocation {
            tool_calls: Some(2),
            tokens: Some(9_000),
            ..AgentBudgetAllocation::unbounded()
        }),
    )
    .await;

    let run = fx.run_snapshot().await.expect("the run accepted");
    assert_eq!(
        run.budget.allocation().get(AgentBudgetDimension::ToolCalls),
        Some(2),
        "the task asks for fewer tool calls than the agent allows"
    );
    assert_eq!(
        run.budget.allocation().get(AgentBudgetDimension::Tokens),
        Some(3_000),
        "the agent allows fewer tokens than the task asks for"
    );
}

/// An agent allowed no tool calls is assigned: it is asked for none, so the
/// empty grant is no refusal (design case 3). Its first tool call ends the
/// run out of tool calls, under the agent's limit of zero.
#[tokio::test]
async fn an_agent_allowed_no_tool_calls_is_assigned_and_ends_on_its_first_call() {
    let fx = Fixture::with_sink(
        ScriptedDispatcher::new().with_turn(calling(TOOL, json!({ "n": 1 }))),
        InMemoryAgentRunEffectSink::new(),
        read_only_tool(),
        Arc::new(AtomicU64::new(1)),
    );
    agent(&fx, tool_calls(0)).await;
    fx.create_task_with(definition(tool_calls(10))).await;

    assert!(
        stored_task(&fx).await["task"]["last_refusal"].is_null(),
        "no refusal is recorded at assignment"
    );
    assert_eq!(tool_calls_of(&fx, &run_scope()).await, Some(0));

    fx.pump().await.expect("the run comes to rest");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed);
    match run.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => {
            assert_eq!(exhaustion.dimension, AgentBudgetDimension::ToolCalls);
            assert_eq!(exhaustion.limit, 0, "the agent's limit");
        }
        other => panic!("the run ends out of tool calls, not {other:?}"),
    }
    assert_eq!(fx.dispatcher.tool_calls(), 0, "the call never went out");
}

// ---------------------------------------------------------------------------
// A handoff's target
// ---------------------------------------------------------------------------

/// The model's call of the handoff tool.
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

/// The transfer's task definition, allowing `tool_calls` in all. Each run is
/// asked for three loop iterations of twelve, so the source's escrow, still
/// out across the transfer, leaves loop iterations for the target.
fn handoff_definition(tool_calls: u32) -> AgentTaskDefinition {
    let mut per_run = AgentBudgetAllocation::unbounded();
    per_run.set(AgentBudgetDimension::LoopIterations, Some(3));
    task_definition()
        .with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(12),
            max_tool_calls: Some(tool_calls),
            ..AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(per_run)
}

/// The world a transfer runs in: the first run hands off, and the next
/// proposes.
fn handoff_world() -> Fixture {
    Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn(handoff_turn())
            .with_turn(proposing_turn()),
    ))
    .with_delegation(handoff_config())
}

/// A goal task whose run under the `source` agent hands off to the `target`
/// agent, driven until the transfer resolves.
async fn hand_off(
    source: AgentBudgetCeilings,
    target: AgentBudgetCeilings,
    tool_calls: u32,
) -> Fixture {
    hand_off_in(handoff_world(), source, target, tool_calls).await
}

/// [`hand_off`], in `fx`, a [`handoff_world`] a test has wired further.
async fn hand_off_in(
    fx: Fixture,
    source: AgentBudgetCeilings,
    target: AgentBudgetCeilings,
    tool_calls: u32,
) -> Fixture {
    let executor = ApplyingHandoffExecutor::over(&fx);
    let _ = fx.dispatcher.clone().with_a2a_handoff_executor(executor);
    agent(&fx, source).await;
    fx.apply_task_command(goal_task_creation_command(
        handoff_definition(tool_calls),
        goal_spec_draft(goal_spec_with_handoff(), true),
    ))
    .await
    .expect("the goal task creates");
    fx.instantiate_agent_with_envelope_at(handoff_target_scope(), envelope(target))
        .await;

    fx.pump().await.expect("the loop converges");
    for _ in 0..4 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    fx
}

/// Asserts the transfer was accepted by the target, and was not resolved
/// refused for want of budget.
async fn assert_transferred(fx: &Fixture) {
    let task = fx.task_snapshot().await;
    let handoff = task.handoff.as_deref().expect("the transfer is recorded");
    assert_eq!(
        handoff.status,
        AgentTaskHandoffStatus::Accepted,
        "the handoff did not resolve handoff-budget-unaffordable"
    );
    let assignment = task.assignment.expect("the target holds the task");
    assert_eq!(assignment.agent.as_str(), HANDOFF_TARGET);
}

/// The target's own agent binds the target's run (design case 6, review focus
/// 1): capped at zero tool calls, it is assigned with zero.
#[tokio::test]
async fn a_handoff_target_is_bound_by_its_own_agent() {
    let fx = Box::pin(hand_off(tool_calls(8), tool_calls(0), 20)).await;

    assert_transferred(&fx).await;
    assert_eq!(tool_calls_of(&fx, &run_scope()).await, Some(8));
    assert_eq!(
        tool_calls_of(&fx, &handoff_target_run_scope()).await,
        Some(0),
        "the target's run holds its own agent's figure"
    );
}

/// The source's agent allows every tool call the task holds, and the source
/// still holds them all while the transfer is decided. A target capped at
/// zero asks for none of them, so the transfer is affordable.
#[tokio::test]
async fn a_handoff_target_capped_at_zero_needs_none_of_what_the_source_holds() {
    let fx = Box::pin(hand_off(
        AgentBudgetCeilings::unbounded(),
        tool_calls(0),
        20,
    ))
    .await;

    assert_transferred(&fx).await;
    assert_eq!(tool_calls_of(&fx, &run_scope()).await, Some(20));
    assert_eq!(
        tool_calls_of(&fx, &handoff_target_run_scope()).await,
        Some(0)
    );
}

// ---------------------------------------------------------------------------
// A new generation after the agent was republished
// ---------------------------------------------------------------------------

/// The first run, under an agent allowed 3 tool calls, leaves the rest of the
/// task's 20 in its ledger. It fails, and the task retries it (issue #254)
/// after the agent was widened to 30: the second run gets the agent's figure,
/// narrowed to what the ledger has left (design case 7).
#[tokio::test]
async fn a_reassigned_task_gives_the_broader_agent_its_figures_from_what_is_left() {
    let fx = the_first_run_fails();
    agent(&fx, tool_calls(3)).await;
    fx.create_task_with(retried(tool_calls(20))).await;
    assert_eq!(
        tool_calls_of(&fx, &run_of(1)).await,
        Some(3),
        "the first run holds its agent's figure"
    );

    publish(&fx, tool_calls(30), "widen").await;
    Box::pin(drive_to_rest(&fx, &[run_of(1), run_of(2)])).await;

    let task = task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!((task.assignments, task.run_retries), (2, 1));
    let spent = task.escrow.consumed().tool_calls;
    assert_eq!(spent, 1, "the first run spent one, the second none");
    assert_eq!(
        tool_calls_of(&fx, &run_of(2)).await,
        Some(30_u64.min(20 - spent)),
        "the agent's figure, narrowed to what the ledger had left"
    );
}

/// A republish that narrows the agent leaves the run already going with its
/// grant; the next generation gets the new figure (design case 10).
#[tokio::test]
async fn a_narrowing_republish_binds_the_next_run_and_not_the_one_going() {
    let fx = the_first_run_fails();
    agent(&fx, tool_calls(10)).await;
    fx.create_task_with(retried(AgentBudgetCeilings::unbounded()))
        .await;
    assert_eq!(tool_calls_of(&fx, &run_of(1)).await, Some(10));

    publish(&fx, tool_calls(4), "narrow").await;
    assert_eq!(
        tool_calls_of(&fx, &run_of(1)).await,
        Some(10),
        "the run going keeps its grant"
    );

    Box::pin(drive_to_rest(&fx, &[run_of(1), run_of(2)])).await;
    let task = task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!(task.assignments, 2);
    assert_eq!(tool_calls_of(&fx, &run_of(1)).await, Some(10));
    assert_eq!(
        tool_calls_of(&fx, &run_of(2)).await,
        Some(4),
        "the next run is bound by the new figure"
    );
}

// ---------------------------------------------------------------------------
// A run stopped at its agent's cap
// ---------------------------------------------------------------------------

fn operation(step: &str) -> AgentOperationId {
    AgentOperationId::new(AgentOperationKind::Command, [TENANT, TASK, step])
        .expect("the operation id derives")
}

fn applied(result: Result<AgentTaskEntityReply, AgentTaskError>) -> AgentTaskOutcome {
    match result {
        Ok(AgentTaskEntityReply::Applied { outcome }) => outcome,
        other => panic!("expected the command to apply, got {other:?}"),
    }
}

fn goal_of(task: &AgentTask) -> &AgentGoalState {
    task.goal_state.as_deref().expect("the goal record exists")
}

/// An allocation of `tool_calls` tool calls and nothing else bounded.
fn tool_call_allocation(tool_calls: u64) -> AgentBudgetAllocation {
    AgentBudgetAllocation {
        tool_calls: Some(tool_calls),
        ..AgentBudgetAllocation::unbounded()
    }
}

/// A world under which [`TOOL`] is read-only, and whose model calls nothing
/// until [`call_the_tool`] scripts it to.
fn tool_world() -> Fixture {
    Fixture::with_sink(
        ScriptedDispatcher::new(),
        InMemoryAgentRunEffectSink::new(),
        read_only_tool(),
        Arc::new(AtomicU64::new(1)),
    )
}

/// Scripts the model's next `turns` turns to call [`TOOL`] once each.
fn call_the_tool(fx: &Fixture, turns: u64) {
    let _ = (0..turns).fold(fx.dispatcher.clone(), |dispatcher, n| {
        dispatcher.with_turn(calling(TOOL, json!({ "n": n })))
    });
}

/// Instantiates the agent under `budgets`, and creates the fixture task under
/// `definition` as the root of an active goal holding `allocation`, whose
/// policy is to park when its budget runs out. The creation assigns the first
/// run.
async fn create_goal_task(
    fx: &Fixture,
    budgets: AgentBudgetCeilings,
    definition: AgentTaskDefinition,
    allocation: AgentBudgetAllocation,
) {
    agent(fx, budgets).await;
    let mut spec = goal_spec();
    spec.allocation = allocation;
    spec.exhaustion.default = AgentGoalExhaustionAction::Park;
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
/// it, with no settle pass of the task after that, and asserts where that
/// leaves them: the run ended `budget-exhausted`, and the task is still in
/// progress on it, with its ledger closed and its ask out. Returns the
/// dimension the run spent.
async fn end_the_run_on_its_budget(fx: &Fixture, number: u64) -> AgentBudgetDimension {
    for _round in 0..64 {
        if run_status(fx, &run_of(number))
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

/// [`end_the_run_on_its_budget`], and the goal is parked for the loop
/// iterations the run spent.
async fn park_the_goal(fx: &Fixture, number: u64) {
    assert_eq!(
        end_the_run_on_its_budget(fx, number).await,
        AgentBudgetDimension::LoopIterations
    );
    let task = task(fx).await;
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

/// A person grants the parked goal `more` and resumes it.
async fn top_up(fx: &Fixture, step: &str, more: AgentBudgetAllocation) -> AgentTaskOutcome {
    let goal = goal_of(&task(fx).await).clone();
    let outcome = applied(
        fx.apply_task_command(AgentTaskEntityCommand::ResumeGoal {
            operation_id: operation(step),
            expected_status_revision: goal.status_revision(),
            top_up: Some(Box::new(more)),
            provenance: Box::new(provenance(81)),
        })
        .await,
    );
    assert_eq!(
        outcome
            .goal
            .as_ref()
            .expect("the goal outcome rides")
            .status,
        AgentGoalStatus::Active
    );
    outcome
}

/// The task let the run `number` go for `code` and waits with its goal: it is
/// open, it holds no run, it is still its agent's, and a further pass writes
/// nothing.
async fn assert_let_go(fx: &Fixture, number: u64, code: &str) {
    let task = task(fx).await;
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
    let task = task(fx).await;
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

/// A run that has made its agent's two tool calls asks for a top-up, and its
/// cap grants it none, though the task's ledger has eighteen more (design
/// 5.3, A1). The goal's policy is to park, and it is never asked: the task
/// records that its run stopped at its agent's cap, and ends with it by issue
/// #254's rule (design 5.3a).
#[tokio::test]
async fn a_run_stopped_at_its_agents_cap_ends_its_task_without_parking_the_goal() {
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)),
        tool_call_allocation(20),
    )
    .await;

    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    let stopped = task(&fx).await;
    assert_eq!(goal_of(&stopped).wait(), None, "the goal is not parked");
    assert_eq!(goal_of(&stopped).status(), AgentGoalStatus::Active);
    assert_eq!(
        stopped.escrow.available(AgentBudgetDimension::ToolCalls),
        Some(18),
        "the task's ledger had more to give"
    );
    assert_eq!(
        stopped.agent_cap_stop,
        Some(AgentAssignmentGeneration::new(1))
    );

    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;
    assert_eq!(
        task(&fx).await.agent_cap_stop,
        Some(AgentAssignmentGeneration::new(1))
    );
}

/// The task asks one tool call per run, under an agent allowed three, so the
/// first grant is the task's one and not the agent's figure. The cap is
/// recorded all the same: top-ups take the run up to its agent's three, and
/// no further, though the task's ledger had seventeen more (design case 5).
#[tokio::test]
async fn a_small_per_run_request_tops_up_to_the_agents_figure_and_no_further() {
    let fx = tool_world();
    call_the_tool(&fx, 6);
    create_goal_task(
        &fx,
        tool_calls(3),
        definition(tool_calls(20)).with_run_allocation(tool_call_allocation(1)),
        tool_call_allocation(20),
    )
    .await;
    let child = AgentEscrowChildId::for_run(run_of(1).run()).expect("the child id derives");
    assert_eq!(
        task(&fx)
            .await
            .escrow
            .child(&child)
            .expect("the run's escrow is out")
            .allocated()
            .tool_calls,
        Some(1),
        "the first grant is the task's own request"
    );

    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    let stopped = task(&fx).await;
    assert_eq!(
        stopped.escrow.consumed().tool_calls,
        3,
        "the run topped up to its agent's three calls, and made them"
    );
    assert_eq!(stopped.agent_cap_stop, Some(generation(1)));
    assert_eq!(goal_of(&stopped).wait(), None, "the goal is not parked");
}

/// The goal parked on its loop iterations, and a person topped it up and
/// resumed it. The run that started stops at its agent's cap. The task does
/// not take the earlier resume for a top-up meant for that run: it ends with
/// the run, and no third run is assigned (design 5.3a).
#[tokio::test]
async fn a_capped_run_on_a_goal_a_person_once_resumed_is_not_let_go() {
    let fx = tool_world();
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(AgentBudgetCeilings {
            max_loop_iterations: Some(10),
            max_tool_calls: Some(20),
            ..AgentBudgetCeilings::unbounded()
        }),
        AgentBudgetAllocation {
            loop_iterations: Some(3),
            tool_calls: Some(20),
            ..AgentBudgetAllocation::unbounded()
        },
    )
    .await;
    park_the_goal(&fx, 1).await;
    settle_the_task(&fx).await;
    assert_let_go(&fx, 1, "budget-exhausted").await;
    top_up(
        &fx,
        "resume",
        AgentBudgetAllocation {
            loop_iterations: Some(5),
            ..AgentBudgetAllocation::unbounded()
        },
    )
    .await;
    let resumed = task(&fx).await;
    assert_eq!(
        resumed
            .assignment
            .as_ref()
            .map(|assignment| assignment.generation),
        Some(generation(2)),
        "the top-up assigns the second run"
    );
    assert!(
        goal_of(&resumed).changed_by().is_some(),
        "a person resumed the goal"
    );

    call_the_tool(&fx, 3);
    assert_eq!(
        end_the_run_on_its_budget(&fx, 2).await,
        AgentBudgetDimension::ToolCalls
    );
    assert_eq!(task(&fx).await.agent_cap_stop, Some(generation(2)));
    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 2, "budget-exhausted").await;
    assert!(!exists(&fx, &run_of(3)).await, "no third run was started");
}

/// The task's ledger holds only the two tool calls the agent allows, so when
/// the run asks for more, its cap and the ledger both have none to give. The
/// ledger wins (design 5.3): the goal's policy parks it for its tool calls,
/// as it does whenever the goal's own budget runs out, the task lets the run
/// go to wait with it, and nothing records a cap stop.
#[tokio::test]
async fn when_the_cap_and_the_task_ledger_are_both_empty_the_goal_parks() {
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)),
        tool_call_allocation(2),
    )
    .await;
    let child = AgentEscrowChildId::for_run(run_of(1).run()).expect("the child id derives");
    assert_eq!(
        task(&fx)
            .await
            .escrow
            .child(&child)
            .and_then(|escrow| escrow.cap())
            .and_then(|cap| cap.get(AgentBudgetDimension::ToolCalls)),
        Some(2),
        "the run's escrow holds a cap: a resume could widen the ledger past it"
    );

    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    let parked = task(&fx).await;
    assert!(
        matches!(
            goal_of(&parked).wait(),
            Some(AgentGoalWaitReason::BudgetExhausted { exhaustion })
                if exhaustion.dimension == AgentBudgetDimension::ToolCalls
        ),
        "the goal parks for its tool calls: {:?}",
        goal_of(&parked).wait()
    );
    assert_eq!(parked.agent_cap_stop, None);

    settle_the_task(&fx).await;
    assert_let_go(&fx, 1, "budget-exhausted").await;
}

/// The task's snapshot and its root node in the goal view, as a reader gets them.
async fn read_surfaces(fx: &Fixture) -> (AgentTaskSnapshot, AgentGoalTaskNode) {
    let state = stored_state(fx).await;
    let snapshot = state.snapshot().expect("the task is created");
    let goal = snapshot.goal.clone().expect("the task holds a goal");
    let view = assemble_agent_goal_view(
        &fx.tasks,
        &fx.runs,
        &tenant(),
        &goal,
        &AgentSchemaPolicy::default(),
        None,
        AgentTimestampMillis::new(999_000),
    )
    .await
    .expect("the view assembles")
    .expect("the goal has a view");
    let node = view
        .tasks
        .into_iter()
        .find(|node| node.is_root)
        .expect("the root task is in the view");
    (snapshot, node)
}

/// A run stopped at its agent's cap shows where a person reads the task
/// (issue #264): the task's snapshot, the operational answer that wraps it,
/// and the task's node in the goal view all name the generation the cap
/// stopped. Ending the task does not clear it.
#[tokio::test]
async fn a_cap_stop_shows_on_the_task_snapshot_and_its_goal_view_node() {
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)),
        tool_call_allocation(20),
    )
    .await;
    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    let stopped = Some(AgentAssignmentGeneration::new(1));

    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.agent_cap_stop, stopped);
    assert_eq!(node.agent_cap_stop, stopped);
    // The operational answer strips the accepted result and keeps the mark.
    let record = fx
        .tasks
        .load(&task_scope().persistence_id())
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    let operational = AgentTaskOperationalSnapshot::derive(
        &record.state,
        record.revision,
        AgentTimestampMillis::new(999_000),
    );
    assert_eq!(
        operational
            .task
            .expect("the task is created")
            .agent_cap_stop,
        stopped
    );

    settle_the_task(&fx).await;
    assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;
    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(
        snapshot.agent_cap_stop, stopped,
        "the ended task still shows it"
    );
    assert_eq!(
        node.agent_cap_stop, stopped,
        "the ended task still shows it"
    );
}

/// Neither surface marks a run that has not met its cap, nor a goal that
/// parked on its own empty ledger though the run had spent its cap as well:
/// the owner ruled out a hint at the park. With no mark, neither surface puts
/// the field on the wire.
#[tokio::test]
async fn a_goal_parked_on_its_own_ledger_shows_no_cap_stop() {
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)),
        tool_call_allocation(2),
    )
    .await;
    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.agent_cap_stop, None, "the run has not met its cap");
    assert_eq!(node.agent_cap_stop, None, "the run has not met its cap");

    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    assert!(goal_of(&task(&fx).await).wait().is_some(), "the goal parks");

    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.agent_cap_stop, None);
    assert_eq!(node.agent_cap_stop, None);
    let snapshot_json = serde_json::to_value(&snapshot).expect("the snapshot serializes");
    let node_json = serde_json::to_value(&node).expect("the node serializes");
    assert!(snapshot_json.get("agent_cap_stop").is_none());
    assert!(node_json.get("agent_cap_stop").is_none());
}

/// A snapshot or a goal-view node serialized before the field existed, here
/// the JSON of a capped task with the key taken out, decodes with no cap stop
/// and nothing else changed.
#[tokio::test]
async fn a_snapshot_or_node_serialized_before_the_field_decodes_without_a_cap_stop() {
    let fx = tool_world();
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)),
        tool_call_allocation(20),
    )
    .await;
    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );

    let (snapshot, node) = read_surfaces(&fx).await;
    let mut snapshot_json = serde_json::to_value(&snapshot).expect("the snapshot serializes");
    let mut node_json = serde_json::to_value(&node).expect("the node serializes");
    assert_eq!(snapshot_json["agent_cap_stop"], json!(1));
    assert_eq!(node_json["agent_cap_stop"], json!(1));
    snapshot_json
        .as_object_mut()
        .expect("an object")
        .remove("agent_cap_stop");
    node_json
        .as_object_mut()
        .expect("an object")
        .remove("agent_cap_stop");

    let older: AgentTaskSnapshot = serde_json::from_value(snapshot_json).expect("it decodes");
    let older_node: AgentGoalTaskNode = serde_json::from_value(node_json).expect("it decodes");
    assert_eq!(older.agent_cap_stop, None);
    assert_eq!(older_node.agent_cap_stop, None);
    let mut expected = snapshot.clone();
    expected.agent_cap_stop = None;
    assert_eq!(older, expected, "nothing else changes");
    let mut expected_node = node.clone();
    expected_node.agent_cap_stop = None;
    assert_eq!(older_node, expected_node, "nothing else changes");
}

/// Only a cap makes a cap stop. The task asks for no tool calls for its runs,
/// and its agent sets no limit on them, so the run holds none and carries no
/// cap. Its top-up is granted none, with twenty in the ledger: that is the
/// task's own request, so the goal's policy is asked as before, and parks it.
#[tokio::test]
async fn a_zero_grant_to_a_run_with_no_cap_parks_the_goal() {
    let fx = tool_world();
    call_the_tool(&fx, 1);
    create_goal_task(
        &fx,
        AgentBudgetCeilings::unbounded(),
        definition(tool_calls(20)).with_run_allocation(tool_call_allocation(0)),
        tool_call_allocation(20),
    )
    .await;
    let child = AgentEscrowChildId::for_run(run_of(1).run()).expect("the child id derives");
    let assigned = task(&fx).await;
    let escrow = assigned
        .escrow
        .child(&child)
        .expect("the run's escrow is out");
    assert_eq!(escrow.allocated().tool_calls, Some(0));
    assert_eq!(escrow.cap(), None, "nothing caps the run");

    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    let parked = task(&fx).await;
    assert_eq!(
        parked.escrow.available(AgentBudgetDimension::ToolCalls),
        Some(20),
        "the ledger had all its tool calls to give"
    );
    assert!(
        matches!(
            goal_of(&parked).wait(),
            Some(AgentGoalWaitReason::BudgetExhausted { exhaustion })
                if exhaustion.dimension == AgentBudgetDimension::ToolCalls
        ),
        "the goal parks for its tool calls: {:?}",
        goal_of(&parked).wait()
    );
    assert_eq!(parked.agent_cap_stop, None);
}

/// A task that opted into a retry starts a new run after its run stopped at
/// its agent's cap, and the new run holds its agent's figure again (design
/// 5.3a). The goal is not parked.
///
/// A run never reports `repeatable` for a budget end today: only a failed
/// effect is, and under issue #254's rule the run decides it, so in practice
/// a cap stop ends its task, as a time limit does. The report is rewritten
/// here to say the work is repeatable, to reach the task's retry path: what
/// this proves is the task's side, which lets a cap stop through to the retry
/// rule.
#[tokio::test]
async fn a_task_that_opted_into_retries_starts_a_new_run_bound_by_its_agent() {
    let mut fx = tool_world();
    twist(
        &mut fx,
        Twist::Receipt(Box::new(|receipt| {
            let end = receipt.end.as_mut().expect("the run reports its end");
            end.repeatable = true;
        })),
    );
    call_the_tool(&fx, 3);
    let _ = fx.dispatcher.clone().with_turn(proposing_turn());
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)).with_limits(
            AgentTaskLimits::new()
                .with_max_assignments(3)
                .with_max_run_retries(1),
        ),
        tool_call_allocation(20),
    )
    .await;

    Box::pin(drive_to_rest(&fx, &[run_of(1), run_of(2)])).await;

    let task = task(&fx).await;
    assert_eq!(
        task.status,
        AgentTaskStatus::Completed,
        "{:?}",
        task.terminal_reason
    );
    assert_eq!((task.assignments, task.run_retries), (2, 1));
    assert_eq!(task.agent_cap_stop, Some(generation(1)));
    assert_eq!(goal_of(&task).wait(), None, "the goal never parked");
    assert_eq!(
        task.escrow.consumed().tool_calls,
        2,
        "the first run made its two calls"
    );
    assert_eq!(
        tool_calls_of(&fx, &run_of(2)).await,
        Some(2),
        "the new run holds its agent's figure again"
    );
}

/// Opens an escrow for a sibling on the task's ledger, holding every tool
/// call the ledger has left, so the ledger is empty in that dimension.
async fn take_what_the_ledger_has_left(fx: &Fixture) {
    let id = task_scope().persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the store loads")
        .expect("the record exists");
    let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
    let mut ledger: AgentEscrowLedger =
        serde_json::from_value(encoded["task"]["escrow"].clone()).expect("the ledger decodes");
    let left = ledger
        .available(AgentBudgetDimension::ToolCalls)
        .expect("the ledger bounds tool calls");
    ledger
        .open_child(
            AgentEscrowChildId::new("sibling").expect("the child id is valid"),
            &tool_call_allocation(left),
        )
        .expect("the sibling's escrow opens");
    encoded["task"]["escrow"] = serde_json::to_value(&ledger).expect("the ledger encodes");
    let state = serde_json::from_value(encoded).expect("the rewritten state decodes");
    fx.tasks
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the rewritten state is written");
}

/// Delivers the first run's top-up request for `sequence` again, under an id
/// the task's journal has never seen, as a re-delivery that has outlived the
/// journal's window arrives. Returns what the task granted.
async fn redeliver_the_top_up(fx: &Fixture, sequence: u64) -> AgentBudgetAllocation {
    let run = fx.run_snapshot().await.expect("the run exists");
    let Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) = run.terminal_reason else {
        panic!("the run spent its budget, got {:?}", run.terminal_reason);
    };
    let request = AgentBudgetTopUpRequest {
        run: run_of(1),
        generation: generation(1),
        sequence,
        exhaustion,
    };
    let operation_id = AgentOperationId::new(
        AgentOperationKind::BudgetAllocation,
        [TENANT, TASK, "top-up-redelivered"],
    )
    .expect("the operation id derives");
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::BudgetAllocation,
        AgentEntityAddress::Run(run_of(1)),
        AgentEntityAddress::Task(task_scope()),
        AgentExchangePayload::encode(AGENT_BUDGET_TOP_UP_PAYLOAD_TYPE, &request)
            .expect("the request encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        fx.now(),
    )
    .expect("the envelope builds");
    let reply = fx
        .task_transport
        .deliver(&envelope)
        .await
        .expect("the task answers");
    assert!(
        reply.result().is_accepted(),
        "the ledger answers the re-delivery: {:?}",
        reply.result()
    );
    let outcome: AgentBudgetLedgerOutcome = reply
        .result()
        .payload()
        .decode(AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE)
        .expect("the outcome decodes");
    outcome.granted.expect("a top-up is answered with a grant")
}

/// The first run's top-up is delivered again after a sibling took everything
/// the task's ledger had left (review focus 3). The ledger answers it from
/// the run's escrow with the same zero grant. The task keeps its record of
/// the cap stop, and does not take the ledger, empty now, for the goal's
/// budget running out: the goal is not parked.
#[tokio::test]
async fn a_redriven_top_up_after_a_cap_stop_keeps_the_record_and_parks_nothing() {
    let mut fx = tool_world();
    // The run's escrow stays out, so the ledger can answer a re-delivery.
    twist(&mut fx, Twist::HoldSettlements);
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)),
        tool_call_allocation(20),
    )
    .await;
    fx.pump()
        .await
        .expect("the run asks, is refused, and stops");
    assert_eq!(
        run_status(&fx, &run_of(1)).await,
        Some(AgentRunStatus::Failed)
    );

    let stopped = task(&fx).await;
    assert_eq!(stopped.agent_cap_stop, Some(generation(1)));
    assert_eq!(goal_of(&stopped).wait(), None);
    let child = AgentEscrowChildId::for_run(run_of(1).run()).expect("the child id derives");
    let sequence = stopped
        .escrow
        .child(&child)
        .expect("the run's escrow is still out")
        .granted_through();
    assert_eq!(sequence, 1, "the run asked once");

    take_what_the_ledger_has_left(&fx).await;
    assert_eq!(
        task(&fx)
            .await
            .escrow
            .available(AgentBudgetDimension::ToolCalls),
        Some(0),
        "the sibling took the rest"
    );

    let granted = redeliver_the_top_up(&fx, sequence).await;
    assert_eq!(
        granted.get(AgentBudgetDimension::ToolCalls),
        Some(0),
        "the same zero grant"
    );
    let after = task(&fx).await;
    assert_eq!(after.agent_cap_stop, Some(generation(1)));
    assert_eq!(goal_of(&after).wait(), None, "the goal is not parked");
    assert_eq!(goal_of(&after).status(), AgentGoalStatus::Active);
}

/// The ledger was empty when the run asked, though its cap was too, so the
/// zero grant parked the goal. A person then tops the goal up and resumes
/// it, which gives the ledger room again, and the same request is delivered
/// again. The escrow answers it with the original zero, and the task does
/// nothing more: it does not read the refilled ledger as a cap stop, and does
/// not park the resumed goal again. Once the run's budget comes back, the
/// task starts the run the person asked for.
#[tokio::test]
async fn a_redriven_top_up_after_the_goal_was_resumed_is_no_cap_stop() {
    let mut fx = tool_world();
    let unchanged = fx.router.clone();
    // The run's escrow stays out, so the ledger can answer a re-delivery.
    twist(&mut fx, Twist::HoldSettlements);
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        tool_calls(2),
        definition(tool_calls(20)),
        tool_call_allocation(2),
    )
    .await;
    fx.pump()
        .await
        .expect("the run asks, is refused, and stops");
    assert_eq!(
        run_status(&fx, &run_of(1)).await,
        Some(AgentRunStatus::Failed)
    );

    let parked = task(&fx).await;
    assert_eq!(parked.agent_cap_stop, None);
    assert!(
        matches!(
            goal_of(&parked).wait(),
            Some(AgentGoalWaitReason::BudgetExhausted { exhaustion })
                if exhaustion.dimension == AgentBudgetDimension::ToolCalls
        ),
        "the empty ledger parked the goal: {:?}",
        goal_of(&parked).wait()
    );
    let child = AgentEscrowChildId::for_run(run_of(1).run()).expect("the child id derives");
    let escrow = parked
        .escrow
        .child(&child)
        .expect("the run's escrow is still out");
    assert_eq!(
        escrow
            .cap()
            .and_then(|cap| cap.get(AgentBudgetDimension::ToolCalls)),
        Some(2),
        "the cap bounds the dimension too"
    );
    let sequence = escrow.granted_through();

    top_up(&fx, "resume", tool_call_allocation(5)).await;
    assert_eq!(
        task(&fx)
            .await
            .escrow
            .available(AgentBudgetDimension::ToolCalls),
        Some(5),
        "the resume gave the ledger room again"
    );

    let granted = redeliver_the_top_up(&fx, sequence).await;
    assert_eq!(
        granted.get(AgentBudgetDimension::ToolCalls),
        Some(0),
        "the same zero grant"
    );
    let after = task(&fx).await;
    assert_eq!(after.agent_cap_stop, None, "no cap stop is recorded");
    assert_eq!(goal_of(&after).wait(), None, "the goal is not parked again");
    assert_eq!(goal_of(&after).status(), AgentGoalStatus::Active);
    assert!(after.terminal_reason.is_none(), "the task is not ended");

    fx.router = unchanged;
    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    settle_the_task(&fx).await;
    let task = task(&fx).await;
    assert!(task.terminal_reason.is_none(), "{:?}", task.terminal_reason);
    assert_eq!(
        task.assignment.map(|assignment| assignment.generation),
        Some(generation(2)),
        "the run the person asked for is started"
    );
    assert_eq!(
        releases(&fx).await,
        vec![(
            AgentTaskStatus::Created,
            run_of(1),
            "budget-exhausted".to_string()
        )]
    );
}

// ---------------------------------------------------------------------------
// Both time limits
// ---------------------------------------------------------------------------

/// The agent's elapsed limit narrows the task's, and the timer fire ends the
/// run at the agent's deadline (design case 8).
#[tokio::test]
async fn the_agents_elapsed_limit_ends_the_run_at_the_agents_deadline() {
    let fx = Fixture::with_sink(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new().with_turn_for(1, calling(TOOL, json!({ "n": 1 }))),
        ),
        InMemoryAgentRunEffectSink::new(),
        AgentEffectPolicies::new()
            .with_tool_spec(
                AgentToolId::new(TOOL).expect("the tool id is valid"),
                AgentEffectSpec::non_idempotent().with_checkpoint_required(),
            )
            .expect("the tool spec is valid"),
        Arc::new(AtomicU64::new(1)),
    );
    agent(
        &fx,
        AgentBudgetCeilings {
            max_wall_clock_millis: Some(1_000),
            ..AgentBudgetCeilings::unbounded()
        },
    )
    .await;
    fx.create_task_with(definition(AgentBudgetCeilings {
        max_wall_clock_millis: Some(60_000),
        ..AgentBudgetCeilings::unbounded()
    }))
    .await;
    fx.pump().await.expect("the run parks on the approval");

    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::WaitingForApproval);
    assert_eq!(run.budget.limits().max_wall_clock_millis, Some(1_000));
    let deadline = run.accepted_at.as_millis() + 1_000;
    assert_eq!(
        run.budget.deadline(),
        Some(AgentTimestampMillis::new(deadline)),
        "the deadline is the agent's"
    );

    fx.clock.store(deadline, Ordering::SeqCst);
    let now = fx.now();
    let mut entity = fx.run();
    entity.recover(now).await.expect("the run recovers");
    entity
        .apply(
            AgentRunEntityCommand::FireCheckpointTimers {
                operation_id: AgentOperationId::for_agent(
                    AgentOperationKind::CheckpointResolution,
                    &agent_scope(),
                    "fire-at-the-agents-deadline",
                )
                .expect("the operation id derives"),
            },
            &fx.router,
            now,
        )
        .await
        .expect("the fire is taken");

    let run = fx.run_snapshot().await.expect("the run exists");
    assert!(run.status.is_terminal(), "the run ended: {:?}", run.status);
    match run.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => {
            assert_eq!(exhaustion.dimension, AgentBudgetDimension::WallClock);
            assert_eq!(exhaustion.limit, 1_000, "the agent's limit");
        }
        other => panic!("the run ends out of elapsed time, not {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// The prediction matches the decision
// ---------------------------------------------------------------------------

/// How many assignment refusals the task has recorded, published or not.
async fn refusals(fx: &Fixture) -> usize {
    let refused = |kind: AgentTaskHistoryKind| kind == AgentTaskHistoryKind::AssignmentRefused;
    let published = task_history(fx)
        .await
        .iter()
        .filter(|entry| refused(entry.kind))
        .count();
    let unpublished = stored_state(fx)
        .await
        .pending_history()
        .iter()
        .filter(|entry| refused(entry.kind))
        .count();
    published + unpublished
}

/// The settle pass predicts the decision from the same agent-bound request
/// (design case 9). The task's ledger holds no tool calls and nothing is out.
///
/// An agent capped at zero tool calls is asked for none: no refusal, and the
/// run is assigned. An agent allowed five is refused once, and a settle pass
/// after that records nothing new. Narrowing that agent to zero makes the
/// next settle pass assign the run: a prediction from the task's own request
/// would still see the refusal on record, and skip the decision.
#[tokio::test]
async fn the_settle_pass_predicts_the_bound_decision() {
    let capped = Fixture::new(ScriptedDispatcher::new());
    agent(&capped, tool_calls(0)).await;
    capped.create_task_with(definition(tool_calls(0))).await;
    capped
        .settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert_eq!(refusals(&capped).await, 0, "no refusal is recorded");
    let assigned = task(&capped).await;
    assert!(assigned.last_refusal.is_none());
    assert!(assigned.assignment.is_some(), "the run is assigned");
    assert_eq!(tool_calls_of(&capped, &run_scope()).await, Some(0));

    let fx = Fixture::new(ScriptedDispatcher::new());
    agent(&fx, tool_calls(5)).await;
    fx.create_task_with(definition(tool_calls(0))).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let refused = task(&fx).await;
    let last = refused
        .last_refusal
        .clone()
        .expect("the refusal is recorded");
    assert_eq!(last.reason, AgentAssignmentRefusalReason::BudgetUnavailable);
    assert_eq!(refusals(&fx).await, 1, "it is recorded once");
    assert!(refused.assignment.is_none());

    let revision = task_revision(&fx).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert_eq!(
        refusals(&fx).await,
        1,
        "the second pass records nothing new"
    );
    assert_eq!(
        task_revision(&fx).await,
        revision,
        "the second pass writes nothing"
    );
    assert_eq!(task(&fx).await.last_refusal, Some(last));

    publish(&fx, tool_calls(0), "narrow-to-zero").await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let assigned = task(&fx).await;
    assert!(
        assigned.assignment.is_some(),
        "the pass decides, and assigns"
    );
    assert!(assigned.last_refusal.is_none());
    assert_eq!(tool_calls_of(&fx, &run_scope()).await, Some(0));
}

/// A refused decision runs the goal's policy only when no settlement could
/// relieve it, and it asks that of the agent-bound request it refused, not
/// the task's own (design 5.3, A1).
///
/// An agent-owned continuous goal holds no tool calls, and its first epoch
/// holds every token it has. The root's agent is instantiated only after
/// that, allowed no tool calls. Its run is asked for none, so what refuses it
/// is the tokens the epoch holds, which come back when the epoch settles: the
/// goal is not parked. The task's own request asks for tool calls, which
/// nothing outstanding could give back, so asked of that request the refusal
/// would read as the goal's budget running out, and park it.
#[tokio::test]
async fn a_refusal_an_epoch_can_relieve_never_parks_the_goal_over_a_dimension_its_agent_caps_at_zero(
) {
    let fx = Fixture::new(ScriptedDispatcher::new());
    let tokens = AgentBudgetAllocation {
        tokens: Some(1_000),
        ..AgentBudgetAllocation::unbounded()
    };
    let policy = AgentWakePolicy::new([AgentWakeTriggerKind::DurableTimer], tokens, Some(60_000))
        .expect("the wake policy is valid");
    let goal_mode = continuous_goal_mode_with_epoch(
        policy,
        Some(AgentEpochSpec {
            // Its run asks for no tool calls, so the goal's empty tool calls
            // do not close admission (issue #179).
            definition: task_definition().with_run_allocation(tool_call_allocation(0)),
            assignee: agent_id(),
            observation_scope: None,
        }),
    );
    let mut spec = goal_spec();
    spec.allocation = AgentBudgetAllocation {
        tool_calls: Some(0),
        ..tokens
    };
    fx.apply_task_command(AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("the operation id derives"),
        creation: Box::new(AgentTaskCreation {
            definition: unbounded_task_definition(),
            input: AgentTaskContent::inline(json!({ "goal": 1 }))
                .expect("the input is inline-bounded"),
            assignee: Some(agent_id()),
            team: None,
            goal: Some(goal_id()),
            goal_mode,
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
    .expect("the goal's root is created");
    assert_eq!(
        task(&fx).await.last_refusal.map(|refusal| refusal.reason),
        Some(AgentAssignmentRefusalReason::AgentNotInstantiated),
        "the root's own run waits for its agent"
    );

    let due_at = 10_000;
    let binding = fx.schedule_wake(due_at, ScheduleRevision::INITIAL).await;
    fx.clock.store(due_at + 1_000, Ordering::SeqCst);
    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the scan pass runs");
    assert!(
        matches!(
            &scan.outcomes[..],
            [AgentWakeScanOutcome::Dispositioned { disposition, .. }] if disposition.is_admission()
        ),
        "the occurrence is admitted: {:?}",
        scan.outcomes
    );
    let (_, epoch_run) = epoch_scopes_for(binding.wake_id());
    let epoch_child = AgentEscrowChildId::for_run(epoch_run.run()).expect("the child id derives");
    let admitted = task(&fx).await;
    assert_eq!(
        admitted
            .escrow
            .child(&epoch_child)
            .expect("the epoch's escrow is out")
            .allocated()
            .tokens,
        Some(1_000),
        "the epoch holds every token"
    );
    assert_eq!(
        admitted.escrow.available(AgentBudgetDimension::ToolCalls),
        Some(0)
    );

    agent(&fx, tool_calls(0)).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let refused = task(&fx).await;
    assert!(
        refused.assignment.is_none(),
        "the root's run is not assigned"
    );
    let last = refused
        .last_refusal
        .clone()
        .expect("the refusal is recorded");
    assert_eq!(last.reason, AgentAssignmentRefusalReason::BudgetUnavailable);
    assert!(
        last.detail.contains("the tokens budget"),
        "the tokens refuse the run: {}",
        last.detail
    );
    assert_eq!(goal_of(&refused).wait(), None, "the goal is not parked");
    assert_eq!(goal_of(&refused).status(), AgentGoalStatus::Active);
}

// ---------------------------------------------------------------------------
// A board claim
// ---------------------------------------------------------------------------

const TEAM: &str = "support-team";
const LEADER: &str = "lead";
const MEMBER: &str = "worker-a";

fn team_scope() -> AgentTeamScope {
    AgentTeamScope::new(
        tenant(),
        AgentTeamId::new(TEAM).expect("the team id is valid"),
    )
    .expect("the team scope is valid")
}

fn member() -> AgentId {
    AgentId::new(MEMBER).expect("the member id is valid")
}

fn team_operation(discriminator: &str) -> AgentOperationId {
    AgentOperationId::new(AgentOperationKind::TeamClaim, [TENANT, TEAM, discriminator])
        .expect("the operation id derives")
}

/// A team whose one member may claim off its board under `budgets`, and the
/// fixture task under `definition` posted to the board.
async fn claimable_world(
    fx: &Fixture,
    budgets: AgentBudgetCeilings,
    definition: AgentTaskDefinition,
) {
    let mut member_envelope = envelope(budgets);
    member_envelope
        .coordination_capabilities
        .insert(AgentCoordinationCapabilityKind::Team);
    fx.instantiate_agent_with_envelope_at(
        AgentScope::new(tenant(), member()).expect("the member scope is valid"),
        member_envelope,
    )
    .await;
    fx.apply_team_command_at(
        &team_scope(),
        AgentTeamEntityCommand::Create {
            operation_id: team_operation("create"),
            creation: Box::new(AgentTeamCreation {
                leader: AgentId::new(LEADER).expect("the leader id is valid"),
                root_goal: AgentGoalId::new("quarterly-support").expect("the goal id is valid"),
                policy: AgentTeamPolicy::new(AgentRevisionNumber::INITIAL),
                members: BTreeMap::from([(member(), BTreeSet::new())]),
            }),
        },
    )
    .await
    .expect("the team creates");
    fx.apply_task_command_at(
        &task_scope(),
        AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, task_scope().task().as_str(), "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(AgentTaskCreation {
                definition,
                input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                    .expect("the input is inline-bounded"),
                assignee: None,
                team: Some(AgentTeamId::new(TEAM).expect("the team id is valid")),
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
        },
    )
    .await
    .expect("the board task creates");
    fx.apply_team_command_at(
        &team_scope(),
        AgentTeamEntityCommand::PostTask {
            operation_id: team_operation("post"),
            task: task_scope().task().clone(),
            posted_by: member(),
        },
    )
    .await
    .expect("the post applies");
}

/// The claiming agent's figures bind the run its claim is assigned.
#[tokio::test]
async fn a_team_claim_is_bound_by_the_claiming_agent() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    Box::pin(claimable_world(
        &fx,
        tool_calls(3),
        definition(tool_calls(30)),
    ))
    .await;

    fx.apply_team_command_at(
        &team_scope(),
        AgentTeamEntityCommand::Claim {
            operation_id: team_operation("claim"),
            task: task_scope().task().clone(),
            member: member(),
            expected_epoch: 0,
        },
    )
    .await
    .expect("the claim applies");
    fx.settle_team_at(&team_scope())
        .await
        .expect("the team settles");
    for _ in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }

    let assignment = fx
        .task_snapshot()
        .await
        .assignment
        .expect("the claim assigned the task");
    assert_eq!(assignment.agent, member());
    let claimed = AgentRunScope::new(
        tenant(),
        member(),
        run_id_for_assignment(task_scope().task(), generation(1)).expect("the run id derives"),
    )
    .expect("the run scope is valid");
    assert_eq!(
        tool_calls_of(&fx, &claimed).await,
        Some(3),
        "the claimed run holds the claiming agent's figure"
    );
}

// ---------------------------------------------------------------------------
// An epoch's run
// ---------------------------------------------------------------------------

/// The epoch's agent binds the epoch's run, under an epoch budget wider than
/// the agent (review focus 2). The epoch's ledger is seeded from the goal's
/// grant of the wake policy's budget, not from its own definition, so it
/// records a cap and is stamped 3.
#[tokio::test]
async fn an_epoch_run_is_bound_by_its_agent_under_a_wider_epoch_budget() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    agent(&fx, tool_calls(5)).await;
    let mut budget = AgentBudgetAllocation::unbounded();
    budget.set(AgentBudgetDimension::ModelCalls, Some(8));
    budget.set(AgentBudgetDimension::ToolCalls, Some(50));
    let policy = AgentWakePolicy::new([AgentWakeTriggerKind::DurableTimer], budget, Some(60_000))
        .expect("the wake policy is valid");
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(policy),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the goal's control task is created");

    let due_at = 10_000;
    let binding = fx.schedule_wake(due_at, ScheduleRevision::INITIAL).await;
    fx.clock.store(due_at + 1_000, Ordering::SeqCst);
    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the scan pass runs");
    assert!(
        matches!(
            &scan.outcomes[..],
            [AgentWakeScanOutcome::Dispositioned { disposition, .. }] if disposition.is_admission()
        ),
        "the occurrence is admitted: {:?}",
        scan.outcomes
    );
    let (epoch, run) = epoch_scopes_for(binding.wake_id());
    for _round in 0..16 {
        if exists(&fx, &run).await {
            break;
        }
        for scope in [task_scope(), epoch.clone()] {
            fx.settle_task_at(&scope).await.expect("the task settles");
        }
    }

    assert_eq!(
        tool_calls_of(&fx, &run).await,
        Some(5),
        "the epoch's run holds its agent's figure"
    );
    let record = fx
        .tasks
        .load(&epoch.persistence_id())
        .await
        .expect("the epoch task loads")
        .expect("the epoch task exists");
    let stored = serde_json::to_value(&record.state).expect("the epoch task serializes");
    let ledger = &stored["task"]["escrow"];
    assert_eq!(
        ledger["allocation"]["tool_calls"],
        json!(50),
        "the epoch's ledger holds the epoch budget"
    );
    assert_eq!(ledger["schema_version"], json!(3));
}

// ---------------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------------

/// The assignment's grant is decided once, and its envelope carries it: a
/// re-driven assignment delivers the same bound grant (design case 12),
/// whether the first delivery was lost before the run accepted it or after.
#[tokio::test]
async fn a_redelivered_assignment_carries_the_same_bound_grant() {
    let bound = AgentBudgetGrant::new(
        AgentBudgetAllocation {
            tool_calls: Some(4),
            ..AgentBudgetAllocation::unbounded()
        },
        AgentBudgetLimits {
            max_wall_clock_millis: Some(30_000),
            ..AgentBudgetLimits::unbounded()
        },
    );
    for fault in [ExchangeFault::LoseEnvelope, ExchangeFault::LoseReply] {
        let fx = Fixture::new(ScriptedDispatcher::new());
        agent(
            &fx,
            AgentBudgetCeilings {
                max_tool_calls: Some(4),
                max_wall_clock_millis: Some(30_000),
                ..AgentBudgetCeilings::unbounded()
            },
        )
        .await;
        fx.run_transport.inject(fault);
        fx.create_task_with(definition(AgentBudgetCeilings {
            max_tool_calls: Some(50),
            max_wall_clock_millis: Some(60_000),
            ..AgentBudgetCeilings::unbounded()
        }))
        .await;

        let operation_id =
            assignment_operation_id(&task_scope(), generation(1)).expect("the id derives");
        let state = stored_state(&fx).await;
        let pending = state
            .exchange_journal()
            .pending_exchange(&operation_id)
            .unwrap_or_else(|| panic!("{fault:?}: the assignment is still owed"));
        let assignment: AgentRunAssignment = pending
            .envelope()
            .payload()
            .decode(AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE)
            .expect("the stored assignment decodes");
        assert_eq!(
            assignment.budget, bound,
            "{fault:?}: the stored envelope carries the bound grant"
        );
        let before = fx.run_snapshot().await.map(|run| run.budget);

        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        assert!(
            stored_state(&fx)
                .await
                .exchange_journal()
                .pending_exchange(&operation_id)
                .is_none(),
            "{fault:?}: the re-drive delivered the assignment"
        );
        let run = fx.run_snapshot().await.expect("the run accepted");
        assert_eq!(*run.budget.allocation(), bound.allocation, "{fault:?}");
        assert_eq!(*run.budget.limits(), bound.limits, "{fault:?}");
        assert_eq!(
            before.is_some(),
            matches!(fault, ExchangeFault::LoseReply),
            "{fault:?}: the run had accepted before the re-drive only when the reply was lost"
        );
        if let Some(before) = before {
            assert_eq!(
                run.budget, before,
                "{fault:?}: the re-delivery leaves the run's grant unchanged"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// The deployment's cap (issue #305)
// ---------------------------------------------------------------------------

/// Ceilings that bound cost alone.
fn cost(limit: u64) -> AgentBudgetCeilings {
    AgentBudgetCeilings {
        max_cost_micros: Some(limit),
        ..AgentBudgetCeilings::unbounded()
    }
}

/// A work gate that starts every run under `ceilings`.
fn capping(ceilings: AgentBudgetCeilings) -> Arc<ScriptedWorkGate> {
    ScriptedWorkGate::new(ScriptedWorkAnswer::Start(ceilings))
}

/// The escrow key of the run `number`.
fn child_of(number: u64) -> AgentEscrowChildId {
    AgentEscrowChildId::for_run(run_of(number).run()).expect("the child id derives")
}

/// The cost `run` holds.
async fn cost_of(fx: &Fixture, run: &AgentRunScope) -> Option<u64> {
    grant_of(fx, run)
        .await
        .allocation()
        .get(AgentBudgetDimension::Cost)
}

/// A run under an agent and a task that set no cost limit takes the
/// deployment's figure, in its grant and in the cap its escrow records, and
/// the deployment's elapsed limit as well (the host's proof 4).
#[tokio::test]
async fn a_run_with_no_cost_limit_takes_the_deployments_cap() {
    let gate = capping(AgentBudgetCeilings {
        max_cost_micros: Some(300),
        max_wall_clock_millis: Some(30_000),
        ..AgentBudgetCeilings::unbounded()
    });
    let fx = Fixture::new(ScriptedDispatcher::new()).with_work_gate(gate.clone());
    agent(&fx, AgentBudgetCeilings::unbounded()).await;
    fx.create_task_with(definition(AgentBudgetCeilings::unbounded()))
        .await;

    assert_eq!(cost_of(&fx, &run_of(1)).await, Some(300));
    assert_eq!(
        grant_of(&fx, &run_of(1))
            .await
            .limits()
            .max_wall_clock_millis,
        Some(30_000),
        "the deployment's elapsed limit binds the run too"
    );
    let task = task(&fx).await;
    let escrow = task
        .escrow
        .child(&child_of(1))
        .expect("the run's escrow is out");
    assert_eq!(
        escrow.cap(),
        Some(&AgentBudgetAllocation {
            cost_micros: Some(300),
            ..AgentBudgetAllocation::unbounded()
        })
    );
    assert_eq!(
        escrow.cap_bound_by(AgentBudgetDimension::Cost),
        AgentRunCapBinder::Deployment
    );
    assert_eq!(gate.requests()[0].origin, AgentWorkOrigin::Root);
}

/// An agent that caps cost below the deployment keeps its own figure, and the
/// cap is its own: the escrow records no binder for it.
#[tokio::test]
async fn a_lower_limit_of_its_own_keeps_its_own_figure() {
    let fx = Fixture::new(ScriptedDispatcher::new()).with_work_gate(capping(cost(300)));
    agent(&fx, cost(100)).await;
    fx.create_task_with(definition(AgentBudgetCeilings::unbounded()))
        .await;

    assert_eq!(cost_of(&fx, &run_of(1)).await, Some(100));
    let task = task(&fx).await;
    let escrow = task
        .escrow
        .child(&child_of(1))
        .expect("the run's escrow is out");
    assert_eq!(
        escrow
            .cap()
            .and_then(|cap| cap.get(AgentBudgetDimension::Cost)),
        Some(100)
    );
    assert_eq!(
        escrow.cap_bound_by(AgentBudgetDimension::Cost),
        AgentRunCapBinder::Agent
    );
    let stored = stored_task(&fx).await;
    assert!(
        stored["task"]["escrow"]["outstanding"][RUN_KEY]
            .get("cap_bound_by")
            .is_none(),
        "the agent's own cap needs no record of whose it is"
    );
}

/// A task held while the deployment changes its cap takes the cap in force
/// when it is started, with nothing republished (the host's proof 4).
#[tokio::test]
async fn a_task_waiting_while_the_cap_changes_takes_the_new_cap() {
    let gate = ScriptedWorkGate::new(ScriptedWorkAnswer::Hold("monthly-allowance".into()));
    let fx = Fixture::new(ScriptedDispatcher::new()).with_work_gate(gate.clone());
    agent(&fx, AgentBudgetCeilings::unbounded()).await;
    fx.create_task_with(definition(AgentBudgetCeilings::unbounded()))
        .await;
    assert!(task(&fx).await.assignment.is_none(), "the task is held");

    gate.answer(ScriptedWorkAnswer::Start(cost(200)));
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    let task = task(&fx).await;
    let escrow = task
        .escrow
        .child(&child_of(1))
        .expect("the run's escrow is out");
    assert_eq!(escrow.allocated().cost_micros, Some(200));
    assert_eq!(
        escrow.cap_bound_by(AgentBudgetDimension::Cost),
        AgentRunCapBinder::Deployment
    );
    assert_eq!(cost_of(&fx, &run_of(1)).await, Some(200));
}

/// Drives a goal task whose run makes one tool call and asks for a second,
/// under an agent with `agent` ceilings and a cap of one tool call, the
/// agent's, the deployment's or both, until the run has stopped at that cap.
/// Returns the stopped task.
async fn stop_at_the_cap(fx: &Fixture, agent: AgentBudgetCeilings) -> AgentTask {
    call_the_tool(fx, 3);
    create_goal_task(
        fx,
        agent,
        definition(tool_calls(20)),
        tool_call_allocation(20),
    )
    .await;
    assert_eq!(
        end_the_run_on_its_budget(fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    let stopped = task(fx).await;
    assert_eq!(stopped.agent_cap_stop, Some(generation(1)));
    assert_eq!(
        goal_of(&stopped).wait(),
        None,
        "the goal's policy is not asked"
    );
    assert_eq!(goal_of(&stopped).status(), AgentGoalStatus::Active);
    assert_eq!(
        stopped.escrow.available(AgentBudgetDimension::ToolCalls),
        Some(19),
        "the task's ledger had more to give"
    );
    stopped
}

/// A run stopped at a cap the deployment set says so: the task, its
/// snapshot and its goal-view node all say the deployment bound it, and the
/// goal's policy is not asked (the host's proof 4). That holds under an
/// agent with no tool-call limit and under one whose limit is wider than the
/// deployment's: its top-ups are held to the deployment's one call either
/// way.
#[tokio::test]
async fn a_stop_at_the_deployments_cap_says_the_deployment_bound_it() {
    for agent in [AgentBudgetCeilings::unbounded(), tool_calls(5)] {
        let fx = tool_world().with_work_gate(capping(tool_calls(1)));
        let stopped = stop_at_the_cap(&fx, agent).await;
        assert_eq!(
            stopped.cap_stop_bound_by,
            Some(AgentRunCapBinder::Deployment),
            "{agent:?}"
        );
        assert_eq!(
            stopped.escrow.consumed().tool_calls,
            1,
            "{agent:?}: the run made the deployment's one call and no more"
        );

        let (snapshot, node) = read_surfaces(&fx).await;
        assert_eq!(snapshot.agent_cap_stop, Some(generation(1)));
        assert_eq!(
            snapshot.cap_stop_bound_by,
            Some(AgentRunCapBinder::Deployment)
        );
        assert_eq!(node.agent_cap_stop, Some(generation(1)));
        assert_eq!(node.cap_stop_bound_by, Some(AgentRunCapBinder::Deployment));

        settle_the_task(&fx).await;
        assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;
        let (snapshot, node) = read_surfaces(&fx).await;
        assert_eq!(
            (snapshot.cap_stop_bound_by, node.cap_stop_bound_by),
            (
                Some(AgentRunCapBinder::Deployment),
                Some(AgentRunCapBinder::Deployment)
            ),
            "{agent:?}: the ended task still says whose cap it was"
        );
    }
}

/// The agent and the deployment both allow one tool call: the stop says both
/// bound it, since widening either alone would not have helped.
#[tokio::test]
async fn a_stop_at_equal_figures_says_both_bound_it() {
    let fx = tool_world().with_work_gate(capping(tool_calls(1)));
    let stopped = stop_at_the_cap(&fx, tool_calls(1)).await;
    assert_eq!(stopped.cap_stop_bound_by, Some(AgentRunCapBinder::Both));

    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.cap_stop_bound_by, Some(AgentRunCapBinder::Both));
    assert_eq!(node.cap_stop_bound_by, Some(AgentRunCapBinder::Both));
}

/// With no gate the agent's cap stops the run, as before: the surfaces say
/// the agent bound it, and the record carries no binder, so it is exactly the
/// record an earlier build wrote.
#[tokio::test]
async fn a_stop_at_the_agents_cap_still_says_the_agent() {
    let fx = tool_world();
    let stopped = stop_at_the_cap(&fx, tool_calls(1)).await;
    assert_eq!(stopped.cap_stop_bound_by, None);

    let (snapshot, node) = read_surfaces(&fx).await;
    assert_eq!(snapshot.cap_stop_bound_by, Some(AgentRunCapBinder::Agent));
    assert_eq!(node.cap_stop_bound_by, Some(AgentRunCapBinder::Agent));
    let stored = stored_task(&fx).await;
    assert_eq!(stored["task"]["agent_cap_stop"], json!(1));
    assert!(
        stored["task"].get("cap_stop_bound_by").is_none(),
        "the agent's stop is stored as before: {}",
        stored["task"]
    );
}

/// A handoff's target is asked as such, and its run takes the deployment's
/// cap (the host's proof 2).
#[tokio::test]
async fn a_handoffs_target_takes_the_deployments_cap() {
    let gate = ScriptedWorkGate::starting();
    gate.answer_for(
        AgentWorkOrigin::HandoffTarget,
        ScriptedWorkAnswer::Start(tool_calls(1)),
    );
    let fx = Box::pin(hand_off_in(
        handoff_world().with_work_gate(gate.clone()),
        tool_calls(8),
        AgentBudgetCeilings::unbounded(),
        20,
    ))
    .await;

    assert_transferred(&fx).await;
    assert_eq!(tool_calls_of(&fx, &run_scope()).await, Some(8));
    assert_eq!(
        tool_calls_of(&fx, &handoff_target_run_scope()).await,
        Some(1),
        "the target's run holds the deployment's figure"
    );
    assert!(gate
        .requests()
        .iter()
        .any(|request| request.origin == AgentWorkOrigin::HandoffTarget));
}

/// A board claim's run takes the deployment's cap where it is below the
/// claiming agent's, and the gate is asked about it as a team claim (issue
/// #314).
#[tokio::test]
async fn a_team_claims_run_takes_the_deployments_cap() {
    let gate = ScriptedWorkGate::starting();
    gate.answer_for(
        AgentWorkOrigin::TeamClaim,
        ScriptedWorkAnswer::Start(tool_calls(1)),
    );
    let fx = Fixture::new(ScriptedDispatcher::new()).with_work_gate(gate.clone());
    Box::pin(claimable_world(
        &fx,
        tool_calls(3),
        definition(tool_calls(30)),
    ))
    .await;

    fx.apply_team_command_at(
        &team_scope(),
        AgentTeamEntityCommand::Claim {
            operation_id: team_operation("claim"),
            task: task_scope().task().clone(),
            member: member(),
            expected_epoch: 0,
        },
    )
    .await
    .expect("the claim applies");
    fx.settle_team_at(&team_scope())
        .await
        .expect("the team settles");
    for _ in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }

    let claimed = AgentRunScope::new(
        tenant(),
        member(),
        run_id_for_assignment(task_scope().task(), generation(1)).expect("the run id derives"),
    )
    .expect("the run scope is valid");
    assert_eq!(
        tool_calls_of(&fx, &claimed).await,
        Some(1),
        "the claimed run holds the deployment's figure"
    );
    assert!(gate.requests().iter().any(|request| {
        request.origin == AgentWorkOrigin::TeamClaim && request.agent == member()
    }));
}

/// An epoch's run takes the deployment's cap where it is below its agent's,
/// and the gate is asked about it as an epoch (issue #314). The occurrence is
/// admitted by the wake scanner, whose delivery is wired with the gate as
/// every other driver is. The delivery itself is never asked here: the root
/// it delivers to decides no assignment, and the epoch's is decided where its
/// creation is delivered, through the exchange transport.
#[tokio::test]
async fn an_epoch_run_takes_the_deployments_cap() {
    let gate = ScriptedWorkGate::starting();
    gate.answer_for(
        AgentWorkOrigin::Epoch,
        ScriptedWorkAnswer::Start(tool_calls(2)),
    );
    let fx = Fixture::new(ScriptedDispatcher::new()).with_work_gate(gate.clone());
    agent(&fx, tool_calls(5)).await;
    let mut budget = AgentBudgetAllocation::unbounded();
    budget.set(AgentBudgetDimension::ModelCalls, Some(8));
    budget.set(AgentBudgetDimension::ToolCalls, Some(50));
    let policy = AgentWakePolicy::new([AgentWakeTriggerKind::DurableTimer], budget, Some(60_000))
        .expect("the wake policy is valid");
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(policy),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the goal's control task is created");

    let due_at = 10_000;
    let binding = fx.schedule_wake(due_at, ScheduleRevision::INITIAL).await;
    fx.clock.store(due_at + 1_000, Ordering::SeqCst);
    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the scan pass runs");
    assert!(
        matches!(
            &scan.outcomes[..],
            [AgentWakeScanOutcome::Dispositioned { disposition, .. }] if disposition.is_admission()
        ),
        "the occurrence is admitted: {:?}",
        scan.outcomes
    );
    let (epoch, run) = epoch_scopes_for(binding.wake_id());
    for _round in 0..16 {
        if exists(&fx, &run).await {
            break;
        }
        for scope in [task_scope(), epoch.clone()] {
            fx.settle_task_at(&scope).await.expect("the task settles");
        }
    }

    assert_eq!(
        tool_calls_of(&fx, &run).await,
        Some(2),
        "the epoch's run holds the deployment's figure"
    );
    assert!(gate
        .requests()
        .iter()
        .any(|request| request.origin == AgentWorkOrigin::Epoch && request.task == epoch));
}

/// A task that retries after its run failed asks the gate again, as root
/// work, and the new run takes the cap in force then, not the first run's
/// (review focus 4).
#[tokio::test]
async fn a_retry_after_a_failed_run_is_asked_again_and_takes_the_cap_in_force() {
    let gate = capping(cost(300));
    let fx = the_first_run_fails().with_work_gate(gate.clone());
    agent(&fx, AgentBudgetCeilings::unbounded()).await;
    fx.create_task_with(
        definition(AgentBudgetCeilings::unbounded()).with_limits(
            AgentTaskLimits::new()
                .with_max_assignments(3)
                .with_max_run_retries(1),
        ),
    )
    .await;
    assert_eq!(cost_of(&fx, &run_of(1)).await, Some(300));

    gate.answer(ScriptedWorkAnswer::Start(cost(200)));
    let asked = gate.calls();
    Box::pin(drive_to_rest(&fx, &[run_of(1), run_of(2)])).await;

    let task = task(&fx).await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!((task.assignments, task.run_retries), (2, 1));
    assert_eq!(cost_of(&fx, &run_of(2)).await, Some(200));
    let requests = gate.requests();
    assert!(requests.len() > asked, "the retry asks the gate again");
    assert!(requests[asked..]
        .iter()
        .all(|request| request.origin == AgentWorkOrigin::Root));
}

/// A deployment that starts a run with no cost to spend starts it, and its
/// first model call is stopped at the deployment's cap before it goes out
/// (review focus 2): nothing is spent past the figure, and the record says
/// whose cap it was.
#[tokio::test]
async fn a_zero_cost_start_stops_the_run_at_its_first_model_call() {
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(proposing_turn()))
        .with_work_gate(capping(cost(0)));
    agent(&fx, AgentBudgetCeilings::unbounded()).await;
    fx.create_task_with(definition(AgentBudgetCeilings::unbounded()))
        .await;
    assert!(
        task(&fx).await.last_refusal.is_none(),
        "the run is started, not refused"
    );
    assert_eq!(cost_of(&fx, &run_of(1)).await, Some(0));

    fx.pump().await.expect("the run comes to rest");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed);
    match run.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => {
            assert_eq!(exhaustion.dimension, AgentBudgetDimension::Cost);
            assert_eq!(exhaustion.limit, 0, "the deployment's figure");
        }
        other => panic!("the run ends out of cost, not {other:?}"),
    }
    assert_eq!(fx.dispatcher.model_calls(), 0, "the call never went out");
    let task = task(&fx).await;
    assert_eq!(task.agent_cap_stop, Some(generation(1)));
    assert_eq!(task.cap_stop_bound_by, Some(AgentRunCapBinder::Deployment));
    assert_eq!(task.escrow.consumed().cost_micros, 0);
}

/// The deployment's cap and its attribution are additive fields an earlier
/// build ignores, so neither stamps the task's record: it keeps version 1
/// while its run's escrow says whose cap it holds, and after the run stops
/// there.
#[tokio::test]
async fn a_capped_runs_record_is_not_stamped() {
    let fx = tool_world().with_work_gate(capping(tool_calls(1)));
    call_the_tool(&fx, 3);
    create_goal_task(
        &fx,
        AgentBudgetCeilings::unbounded(),
        definition(tool_calls(20)),
        tool_call_allocation(20),
    )
    .await;
    let stored = stored_task(&fx).await;
    assert_eq!(stored["schema_version"], json!(1));
    assert_eq!(
        stored["task"]["escrow"]["outstanding"][RUN_KEY]["cap_bound_by"],
        json!({ "tool-calls": "deployment" })
    );

    assert_eq!(
        end_the_run_on_its_budget(&fx, 1).await,
        AgentBudgetDimension::ToolCalls
    );
    let stored = stored_task(&fx).await;
    assert_eq!(stored["schema_version"], json!(1));
    assert_eq!(stored["task"]["cap_stop_bound_by"], json!("deployment"));
}

/// The settle pass predicts the decision from the request the deployment's
/// cap narrows too. The task's ledger holds no tool calls: under an
/// unbounded start the run is refused, once. When the deployment caps tool
/// calls at zero, the run asks for none, and the next pass assigns it; a
/// prediction from the agent's figure alone would still see the refusal on
/// record, and skip the decision.
#[tokio::test]
async fn the_settle_pass_predicts_the_decision_under_the_deployments_cap() {
    let gate = ScriptedWorkGate::starting();
    let fx = Fixture::new(ScriptedDispatcher::new()).with_work_gate(gate.clone());
    agent(&fx, AgentBudgetCeilings::unbounded()).await;
    fx.create_task_with(definition(tool_calls(0))).await;
    let refused = task(&fx).await;
    assert_eq!(
        refused.last_refusal.map(|refusal| refusal.reason),
        Some(AgentAssignmentRefusalReason::BudgetUnavailable)
    );
    assert_eq!(refusals(&fx).await, 1);

    gate.answer(ScriptedWorkAnswer::Start(tool_calls(0)));
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let assigned = task(&fx).await;
    assert!(
        assigned.assignment.is_some(),
        "the pass decides, and assigns"
    );
    assert!(assigned.last_refusal.is_none());
    assert_eq!(tool_calls_of(&fx, &run_scope()).await, Some(0));
}
