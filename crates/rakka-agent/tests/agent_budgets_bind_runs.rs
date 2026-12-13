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
//! Every test drives real task, agent and run entities over durable stores.
//! Between them they cover each way a run is assigned: the first run, a retry
//! after the agent was republished, a handoff's target, a board claim and an
//! epoch's run.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use common::ended_run::{generation, run_of, stored_state, task_history, task_revision};
use common::*;
use rakka_agent::testkit::{DeterministicModelAdapter, ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    assignment_operation_id, load_agent_run_state, run_id_for_assignment,
    AgentAssignmentRefusalReason, AgentAuthorityEnvelope, AgentBudgetAllocation,
    AgentBudgetCeilings, AgentBudgetDimension, AgentBudgetGrant, AgentBudgetLimits,
    AgentCoordinationCapabilityKind, AgentDefinition, AgentDefinitionId, AgentEffectPolicies,
    AgentEffectSpec, AgentEntityCommand, AgentEntityReply, AgentEntityStore, AgentEscrowChildId,
    AgentExchangeState, AgentGoalId, AgentId, AgentModelTurn, AgentOperationId, AgentOperationKind,
    AgentRevisionNumber, AgentRunAssignment, AgentRunBudget, AgentRunEntityCommand, AgentRunScope,
    AgentRunStatus, AgentRunTerminalReason, AgentSchemaPolicy, AgentScope, AgentTask,
    AgentTaskContent, AgentTaskCreation, AgentTaskDefinition, AgentTaskEntityCommand,
    AgentTaskHandoffStatus, AgentTaskHistoryKind, AgentTaskLimits, AgentTaskStatus,
    AgentTeamCreation, AgentTeamEntityCommand, AgentTeamId, AgentTeamPolicy, AgentTeamScope,
    AgentToolCallId, AgentToolCallRequest, AgentToolId, AgentWakePolicy, AgentWakeScanOutcome,
    AgentWakeTriggerKind, InMemoryAgentRunEffectSink, ScheduleRevision,
    AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::AgentTimestampMillis;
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

/// A goal task whose run under the `source` agent hands off to the `target`
/// agent, driven until the transfer resolves.
async fn hand_off(
    source: AgentBudgetCeilings,
    target: AgentBudgetCeilings,
    tool_calls: u32,
) -> Fixture {
    let fx = Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn(handoff_turn())
            .with_turn(proposing_turn()),
    ))
    .with_delegation(handoff_config());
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
        if let Some(before) = before {
            assert_eq!(
                run.budget, before,
                "{fault:?}: the re-delivery leaves the run's grant unchanged"
            );
        }
    }
}
