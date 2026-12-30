//! A run that ends in the middle of a turn is charged for that turn's model
//! call (issue #357).
//!
//! A turn is charged when it is recorded. A run that ended before that was
//! never charged for it: neither its own totals nor its task's ledger held
//! what the model call used. The end charges it now, once, and leaves alone a
//! turn already charged. An end for time while the run waits on a workflow is
//! in `workflow_cost.rs`, and what a retry may still spend is in
//! `failed_run_retries.rs`.
//!
//! Every entity is rebuilt from its store on every call, so each step below is
//! already a restart.

mod common;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use common::*;
use rakka_agent::testkit::{sweep_crash_points, ScriptedDispatcher};
use rakka_agent::{
    load_agent_run_state, load_agent_task_state, AgentBudgetAllocation, AgentBudgetCeilings,
    AgentLoopPhase, AgentModelTurn, AgentModelUsage, AgentOperationId, AgentOperationKind,
    AgentRun, AgentRunEffectKind, AgentRunEffectStatus, AgentRunEntityCommand, AgentRunStatus,
    AgentSchemaPolicy, AgentTaskContent, AgentTaskDefinition,
};
use serde_json::json;

const TOOL: &str = "lookup";

/// What every model turn here bills: 15 tokens, 3 in cost.
const TURN: AgentModelUsage = AgentModelUsage {
    input_tokens: 10,
    output_tokens: 5,
    cost_micros: 3,
    cached_input_tokens: None,
    reasoning_tokens: None,
};

/// What `turns` turns come to, in tokens and cost.
const fn turns(turns: u64) -> (u64, u64) {
    (15 * turns, 3 * turns)
}

/// A turn that calls the tool, then one that proposes the result.
fn two_turns() -> ScriptedDispatcher {
    ScriptedDispatcher::new()
        .with_turn(calling(TOOL, json!({ "n": 1 })).with_usage(TURN))
        .with_turn(proposing_turn().with_usage(TURN))
        .with_tool_result(
            TOOL,
            AgentTaskContent::inline(json!({ "found": true }))
                .expect("the result is inline-bounded"),
        )
}

async fn started(dispatcher: ScriptedDispatcher, definition: AgentTaskDefinition) -> Fixture {
    let fx = Fixture::new(dispatcher);
    fx.instantiate_agent().await;
    fx.create_task_with(definition).await;
    fx
}

async fn stored_run(fx: &Fixture) -> Option<AgentRun> {
    load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run's record reads")
        .and_then(|state| state.run().cloned())
}

async fn the_run(fx: &Fixture) -> AgentRun {
    stored_run(fx).await.expect("the run was assigned")
}

/// What the run was charged, in tokens and cost.
fn charged(run: &AgentRun) -> (u64, u64) {
    let consumed = run.loop_state.budget().consumption();
    (consumed.tokens, consumed.cost_micros)
}

/// What the task's ledger holds as spent, in tokens and cost.
async fn ledger(fx: &Fixture) -> (u64, u64) {
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let state = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the task's record reads")
        .expect("the task's record exists");
    let consumed = *state
        .task()
        .expect("the task was created")
        .escrow
        .consumed();
    (consumed.tokens, consumed.cost_micros)
}

/// Settles the run, which sends the calls it owes and answers none.
async fn settle(fx: &Fixture) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
}

/// Answers the run's one call of `kind`, and no other.
async fn answer(fx: &Fixture, kind: AgentRunEffectKind) {
    let effect = the_run(fx)
        .await
        .loop_state
        .effects()
        .iter()
        .find(|effect| effect.kind() == kind)
        .cloned()
        .expect("the run holds the call");
    let command = AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect
            .result_operation_id(&run_scope())
            .expect("the operation id derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: effect.attempts.saturating_add(1),
        fence: 0,
        outcome: Box::new(Box::pin(fx.dispatcher.answer(&effect)).await),
    };
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .expect("the answer is taken");
}

/// A person cancels the run itself.
async fn cancel(fx: &Fixture) -> Result<(), String> {
    let mut run = fx.run();
    run.recover(fx.now())
        .await
        .map_err(|error| error.code().to_string())?;
    let command = AgentRunEntityCommand::Cancel {
        operation_id: AgentOperationId::for_agent(
            AgentOperationKind::Cancellation,
            &agent_scope(),
            "stop",
        )
        .expect("the operation id derives"),
        reason: "operator".to_string(),
    };
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .map(drop)
        .map_err(|error| error.code().to_string())
}

/// The run ended in `status` and was charged for `count` turns, and its task's
/// ledger holds the same.
async fn assert_ended_charged(fx: &Fixture, status: AgentRunStatus, count: u64) {
    let run = the_run(fx).await;
    assert_eq!(run.status, status);
    assert_eq!(charged(&run), turns(count), "the run's own totals");
    assert_eq!(ledger(fx).await, turns(count), "the task's ledger");
}

#[tokio::test]
async fn a_run_cancelled_with_a_tool_call_out_is_charged_its_turn() {
    let fx = started(two_turns(), task_definition()).await;
    settle(&fx).await;
    answer(&fx, AgentRunEffectKind::ModelCall).await;
    assert_eq!(
        the_run(&fx).await.loop_state.phase(),
        AgentLoopPhase::AwaitingTools
    );

    cancel(&fx).await.expect("the cancel is taken");
    fx.pump().await.expect("the run comes to rest");
    assert_ended_charged(&fx, AgentRunStatus::Cancelled, 1).await;
}

/// The run waits for the model call it had sent, so the answer still lands and
/// is charged.
#[tokio::test]
async fn a_run_cancelled_with_its_model_call_out_is_charged_the_answer() {
    let fx = started(two_turns(), task_definition()).await;
    settle(&fx).await;
    cancel(&fx).await.expect("the cancel is taken");
    assert_eq!(the_run(&fx).await.status, AgentRunStatus::Cancelling);

    fx.pump().await.expect("the run comes to rest");
    assert_ended_charged(&fx, AgentRunStatus::Cancelled, 1).await;
}

#[tokio::test]
async fn a_run_whose_tool_call_failed_is_charged_its_turn() {
    let fx = started(
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })).with_usage(TURN))
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
        task_definition(),
    )
    .await;
    fx.pump().await.expect("the run comes to rest");
    assert_ended_charged(&fx, AgentRunStatus::Failed, 1).await;
}

/// The model asks for two calls and the run has one left, so it ends before
/// either is sent.
#[tokio::test]
async fn a_run_out_of_tool_calls_is_charged_its_turn() {
    let mut turn: AgentModelTurn = calling(TOOL, json!({ "n": 1 })).with_usage(TURN);
    let mut second = turn.tool_calls[0].clone();
    second.call_id = rakka_agent::AgentToolCallId::new("call-2").expect("the call id is valid");
    turn.tool_calls.push(second);
    let fx = started(
        ScriptedDispatcher::new().with_turn(turn),
        task_definition().with_budgets(AgentBudgetCeilings {
            max_tool_calls: Some(1),
            ..AgentBudgetCeilings::unbounded()
        }),
    )
    .await;
    fx.pump().await.expect("the run comes to rest");
    assert_ended_charged(&fx, AgentRunStatus::Failed, 1).await;
}

/// Nothing goes wrong here. The turn that hands the task over is never
/// recorded, because the run ends when the target accepts. The task gives each
/// run a share of its budget, so it can pay for the target's.
#[tokio::test]
async fn a_run_that_hands_its_task_over_is_charged_the_turn_that_did() {
    let fx = Fixture::new(
        ScriptedDispatcher::new().with_turn(
            calling(
                HANDOFF_TOOL,
                json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
            )
            .with_usage(TURN),
        ),
    )
    .with_delegation(handoff_config());
    let _ = fx
        .dispatcher
        .clone()
        .with_a2a_handoff_executor(ApplyingHandoffExecutor::over(&fx));
    fx.instantiate_agent().await;
    fx.instantiate_agent_at(handoff_target_scope()).await;
    let definition = task_definition()
        .with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(12),
            ..AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(AgentBudgetAllocation {
            loop_iterations: Some(3),
            ..AgentBudgetAllocation::unbounded()
        });
    fx.apply_task_command(goal_task_creation_command(
        definition,
        goal_spec_draft(goal_spec_with_handoff(), true),
    ))
    .await
    .expect("the goal task is created");

    for _round in 0..16 {
        fx.pump().await.expect("the source run comes to rest");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        if the_run(&fx).await.status.is_terminal() {
            break;
        }
    }
    fx.pump().await.expect("the source run reports its spend");
    assert_ended_charged(&fx, AgentRunStatus::HandedOff, 1).await;
}

/// The owner is lost at each write of a run of two turns, and the run is
/// cancelled where that leaves it. Wherever that is, the run is charged for
/// each answer it took, once: never for a turn it had not asked for, and never
/// twice for one that was recorded and charged and not yet cleared away.
#[tokio::test]
async fn a_cancel_at_any_point_charges_each_turn_once() {
    let reference = started(two_turns(), task_definition()).await;
    reference.runs.reset_writes();
    reference.pump().await.expect("the run comes to rest");
    let writes = reference.runs.writes();
    assert_ended_charged(&reference, AgentRunStatus::Completed, 2).await;

    let recorded_and_held = Arc::new(Mutex::new(BTreeSet::new()));
    let seen = recorded_and_held.clone();
    sweep_crash_points(writes, |nth, point| {
        let seen = seen.clone();
        async move {
            let at = format!("{point:?} at write {nth}");
            let fx = started(two_turns(), task_definition()).await;
            fx.runs.crash_at(nth, point);
            let _ = fx.pump().await;
            fx.runs.assert_crash_fired(nth, point);
            fx.runs.survive();

            // How many answers the run has or will have, read before the
            // cancel from where the loop stands.
            let Some(run) = stored_run(&fx).await else {
                return;
            };
            let state = &run.loop_state;
            let this_turn = match state.phase() {
                AgentLoopPhase::PreparingContext => 0,
                // A call never sent is cancelled, and one that was sent is
                // waited for.
                AgentLoopPhase::AwaitingModel => u64::from(state.effects().iter().any(|effect| {
                    effect.kind() == AgentRunEffectKind::ModelCall
                        && effect.status == AgentRunEffectStatus::Ready
                })),
                _ => 1,
            };
            let expected = turns(state.turn() - 1 + this_turn);
            if state.phase() == AgentLoopPhase::DecidingContinuation
                && state.pending_turn().is_some()
            {
                seen.lock().expect("not poisoned").insert(state.turn());
            }

            if !run.status.is_terminal() {
                cancel(&fx)
                    .await
                    .unwrap_or_else(|error| panic!("{at}: {error}"));
            }
            fx.pump()
                .await
                .unwrap_or_else(|error| panic!("{at}: {error}"));
            let ended = the_run(&fx).await;
            assert!(ended.status.is_terminal(), "{at}: {}", ended.status);
            assert_eq!(charged(&ended), expected, "{at}: the run's own totals");
            assert_eq!(ledger(&fx).await, expected, "{at}: the task's ledger");
        }
    })
    .await;
    assert_eq!(
        *recorded_and_held.lock().expect("not poisoned"),
        BTreeSet::from([1, 2]),
        "the sweep cancelled each turn between its charge and its clearing"
    );
}

/// The owner is lost at each write of a run whose tool call fails, which
/// includes the write that ends the run and charges the turn. Whoever takes
/// the run over charges it once.
#[tokio::test]
async fn a_crash_while_a_run_fails_charges_its_turn_once() {
    let failing = || {
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })).with_usage(TURN))
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down")
    };
    let reference = started(failing(), task_definition()).await;
    reference.runs.reset_writes();
    reference.pump().await.expect("the run comes to rest");
    let writes = reference.runs.writes();

    sweep_crash_points(writes, |nth, point| async move {
        let at = format!("{point:?} at write {nth}");
        let fx = started(failing(), task_definition()).await;
        fx.runs.crash_at(nth, point);
        let _ = fx.pump().await;
        fx.runs.assert_crash_fired(nth, point);
        fx.runs.survive();

        fx.pump()
            .await
            .unwrap_or_else(|error| panic!("{at}: {error}"));
        let run = the_run(&fx).await;
        assert_eq!(run.status, AgentRunStatus::Failed, "{at}");
        assert_eq!(charged(&run), turns(1), "{at}: the run's own totals");
        assert_eq!(ledger(&fx).await, turns(1), "{at}: the task's ledger");
    })
    .await;
}
