//! No call a turn committed is sent past the run's deadline (issue #257).
//!
//! A turn checks the run's deadline when it commits its calls (#253's rule).
//! A call can still go out long after that: under a limit on calls at once
//! it can wait for a slot, behind its gate it waits for a person, and a
//! crash can leave it unsent until recovery. So the send step checks the
//! deadline before it sends any call a turn committed, in every run. Past
//! it, the step sends none of the calls it took, and ends the run
//! `BudgetExhausted { WallClock }` in that same transition: the calls it
//! never sent are cancelled where they stand, a gate of theirs closes, and
//! the end waits for a call still out.
//!
//! A call approved after the deadline is held to it like any other, and so
//! is one approved in time that then waited: part 3 of #257 ended the
//! exemption part 1 gave a late approval. A run with no limit on calls at
//! once is held to it too: a call its crash left unsent ends the run on
//! recovery instead of going out, as a limited run's does.
//!
//! The same step holds a call to the run's active-time limit
//! (`run_time_limits.rs`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{CrashPoint, DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    evaluation_operation_id, AgentApprovalDecision, AgentBudgetCeilings, AgentBudgetDimension,
    AgentCheckpointDecision, AgentCheckpointKind, AgentCheckpointStatus, AgentEffectPolicies,
    AgentEffectSpec, AgentExchangeRouter, AgentLoopState, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentRevisionNumber, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEffectStatus, AgentRunEntityCommand, AgentRunEntityReply,
    AgentRunError, AgentRunStatus, AgentRunTerminalReason, AgentSchemaPolicy, AgentTaskContent,
    AgentTaskDefinition, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    InMemoryAgentRunEffectSink, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentTimestampMillis, HumanCheckpointId, PrincipalRef};
use serde_json::json;

mod common;

use common::*;

/// The run's wall-clock limit. Far past anything a test does before it
/// moves the clock itself.
const RUN_MS: u64 = 10_000_000;

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

/// The fixture's task definition, for a run that may live [`RUN_MS`] under
/// `limit` calls at once, and has no other ceiling.
fn bounded(limit: Option<u32>) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_concurrent_effects: limit,
        max_wall_clock_millis: Some(RUN_MS),
        ..AgentBudgetCeilings::unbounded()
    })
}

fn tool(name: &str) -> AgentToolId {
    AgentToolId::new(name).expect("the tool id is valid")
}

/// The model's call of `tool`, under the call id `call-{tool}`.
fn call(name: &str) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(format!("call-{name}")).expect("the call id is valid"),
        tool(name),
        json!({}),
    )
    .expect("the tool call is bounded")
}

/// A model turn that calls every tool in `tools`, in that order.
fn calling(tools: &[&str]) -> AgentModelTurn {
    tools.iter().fold(
        AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text("Calling tools."),
        |turn, name| turn.with_tool_call(call(name)),
    )
}

/// A model turn that proposes an answer and calls nothing.
fn proposing() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "resolved" }))
                .expect("the proposal is inline-bounded"),
        )
}

/// Effect policies under which each of `tools` is a non-idempotent call,
/// and each of `gated` waits behind an approval.
fn policies(tools: &[&str], gated: &[&str]) -> AgentEffectPolicies {
    tools
        .iter()
        .fold(AgentEffectPolicies::new(), |policies, name| {
            let spec = AgentEffectSpec::non_idempotent();
            let spec = if gated.contains(name) {
                spec.with_checkpoint_required()
            } else {
                spec
            };
            policies
                .with_tool_spec(tool(name), spec)
                .expect("the tool spec is valid")
        })
}

/// A fixture whose model calls each of `tools` in its first turn and
/// proposes in its second, with `gated` behind an approval. No task yet.
fn fixture(tools: &[&str], gated: &[&str]) -> Fixture {
    let adapter = DeterministicModelAdapter::new()
        .with_turn_for(1, calling(tools))
        .with_turn_for(2, proposing());
    Fixture::with_sink(
        ScriptedDispatcher::with_adapter(adapter),
        InMemoryAgentRunEffectSink::new(),
        policies(tools, gated),
        Arc::new(AtomicU64::new(1)),
    )
}

/// The run's durable loop state, read exactly as recovery reads it.
async fn loop_state(fx: &Fixture) -> AgentLoopState {
    rakka_agent::load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run state exists")
        .loop_state()
        .expect("the loop state exists")
        .clone()
}

/// Runs the run's settle pass from durable state.
async fn settle(fx: &Fixture) {
    let mut run = fx.run();
    let now = fx.now();
    run.recover(now).await.expect("the run recovers");
    Box::pin(run.settle_side_effects(&fx.router, now))
        .await
        .expect("the run settles");
}

/// Applies `command` to the run over `router`.
async fn apply_over(
    fx: &Fixture,
    router: &AgentExchangeRouter,
    command: AgentRunEntityCommand,
) -> Result<AgentRunEntityReply, AgentRunError> {
    let mut run = fx.run();
    let now = fx.now();
    run.recover(now).await?;
    Box::pin(run.apply(command, router, now)).await
}

/// Applies `command` to the run, which must take it.
async fn apply(fx: &Fixture, command: AgentRunEntityCommand) {
    apply_over(fx, &fx.router, command)
        .await
        .expect("the command applies");
}

/// The command that records `outcome` as `effect`'s result.
fn result_of(effect: &AgentRunEffect, outcome: AgentRunEffectOutcome) -> AgentRunEntityCommand {
    AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect
            .result_operation_id(&run_scope())
            .expect("the result operation id derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: 1,
        fence: 1,
        outcome: Box::new(outcome),
    }
}

/// Records what the fixture's dispatcher answers for `effect`.
async fn answer(fx: &Fixture, effect: &AgentRunEffect) {
    let outcome = fx.dispatcher.answer(effect).await;
    apply(fx, result_of(effect, outcome)).await;
}

/// The model call of turn one, once the run has sent it.
async fn the_model_call(fx: &Fixture) -> AgentRunEffect {
    let state = loop_state(fx).await;
    let model = state
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::ModelCall && effect.turn == 1)
        .cloned()
        .expect("the run holds turn one's model call");
    assert_eq!(model.status, AgentRunEffectStatus::Ready, "it is out");
    model
}

/// The tool a tool-call effect calls.
fn tool_of(effect: &AgentRunEffect) -> String {
    match &effect.request {
        rakka_agent::AgentRunEffectRequest::Tool { call } => call.tool.to_string(),
        other => panic!("not a tool call: {other:?}"),
    }
}

/// The effect of turn one's call to `tool`, as the run now holds it.
async fn call_to(fx: &Fixture, name: &str) -> AgentRunEffect {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .find(|effect| {
            effect.kind() == AgentRunEffectKind::ToolCall
                && effect.turn == 1
                && tool_of(effect) == name
        })
        .cloned()
        .unwrap_or_else(|| panic!("the run holds a call to {name}"))
}

/// The statuses of turn one's calls to `tools`, in that order.
async fn statuses_of(fx: &Fixture, tools: &[&str]) -> Vec<AgentRunEffectStatus> {
    let mut statuses = Vec::with_capacity(tools.len());
    for name in tools {
        statuses.push(call_to(fx, name).await.status);
    }
    statuses
}

/// Whether any generation of `effect` has reached the sink.
fn ever_sent(fx: &Fixture, effect: &AgentRunEffect) -> bool {
    let prefix = format!("{}#", effect.effect_id.as_str());
    fx.effects
        .dispatched(&run_scope())
        .iter()
        .any(|held| held.effect_id.as_str().starts_with(&prefix))
}

/// The run's status and the code of the reason it will end or has ended
/// under.
async fn standing(fx: &Fixture) -> (AgentRunStatus, Option<String>) {
    let snapshot = fx.run_snapshot().await.expect("the run exists");
    (
        snapshot.status,
        snapshot
            .terminal_reason
            .as_ref()
            .map(|reason| reason.code().to_string()),
    )
}

/// Asserts the run has not ended, and is not winding down.
async fn assert_live(fx: &Fixture, at: &str) {
    let (status, reason) = standing(fx).await;
    assert_eq!(reason, None, "{at}: the run has no end decided");
    assert!(
        !status.is_terminal() && status != AgentRunStatus::Cancelling,
        "{at}: the run goes on, as {status:?}"
    );
}

/// Asserts the run has ended for time, and handed its budget back to its
/// task: the exchange its end owes went out.
async fn assert_ended_for_time(fx: &Fixture, at: &str) {
    let snapshot = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        snapshot.status,
        AgentRunStatus::Failed,
        "{at}: the run ended"
    );
    match &snapshot.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => assert_eq!(
            exhaustion.dimension,
            AgentBudgetDimension::WallClock,
            "{at}: the run ended for time"
        ),
        other => panic!("{at}: the run ended for time, not {other:?}"),
    }
    assert_eq!(
        fx.task_snapshot().await.outstanding_escrow,
        0,
        "{at}: the run handed its budget back"
    );
}

/// Asserts no more calls are out than `limit`, naming the step `at`.
async fn assert_within(fx: &Fixture, limit: usize, at: &str) {
    let state = loop_state(fx).await;
    assert!(
        state.calls_at_once() <= limit,
        "{at}: {} calls are out under a limit of {limit}: {:?}",
        state.calls_at_once(),
        state
            .effects()
            .iter()
            .map(|effect| (effect.kind(), effect.status))
            .collect::<Vec<_>>()
    );
}

/// Asserts each of `unsent` was cancelled where it stood and never reached
/// the sink.
async fn assert_never_sent(fx: &Fixture, unsent: &[AgentRunEffect], at: &str) {
    let state = loop_state(fx).await;
    for effect in unsent {
        assert!(
            !ever_sent(fx, effect),
            "{at}: the {} {} never reached the sink",
            effect.kind(),
            effect.effect_id.as_str()
        );
        let held = state
            .effects()
            .iter()
            .find(|held| held.effect_id == effect.effect_id)
            .expect("the effect is held");
        assert_eq!(
            held.status,
            AgentRunEffectStatus::Cancelled,
            "{at}: the {} {} was cancelled",
            held.kind(),
            held.effect_id.as_str()
        );
    }
}

/// The run's deadline, read from its record.
async fn deadline(fx: &Fixture) -> u64 {
    loop_state(fx)
        .await
        .budget()
        .deadline()
        .expect("the run has a deadline")
        .as_millis()
}

/// Moves the fixture's clock past the run's deadline.
async fn pass_the_deadline(fx: &Fixture) {
    let deadline = deadline(fx).await;
    assert!(
        fx.clock.load(Ordering::SeqCst) < deadline,
        "the deadline is still ahead"
    );
    fx.clock.store(deadline + 1_000, Ordering::SeqCst);
}

/// Commits turn one: the run sends its model call, which comes back with
/// the turn's calls.
async fn commit_the_turn(fx: &Fixture) {
    settle(fx).await;
    let model = the_model_call(fx).await;
    answer(fx, &model).await;
    settle(fx).await;
}

/// A world whose first turn calls each of `tools`, under `limit` calls at
/// once and the run's deadline, with `gated` behind an approval. The turn's
/// calls are committed.
async fn world(tools: &[&str], gated: &[&str], limit: Option<u32>) -> Fixture {
    let fx = fixture(tools, gated);
    fx.instantiate_agent().await;
    fx.create_task_with(bounded(limit)).await;
    Box::pin(commit_the_turn(&fx)).await;
    fx
}

/// Records `effect`'s result through a facade lost as soon as the result's
/// write commits, before its own send step. Its slot is then free, and
/// nothing more was sent.
async fn store_a_result_alone(fx: &Fixture, effect: &AgentRunEffect) {
    let outcome = fx.dispatcher.answer(effect).await;
    let before = fx.effects.dispatched(&run_scope()).len();
    fx.runs.crash_at(1, CrashPoint::AfterWrite);
    let lost = apply_over(fx, &fx.router, result_of(effect, outcome)).await;
    fx.runs.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.runs.survive();
    assert!(lost.is_err(), "the facade was lost after its write");
    let held = loop_state(fx)
        .await
        .effects()
        .iter()
        .find(|held| held.effect_id == effect.effect_id)
        .map(|held| held.status);
    assert_eq!(
        held,
        Some(AgentRunEffectStatus::Succeeded),
        "its result is stored"
    );
    assert_eq!(
        fx.effects.dispatched(&run_scope()).len(),
        before,
        "nothing more was sent"
    );
}

fn decision_key(key: &str) -> AgentOperationId {
    AgentOperationId::for_agent(
        AgentOperationKind::CheckpointResolution,
        &agent_scope(),
        key,
    )
    .expect("the decision key derives")
}

/// Approves the gate of `effect` under `key`, for one use, good long past
/// the run's deadline.
async fn approve(fx: &Fixture, effect: &AgentRunEffect, key: &str) {
    let gate = gate_of(&loop_state(fx).await, effect);
    let expires_at = fx.clock.load(Ordering::SeqCst) + 10 * RUN_MS;
    apply(
        fx,
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: decision_key(key),
            checkpoint_id: gate,
            resolver: PrincipalRef {
                principal_type: "user".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            decision: Box::new(AgentCheckpointDecision::Approval(
                AgentApprovalDecision::Approve {
                    credential_binding: None,
                    expires_at: AgentTimestampMillis::new(expires_at),
                    allowed_use_count: 1,
                },
            )),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    )
    .await;
}

/// The waiting approval that gates `effect`.
fn gate_of(state: &AgentLoopState, effect: &AgentRunEffect) -> HumanCheckpointId {
    state
        .open_checkpoints()
        .iter()
        .find(|checkpoint| {
            checkpoint.kind == AgentCheckpointKind::Approval
                && checkpoint.bound_effect.effect_id == effect.effect_id
                && checkpoint.status.is_waiting()
        })
        .map(|checkpoint| checkpoint.checkpoint_id.clone())
        .unwrap_or_else(|| panic!("an approval gates {}", effect.effect_id.as_str()))
}

/// When the grant `effect` holds was issued.
async fn issued_at(fx: &Fixture, effect: &AgentRunEffect) -> u64 {
    let state = loop_state(fx).await;
    let held = call_to(fx, &tool_of(effect)).await;
    state
        .grant_for(&held)
        .expect("the call holds its grant")
        .issued_at
        .as_millis()
}

// ---------------------------------------------------------------------------
// The deadline passes while a call waits
// ---------------------------------------------------------------------------

/// Two calls wait for the one slot when the deadline passes, and a third
/// waits behind its approval. The call that is out comes back, and the send
/// step would send the next: it sends none, and the run ends for time.
/// Every call it never sent is cancelled, and the open gate closes.
#[tokio::test]
async fn a_call_waiting_at_the_deadline_is_never_sent() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    const ABCD: [&str; 4] = ["a", "b", "c", "d"];
    let fx = Box::pin(world(&ABCD, &["d"], Some(1))).await;
    assert_eq!(
        statuses_of(&fx, &ABCD).await,
        vec![Ready, Pending, Pending, Pending],
        "a is out; b and c wait for the slot, and d for its approval"
    );
    assert_within(&fx, 1, "after the turn committed its calls").await;
    let a = call_to(&fx, "a").await;
    let waiting = vec![
        call_to(&fx, "b").await,
        call_to(&fx, "c").await,
        call_to(&fx, "d").await,
    ];
    let gate = gate_of(&loop_state(&fx).await, &waiting[2]);

    Box::pin(pass_the_deadline(&fx)).await;
    answer(&fx, &a).await;
    settle(&fx).await;

    assert_eq!(call_to(&fx, "a").await.status, Succeeded);
    assert_never_sent(&fx, &waiting, "past the deadline").await;
    assert_ended_for_time(&fx, "past the deadline").await;
    let state = loop_state(&fx).await;
    let closed = state
        .open_checkpoints()
        .iter()
        .find(|checkpoint| checkpoint.checkpoint_id == gate)
        .map(|checkpoint| checkpoint.status);
    assert_eq!(
        closed,
        Some(AgentCheckpointStatus::Cancelled),
        "d's gate closed"
    );
    assert_eq!(state.pending_checkpoint(), None, "nothing waits");
    assert_within(&fx, 1, "once the run ended").await;
}

/// Under a limit of two, two calls are out and a third waits when the
/// deadline passes. The first comes back: the third is cancelled, and the
/// run waits for the call still out, with its end decided. The second comes
/// back, and the run ends for time.
#[tokio::test]
async fn the_end_waits_for_a_call_still_out() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    const ABC: [&str; 3] = ["a", "b", "c"];
    let fx = Box::pin(world(&ABC, &[], Some(2))).await;
    assert_eq!(statuses_of(&fx, &ABC).await, vec![Ready, Ready, Pending]);
    assert_within(&fx, 2, "after the turn committed its calls").await;
    let a = call_to(&fx, "a").await;
    let b = call_to(&fx, "b").await;
    let c = call_to(&fx, "c").await;

    Box::pin(pass_the_deadline(&fx)).await;
    answer(&fx, &a).await;
    settle(&fx).await;

    assert_never_sent(&fx, std::slice::from_ref(&c), "after a's result").await;
    assert_eq!(
        standing(&fx).await,
        (
            AgentRunStatus::Cancelling,
            Some("budget-exhausted".to_string())
        ),
        "the run waits for b, its end decided"
    );
    assert_eq!(call_to(&fx, "b").await.status, Ready, "b is still out");
    assert_within(&fx, 2, "after a's result").await;

    answer(&fx, &b).await;
    settle(&fx).await;

    assert_eq!(call_to(&fx, "b").await.status, Succeeded);
    assert_ended_for_time(&fx, "after b's result").await;
    assert_never_sent(&fx, &[c], "once the run ended").await;
}

// ---------------------------------------------------------------------------
// Approved calls
// ---------------------------------------------------------------------------

/// A call approved before the deadline that then waits for a slot is held
/// to the deadline, as a call that needs no approval is.
#[tokio::test]
async fn a_call_approved_in_time_that_waited_is_held_to_the_deadline() {
    use AgentRunEffectStatus::{Pending, Ready};
    let fx = Box::pin(world(&["a", "c"], &["c"], Some(1))).await;
    assert_eq!(statuses_of(&fx, &["a", "c"]).await, vec![Ready, Pending]);
    let a = call_to(&fx, "a").await;
    let c = call_to(&fx, "c").await;

    approve(&fx, &c, "approve-c").await;
    assert_eq!(
        statuses_of(&fx, &["a", "c"]).await,
        vec![Ready, Pending],
        "approved, c waits for the slot a holds"
    );
    let deadline = deadline(&fx).await;
    assert!(
        issued_at(&fx, &c).await < deadline,
        "c was approved before the deadline"
    );

    Box::pin(pass_the_deadline(&fx)).await;
    answer(&fx, &a).await;
    settle(&fx).await;

    assert_never_sent(&fx, &[c], "past the deadline").await;
    assert_ended_for_time(&fx, "past the deadline").await;
}

/// A call whose gate is still open at the deadline, and is approved after
/// it with a slot free, is not sent: the send step that would send it ends
/// the run for time instead. A person's approval does not buy the call time
/// the run no longer has (part 3 of #257).
///
/// The call out comes back past the deadline first. Nothing else waits, so
/// the send step takes no call and the run goes on until the approval.
#[tokio::test]
async fn a_call_approved_after_the_deadline_is_not_sent() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    let fx = Box::pin(world(&["a", "c"], &["c"], Some(1))).await;
    assert_eq!(statuses_of(&fx, &["a", "c"]).await, vec![Ready, Pending]);
    let a = call_to(&fx, "a").await;
    let c = call_to(&fx, "c").await;

    Box::pin(pass_the_deadline(&fx)).await;
    answer(&fx, &a).await;
    settle(&fx).await;
    assert_live(&fx, "after a's result, past the deadline").await;
    assert_eq!(
        statuses_of(&fx, &["a", "c"]).await,
        vec![Succeeded, Pending],
        "c waits for its approval"
    );

    approve(&fx, &c, "approve-c").await;
    settle(&fx).await;

    assert!(
        issued_at(&fx, &c).await >= deadline(&fx).await,
        "c was approved after the deadline"
    );
    assert_never_sent(&fx, &[c], "after the late approval").await;
    assert_ended_for_time(&fx, "after the late approval").await;
}

/// A step that takes a call approved after the deadline beside one
/// approved before it ends the run, and sends neither.
///
/// Under a limit of two, `a` and `b` are out. `d` is approved in time and
/// `c` after the deadline, and both wait. For one step to take both, two
/// slots must come free at once, so `a`'s result is stored by a facade lost
/// before its send step, and `b`'s result then frees the second.
#[tokio::test]
async fn a_late_and_an_in_time_call_taken_together_end_the_run() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    const ABCD: [&str; 4] = ["a", "b", "c", "d"];
    let fx = Box::pin(world(&ABCD, &["c", "d"], Some(2))).await;
    assert_eq!(
        statuses_of(&fx, &ABCD).await,
        vec![Ready, Ready, Pending, Pending]
    );
    let a = call_to(&fx, "a").await;
    let b = call_to(&fx, "b").await;
    let c = call_to(&fx, "c").await;
    let d = call_to(&fx, "d").await;

    approve(&fx, &d, "approve-d").await;
    let deadline = deadline(&fx).await;
    assert!(
        issued_at(&fx, &d).await < deadline,
        "d was approved in time"
    );
    Box::pin(pass_the_deadline(&fx)).await;
    approve(&fx, &c, "approve-c").await;
    assert!(
        issued_at(&fx, &c).await >= deadline,
        "c was approved after the deadline"
    );
    assert_live(&fx, "with both approved and waiting").await;
    assert_eq!(
        statuses_of(&fx, &ABCD).await,
        vec![Ready, Ready, Pending, Pending],
        "both wait for a slot"
    );

    Box::pin(store_a_result_alone(&fx, &a)).await;
    assert_eq!(
        statuses_of(&fx, &ABCD).await,
        vec![Succeeded, Ready, Pending, Pending],
        "one slot is free, and nothing more was sent"
    );
    answer(&fx, &b).await;
    settle(&fx).await;

    assert_never_sent(&fx, &[c, d], "past the deadline").await;
    assert_ended_for_time(&fx, "past the deadline").await;
    assert_within(&fx, 2, "once the run ended").await;
}

// ---------------------------------------------------------------------------
// The end comes before anything else the step sends
// ---------------------------------------------------------------------------

/// A goal evaluation that would go out in the step that ends the run is
/// cancelled with the calls, and the run ends there. Sent first, it would
/// hold the end, and a run that is winding down never sends it.
///
/// Under a limit of two, `a` and `b` are out and `c` waits. Both results
/// are stored by facades lost before their send steps, so both slots are
/// free and `c` still waits. Past the deadline, an evaluation is commanded,
/// and its send step takes it and `c` together.
#[tokio::test]
async fn a_goal_evaluation_in_the_step_that_ends_the_run_is_cancelled_with_its_calls() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    const ABC: [&str; 3] = ["a", "b", "c"];
    let fx = fixture(&ABC, &[]);
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        bounded(Some(2)),
        goal_spec_draft(goal_spec_with_evaluator(), true),
    ))
    .await
    .expect("the goal task creates");
    Box::pin(commit_the_turn(&fx)).await;
    assert_eq!(statuses_of(&fx, &ABC).await, vec![Ready, Ready, Pending]);
    let c = call_to(&fx, "c").await;
    Box::pin(store_a_result_alone(&fx, &call_to(&fx, "a").await)).await;
    Box::pin(store_a_result_alone(&fx, &call_to(&fx, "b").await)).await;
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Succeeded, Succeeded, Pending],
        "both slots are free, and c still waits"
    );

    Box::pin(pass_the_deadline(&fx)).await;
    let mut evaluation = goal_evaluation_request(AgentRevisionNumber::INITIAL);
    evaluation.method = rakka_agent::AgentGoalEvaluationMethod::DeterministicAssertion {
        assertion: rakka_agent::AgentPolicyRef::new("ticket-resolved")
            .expect("the policy ref is valid"),
    };
    apply(
        &fx,
        AgentRunEntityCommand::EvaluateGoal {
            operation_id: evaluation_operation_id(&run_scope(), "1")
                .expect("the operation id derives"),
            evaluation: Box::new(evaluation),
        },
    )
    .await;
    settle(&fx).await;

    let evaluation = loop_state(&fx)
        .await
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::GoalEvaluationCall)
        .cloned()
        .expect("the run holds the evaluation");
    assert_never_sent(&fx, &[c, evaluation], "past the deadline").await;
    assert_ended_for_time(&fx, "past the deadline").await;
}

/// The pass whose send step ends the run reads the run after that step, so
/// it hands a call already `Ready` to the sink no more: a run whose end is
/// decided sends only the kinds exempt from the fence.
///
/// Under a limit of two, the turn's send step makes `a` and `b` `Ready`, and
/// its facade is lost before either reaches the sink, while `c` waits. `a`'s
/// result is stored by a facade lost before its own send step, so one slot
/// is free. Past the deadline, the next send step takes `c` and ends the
/// run, which then waits for `b`. Read before that step, the run was live,
/// and the pass would hand `b` to the sink after the run had decided its
/// end.
#[tokio::test]
async fn the_pass_that_ends_the_run_does_not_hand_over_a_call_already_ready() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    /// The send step's write, counted from the result's: the result, then
    /// the turn's commit.
    const SEND_STEP: usize = 3;
    const ABC: [&str; 3] = ["a", "b", "c"];
    let fx = fixture(&ABC, &[]);
    fx.instantiate_agent().await;
    fx.create_task_with(bounded(Some(2))).await;
    settle(&fx).await;
    let model = the_model_call(&fx).await;
    let outcome = fx.dispatcher.answer(&model).await;

    fx.runs.crash_at(SEND_STEP, CrashPoint::AfterWrite);
    let lost = apply_over(&fx, &fx.router, result_of(&model, outcome)).await;
    fx.runs
        .assert_crash_fired(SEND_STEP, CrashPoint::AfterWrite);
    fx.runs.survive();
    assert!(
        lost.is_err(),
        "the facade was lost after the send step's write"
    );
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Ready, Ready, Pending],
        "the send step made a and b Ready, and c waits"
    );
    let a = call_to(&fx, "a").await;
    let b = call_to(&fx, "b").await;
    let c = call_to(&fx, "c").await;
    assert!(
        !ever_sent(&fx, &a) && !ever_sent(&fx, &b),
        "neither a nor b has reached the sink"
    );

    Box::pin(store_a_result_alone(&fx, &a)).await;
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Succeeded, Ready, Pending],
        "one slot is free, and c still waits"
    );

    Box::pin(pass_the_deadline(&fx)).await;
    settle(&fx).await;

    assert!(
        !ever_sent(&fx, &b),
        "the pass that ended the run did not hand b to the sink"
    );
    assert_eq!(call_to(&fx, "b").await.status, Ready, "b is still Ready");
    assert_eq!(
        standing(&fx).await,
        (
            AgentRunStatus::Cancelling,
            Some("budget-exhausted".to_string())
        ),
        "the run waits for b, its end decided"
    );
    assert_never_sent(&fx, &[c], "past the deadline").await;
    assert_within(&fx, 2, "once the end was decided").await;
}

// ---------------------------------------------------------------------------
// A run recovered after its deadline
// ---------------------------------------------------------------------------

/// A world under `limit` and the run's deadline, whose turn of one call to
/// `a` was committed by a pass that lost its send step. The clock is then
/// moved past the deadline, and the run is recovered and settled.
async fn recovered_after_the_deadline(limit: Option<u32>) -> Fixture {
    /// The send step's write, counted from the result's: the result, then
    /// the turn's commit.
    const SEND_STEP: usize = 3;
    let fx = fixture(&["a"], &[]);
    fx.instantiate_agent().await;
    fx.create_task_with(bounded(limit)).await;
    settle(&fx).await;
    let model = the_model_call(&fx).await;
    let outcome = fx.dispatcher.answer(&model).await;

    fx.runs.crash_at(SEND_STEP, CrashPoint::BeforeWrite);
    let lost = apply_over(&fx, &fx.router, result_of(&model, outcome)).await;
    fx.runs
        .assert_crash_fired(SEND_STEP, CrashPoint::BeforeWrite);
    fx.runs.survive();
    assert!(lost.is_err(), "the store failed the send step");
    let a = call_to(&fx, "a").await;
    assert_eq!(
        a.status,
        AgentRunEffectStatus::Pending,
        "the turn committed its call, and the send step was lost"
    );
    assert!(!ever_sent(&fx, &a), "a has not reached the sink");

    Box::pin(pass_the_deadline(&fx)).await;
    settle(&fx).await;
    fx
}

/// A limited run whose send step was lost before its deadline, and that
/// is recovered after it, ends for time and never sends its call.
#[tokio::test]
async fn a_limited_run_that_recovers_after_its_deadline_ends_instead_of_sending() {
    let fx = Box::pin(recovered_after_the_deadline(Some(8))).await;
    let a = call_to(&fx, "a").await;
    assert_never_sent(&fx, &[a], "after recovery").await;
    assert_ended_for_time(&fx, "after recovery").await;
}

/// A run with no limit on calls at once never waits for a slot, but the
/// call its lost send step left is held to the deadline all the same:
/// recovered after it, the run ends for time and never sends the call.
#[tokio::test]
async fn an_unlimited_run_that_recovers_after_its_deadline_ends_instead_of_sending() {
    let fx = Box::pin(recovered_after_the_deadline(None)).await;
    let a = call_to(&fx, "a").await;
    assert_never_sent(&fx, &[a], "after recovery").await;
    assert_ended_for_time(&fx, "after recovery").await;
}
