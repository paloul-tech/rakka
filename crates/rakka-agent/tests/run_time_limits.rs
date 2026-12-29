//! A run's two time limits (issue #257, part 3).
//!
//! `max_wall_clock_millis` bounds the time elapsed since the run accepted its
//! assignment. `max_active_millis` bounds its active time: the time elapsed
//! less the time its status was `WaitingForApproval`,
//! `WaitingForAuthorization` or `WaitingForReconciliation`, read from the
//! status alone, so even while the run's other calls run, and less the time
//! it rested on a fan-in wait with none of its turn's work out (issue #336).
//! Active time stops for good once the run winds down or ends.
//!
//! The run's ledger keeps the active clock: the time counted so far, when it
//! was last counted, and whether it stood still since. Every write of the
//! run's record counts it, for where the write leaves the run. A write that
//! changes nothing is not made, and is not counted. Between writes, a check
//! reads the time counted plus the stretch since, unless the clock stands
//! still, and changes nothing.
//!
//! The checks the elapsed limit had take both: a turn's charge, and the
//! re-send after "not executed", which keeps its code. So does the send
//! step, now in every run: no call a turn committed goes out past either
//! limit, however late a person approved it.
//!
//! The run's timer command ends a run that rests past either limit, unless
//! it has ended, is winding down, rests on its result proposal or awaits
//! the answer to a handoff whose send has left it. A handoff whose send
//! waits unsent behind a gate is ended like any unsent call. The
//! operational snapshot reports the instant a
//! time limit ends the run, from the same predicate, and folds it into
//! `next_wake`, so the host knows to fire then.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{CrashPoint, DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    agent_operational_snapshot, evaluation_operation_id, human_result_operation_id,
    promotion_operation_id, run_cancel_operation_id, AgentApprovalDecision, AgentBudgetAllocation,
    AgentBudgetCeilings, AgentBudgetDimension, AgentBudgetExhaustion, AgentCheckpointDecision,
    AgentCheckpointKind, AgentCheckpointSla, AgentDelegationId, AgentEffectPolicies,
    AgentEffectResolution, AgentEffectSpec, AgentEntityAddress, AgentExchangeEnvelope,
    AgentExchangeKind, AgentExchangePayload, AgentExchangeRouter, AgentExchangeState as _,
    AgentGoalEvaluationMethod, AgentHandoffStatus, AgentHumanResultSubmission, AgentLoopPhase,
    AgentLoopState, AgentMemoryPromotionRequest, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentOperationalSnapshot, AgentPrivateMemoryKind, AgentRevisionNumber,
    AgentRunBudget, AgentRunCancelRequest, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEffectStatus, AgentRunEntityCommand, AgentRunEntityReply,
    AgentRunError, AgentRunMemory, AgentRunState, AgentRunStatus, AgentRunTerminalReason,
    AgentSchemaPolicy, AgentTaskContent, AgentTaskDefinition, AgentTaskEntityCommand, AgentTaskId,
    AgentTaskScope, AgentTaskStatus, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    InMemoryAgentPrivateMemoryStore, InMemoryAgentRunEffectSink, InMemoryContextSnapshotStore,
    InMemorySessionMemoryStore, MemorySequence, SessionMemoryPromotionExecutor, TenantId,
    AGENT_RUN_CANCEL_PAYLOAD_TYPE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{
    AgentCausationId, AgentCorrelationId, AgentTimestampMillis, HumanCheckpointId, PrincipalRef,
};
use rakka_persistence::DurableStateStore;
use serde_json::{json, Value};

mod common;

use common::*;

/// An active limit far past anything a test does before it moves the clock
/// itself.
const LONG_MS: u64 = 10_000_000;

/// The refusal a re-send past a time limit answers.
const PAST_DEADLINE: &str = "run-redispatch-past-deadline";

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

/// The fixture's task definition, for a run of `active` milliseconds of
/// active time under `limit` calls at once, with no elapsed limit and no
/// other ceiling.
fn active_definition(active: u64, limit: Option<u32>) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_active_millis: Some(active),
        max_concurrent_effects: limit,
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

/// The fixture's task definition, for a run of `elapsed` milliseconds since
/// it accepted its assignment, with no active limit, no limit on calls at
/// once and no other ceiling.
fn elapsed_definition(elapsed: u64) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_wall_clock_millis: Some(elapsed),
        ..AgentBudgetCeilings::unbounded()
    })
}

/// A world whose first turn calls each of `tools`, under `active`
/// milliseconds of active time and `limit` calls at once, with `gated`
/// behind an approval. The turn's calls are committed.
async fn world(tools: &[&str], gated: &[&str], active: u64, limit: Option<u32>) -> Fixture {
    Box::pin(world_under(tools, gated, active_definition(active, limit))).await
}

/// A world whose first turn calls each of `tools`, under `definition`'s
/// ceilings, with `gated` behind an approval. The turn's calls are
/// committed.
async fn world_under(tools: &[&str], gated: &[&str], definition: AgentTaskDefinition) -> Fixture {
    let fx = fixture(tools, gated);
    fx.instantiate_agent().await;
    fx.create_task_with(definition).await;
    Box::pin(commit_the_turn(&fx)).await;
    fx
}

/// The run's record, read from its durable store as recovery reads it.
async fn stored(fx: &Fixture) -> AgentRunState {
    rakka_agent::load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run state exists")
}

/// The stored record as JSON, so two reads compare whole.
async fn stored_json(fx: &Fixture) -> Value {
    serde_json::to_value(stored(fx).await).expect("the record serializes")
}

/// The run's durable loop state.
async fn loop_state(fx: &Fixture) -> AgentLoopState {
    stored(fx)
        .await
        .loop_state()
        .expect("the loop state exists")
        .clone()
}

/// The run's ledger, as its record holds it.
async fn budget(fx: &Fixture) -> AgentRunBudget {
    *loop_state(fx).await.budget()
}

/// The run's status, as its record holds it.
async fn status(fx: &Fixture) -> AgentRunStatus {
    stored(fx).await.status().expect("the run has a status")
}

/// The revision of the run's durable record.
async fn revision(fx: &Fixture) -> rakka_persistence::Revision {
    DurableStateStore::load(&fx.runs, &run_scope().persistence_id())
        .await
        .expect("the record loads")
        .expect("the record exists")
        .revision
}

/// The active clock as the record stores it: the time counted, when it was
/// counted, and whether it stood still since.
async fn clock(fx: &Fixture) -> (u64, u64, bool) {
    let value = stored_json(fx).await;
    let clock = &value["run"]["loop_state"]["budget"]["active"];
    (
        clock["used_millis"]
            .as_u64()
            .expect("the record counts active time"),
        clock["counted_at"]
            .as_u64()
            .expect("the record says when it counted it"),
        clock["stopped"]
            .as_bool()
            .expect("the record says whether it stood still"),
    )
}

/// The fixture's clock, read without moving it.
fn clock_now(fx: &Fixture) -> u64 {
    fx.clock.load(Ordering::SeqCst)
}

/// Moves the fixture's clock to `at`. The next instant a helper takes from
/// the fixture is exactly `at`.
fn move_clock(fx: &Fixture, at: u64) {
    fx.clock.store(at, Ordering::SeqCst);
}

/// Runs the run's settle pass from durable state at the fixture's next
/// instant.
async fn settle(fx: &Fixture) {
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    Box::pin(run.settle_side_effects(&fx.router, now))
        .await
        .expect("the run settles");
}

/// Applies `command` at the fixture's next instant.
async fn try_apply(
    fx: &Fixture,
    command: AgentRunEntityCommand,
) -> Result<AgentRunEntityReply, AgentRunError> {
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await?;
    Box::pin(run.apply(command, &fx.router, now)).await
}

/// Applies `command`, which must be taken, at the fixture's next instant.
async fn apply(fx: &Fixture, command: AgentRunEntityCommand) {
    try_apply(fx, command).await.expect("the command applies");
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

/// Records an unknown outcome for `effect`: the call may or may not have
/// run.
async fn answer_unknown(fx: &Fixture, effect: &AgentRunEffect) {
    apply(
        fx,
        result_of(
            effect,
            AgentRunEffectOutcome::indeterminate(
                "dispatcher-lost-after-started",
                "the recovery retry was refused",
            ),
        ),
    )
    .await;
}

/// The model call of `turn`, once the run has sent it.
async fn model_call(fx: &Fixture, turn: u64) -> AgentRunEffect {
    let model = loop_state(fx)
        .await
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::ModelCall && effect.turn == turn)
        .cloned()
        .unwrap_or_else(|| panic!("the run holds turn {turn}'s model call"));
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

/// Commits turn one: the run sends its model call, which comes back with
/// the turn's calls.
async fn commit_the_turn(fx: &Fixture) {
    settle(fx).await;
    let model = model_call(fx, 1).await;
    answer(fx, &model).await;
    settle(fx).await;
}

fn operator() -> PrincipalRef {
    PrincipalRef {
        principal_type: "user".to_string(),
        principal_id: "operator".to_string(),
        display_name: None,
    }
}

/// A promotion of the run's first session-memory entry.
fn first_entry_promotion() -> AgentMemoryPromotionRequest {
    AgentMemoryPromotionRequest {
        from_sequence: MemorySequence::new(1),
        to_sequence: MemorySequence::new(1),
        kind: AgentPrivateMemoryKind::Semantic,
        target: None,
        confidence_bps: 9_000,
        requested_by: operator(),
        roles: None,
    }
}

fn decision_key(key: &str) -> AgentOperationId {
    AgentOperationId::for_agent(
        AgentOperationKind::CheckpointResolution,
        &agent_scope(),
        key,
    )
    .expect("the decision key derives")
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

/// Approves the gate of `effect` under `key`, for one use, good long after.
async fn approve(fx: &Fixture, effect: &AgentRunEffect, key: &str) {
    let gate = gate_of(&loop_state(fx).await, effect);
    let expires_at = clock_now(fx) + 10 * LONG_MS;
    apply(
        fx,
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: decision_key(key),
            checkpoint_id: gate,
            resolver: operator(),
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

/// The command that answers a parked `effect` with "not executed".
fn not_executed(effect: &AgentRunEffect, key: &str) -> AgentRunEntityCommand {
    AgentRunEntityCommand::ResolveIndeterminateEffect {
        operation_id: decision_key(key),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        resolution: Box::new(AgentEffectResolution::ConfirmedNotExecuted),
        telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
    }
}

/// The run's assignment generation.
async fn generation(fx: &Fixture) -> rakka_agent::AgentAssignmentGeneration {
    stored(fx).await.run().expect("the run accepted").generation
}

/// A run-cancel from the run's own task, carrying `payload`.
fn run_cancel(
    fx: &Fixture,
    generation: rakka_agent::AgentAssignmentGeneration,
    payload: AgentExchangePayload,
) -> AgentExchangeEnvelope {
    let operation = run_cancel_operation_id(&task_scope(), generation).expect("derives");
    AgentExchangeEnvelope::new(
        operation.clone(),
        AgentExchangeKind::RunCancel,
        AgentEntityAddress::Task(task_scope()),
        AgentEntityAddress::Run(run_scope()),
        payload,
        AgentCorrelationId::new(operation.as_str()),
        AgentTimestampMillis::new(clock_now(fx)),
    )
    .expect("the envelope is valid")
}

/// A readable run-cancel from the run's own task.
fn readable_run_cancel(
    fx: &Fixture,
    generation: rakka_agent::AgentAssignmentGeneration,
) -> AgentExchangeEnvelope {
    run_cancel(
        fx,
        generation,
        AgentExchangePayload::encode(
            AGENT_RUN_CANCEL_PAYLOAD_TYPE,
            &AgentRunCancelRequest {
                task: task_scope(),
                generation,
                reason: "the task was cancelled".to_string(),
            },
        )
        .expect("the payload encodes"),
    )
}

/// Asserts the run has not ended, and is not winding down.
async fn assert_live(fx: &Fixture, at: &str) {
    let state = stored(fx).await;
    let run = state.run().expect("the run accepted");
    assert_eq!(
        run.terminal_reason, None,
        "{at}: the run has no end decided"
    );
    assert!(
        !run.status.is_terminal() && run.status != AgentRunStatus::Cancelling,
        "{at}: the run goes on, as {:?}",
        run.status
    );
}

/// Asserts the run has ended out of time on `dimension`, and handed its
/// budget back to its task: the exchange its end owes went out. Returns the
/// exhaustion it ended under.
async fn assert_ended_out_of(
    fx: &Fixture,
    dimension: AgentBudgetDimension,
    at: &str,
) -> AgentBudgetExhaustion {
    let state = stored(fx).await;
    let run = state.run().expect("the run accepted");
    assert_eq!(run.status, AgentRunStatus::Failed, "{at}: the run ended");
    let exhaustion = match &run.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => *exhaustion,
        other => panic!("{at}: the run ended out of time, not {other:?}"),
    };
    assert_eq!(
        exhaustion.dimension, dimension,
        "{at}: the run ended on the limit it crossed"
    );
    assert_eq!(
        fx.task_snapshot().await.outstanding_escrow,
        0,
        "{at}: the run handed its budget back"
    );
    exhaustion
}

/// Whether any generation of `effect` has reached the sink.
fn ever_sent(fx: &Fixture, effect: &AgentRunEffect) -> bool {
    let prefix = format!("{}#", effect.effect_id.as_str());
    fx.effects
        .dispatched(&run_scope())
        .iter()
        .any(|held| held.effect_id.as_str().starts_with(&prefix))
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

/// A world under `definition`'s ceilings whose turn of one call to `a` was
/// committed by a pass that lost its send step: the call is committed, and
/// nothing has sent it. The clock is left where the lost pass took it.
async fn committed_and_unsent(definition: AgentTaskDefinition) -> Fixture {
    /// The send step's write, counted from the result's: the result, then
    /// the turn's commit.
    const SEND_STEP: usize = 3;
    let fx = fixture(&["a"], &[]);
    fx.instantiate_agent().await;
    fx.create_task_with(definition).await;
    settle(&fx).await;
    let model = model_call(&fx, 1).await;
    let outcome = fx.dispatcher.answer(&model).await;

    fx.runs.crash_at(SEND_STEP, CrashPoint::BeforeWrite);
    let lost = try_apply(&fx, result_of(&model, outcome)).await;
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
    fx
}

// ---------------------------------------------------------------------------
// The waits for a person stop the clock
// ---------------------------------------------------------------------------

/// A call parks behind its approval: the run waits for a person, and its
/// active clock stands still for as long as it does. The approval starts it
/// again, from the instant of the approval.
#[tokio::test]
async fn waiting_for_an_approval_stops_the_active_clock() {
    let fx = Box::pin(world(&["a"], &["a"], LONG_MS, None)).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    let parked = budget(&fx).await;
    assert!(parked.active_clock_stopped(), "the wait stops the clock");
    let used = parked
        .active_millis(AgentTimestampMillis::new(clock_now(&fx)))
        .expect("the run has an active clock");

    let later = clock_now(&fx) + 1_000_000;
    move_clock(&fx, later);
    // A settle pass that finds nothing to do writes nothing, and counts
    // nothing.
    settle(&fx).await;
    let waited = budget(&fx).await;
    assert_eq!(
        waited.active_millis(AgentTimestampMillis::new(later + 1)),
        Some(used),
        "no active time passes while the person decides"
    );
    assert!(waited.active_clock_stopped());

    let approved_at = clock_now(&fx);
    approve(&fx, &call_to(&fx, "a").await, "approve-a").await;
    assert_eq!(
        call_to(&fx, "a").await.status,
        AgentRunEffectStatus::Ready,
        "the approved call is out"
    );
    let running = budget(&fx).await;
    assert!(!running.active_clock_stopped(), "the approval starts it");
    assert_eq!(
        clock(&fx).await,
        (used, approved_at, false),
        "counted at the approval, with nothing added for the wait"
    );
    assert_eq!(
        running.active_millis(AgentTimestampMillis::new(approved_at + 250)),
        Some(used + 250),
        "it runs again from the approval"
    );
}

/// The status decides, not what the run is doing (the owner's option A): a
/// turn of three calls, one behind its approval, sends the other two. The
/// run shows `WaitingForApproval` while they run, and its clock stands still
/// over that whole stretch, their results included: their writes leave the
/// clock exactly as the park left it.
#[tokio::test]
async fn the_status_stops_it_even_while_other_calls_run() {
    let fx = Box::pin(world(&["a", "b", "c"], &["c"], LONG_MS, None)).await;
    assert_eq!(
        [
            call_to(&fx, "a").await.status,
            call_to(&fx, "b").await.status,
            call_to(&fx, "c").await.status,
        ],
        [
            AgentRunEffectStatus::Ready,
            AgentRunEffectStatus::Ready,
            AgentRunEffectStatus::Pending,
        ],
        "a and b are out, and c waits for its approval"
    );
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    let used = budget(&fx)
        .await
        .active_millis(AgentTimestampMillis::new(clock_now(&fx)))
        .expect("the run has an active clock");
    let parked = clock(&fx).await;

    for (name, step) in [("a", 400_000), ("b", 600_000)] {
        move_clock(&fx, clock_now(&fx) + step);
        answer(&fx, &call_to(&fx, name).await).await;
        assert_eq!(
            call_to(&fx, name).await.status,
            AgentRunEffectStatus::Succeeded,
            "{name} came back"
        );
        assert_eq!(
            status(&fx).await,
            AgentRunStatus::WaitingForApproval,
            "after {name}: the run still waits for the person"
        );
        let held = budget(&fx).await;
        assert!(held.active_clock_stopped(), "after {name}");
        assert_eq!(
            held.active_millis(AgentTimestampMillis::new(clock_now(&fx))),
            Some(used),
            "after {name}: a call that runs while the person decides adds no active time"
        );
        assert_eq!(
            clock(&fx).await,
            parked,
            "after {name}: a write while the clock stands still moves nothing"
        );
    }
}

/// An unknown outcome parks the run for a person to say what happened: no
/// active time passes until the answer, and the answer starts the clock
/// again.
#[tokio::test]
async fn waiting_for_reconciliation_stops_it() {
    let fx = Box::pin(world(&["a"], &[], LONG_MS, None)).await;
    let a = call_to(&fx, "a").await;
    answer_unknown(&fx, &a).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForReconciliation);
    let parked = budget(&fx).await;
    assert!(parked.active_clock_stopped(), "the park stops the clock");
    let used = parked
        .active_millis(AgentTimestampMillis::new(clock_now(&fx)))
        .expect("the run has an active clock");

    move_clock(&fx, clock_now(&fx) + 1_000_000);
    settle(&fx).await;
    assert_eq!(
        budget(&fx)
            .await
            .active_millis(AgentTimestampMillis::new(clock_now(&fx))),
        Some(used),
        "no active time passes while the person finds out"
    );

    let answered_at = clock_now(&fx);
    apply(&fx, not_executed(&a, "not-executed-a")).await;
    assert_ne!(
        status(&fx).await,
        AgentRunStatus::WaitingForReconciliation,
        "the answer ends the park"
    );
    assert_eq!(
        clock(&fx).await,
        (used, answered_at, false),
        "counted at the answer, with nothing added for the park"
    );
}

// ---------------------------------------------------------------------------
// The checks
// ---------------------------------------------------------------------------

/// A run that passes its active limit while a call is out is ended by the
/// next turn's charge, in the settle pass after the call's result. A run
/// that spent the same time waiting for a person has spent none of it.
#[tokio::test]
async fn the_next_turn_ends_a_run_out_of_active_time() {
    const ACTIVE_MS: u64 = 1_000;

    let fx = Box::pin(world(&["a"], &[], ACTIVE_MS, None)).await;
    let end = budget(&fx)
        .await
        .active_end()
        .expect("a running clock has an end")
        .as_millis();
    move_clock(&fx, end + 500);
    answer(&fx, &call_to(&fx, "a").await).await;

    let state = stored(&fx).await;
    let run = state.run().expect("the run accepted");
    assert_eq!(run.status, AgentRunStatus::Failed, "the run ended");
    match &run.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => {
            assert_eq!(exhaustion.dimension, AgentBudgetDimension::ActiveTime);
            assert_eq!(exhaustion.limit, ACTIVE_MS);
            assert_eq!(
                exhaustion.consumed,
                ACTIVE_MS + 500,
                "it reports the active time at the result's pass"
            );
        }
        other => panic!("the run ended out of active time, not {other:?}"),
    }
    assert!(
        loop_state(&fx)
            .await
            .effects()
            .iter()
            .all(|effect| effect.kind() != AgentRunEffectKind::ModelCall || effect.turn == 1),
        "no second model call was committed"
    );

    // The same stretch, spent waiting for an approval.
    let fx = Box::pin(world(&["a"], &["a"], ACTIVE_MS, None)).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    move_clock(&fx, end + 500);
    approve(&fx, &call_to(&fx, "a").await, "approve-a").await;
    answer(&fx, &call_to(&fx, "a").await).await;
    assert_live(&fx, "after the same time waiting for a person").await;
    model_call(&fx, 2).await;
}

/// A person's "not executed" re-sends a call only while the run has time.
/// Past its active limit the re-send is refused under the code the elapsed
/// limit gives it, with the exhaustion naming the active limit, and nothing
/// is written. Parked before the limit, the run has spent nothing while it
/// waited, however late the answer comes.
#[tokio::test]
async fn a_re_send_past_the_active_limit_is_refused() {
    const ACTIVE_MS: u64 = 1_000;

    // The call is out when the active limit passes, and its unknown outcome
    // lands after it: the park counts the run past its limit.
    let fx = Box::pin(world(&["a"], &[], ACTIVE_MS, None)).await;
    let a = call_to(&fx, "a").await;
    let end = budget(&fx)
        .await
        .active_end()
        .expect("a running clock has an end")
        .as_millis();
    move_clock(&fx, end + 100);
    answer_unknown(&fx, &a).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForReconciliation);
    let (revision_before, record_before) = (revision(&fx).await, stored_json(&fx).await);

    move_clock(&fx, end + 5_000);
    let refusal = try_apply(&fx, not_executed(&a, "not-executed-a"))
        .await
        .expect_err("the re-send is refused");
    assert_eq!(refusal.code(), PAST_DEADLINE);
    let AgentRunError::RedispatchPastDeadline { exhaustion } = refusal else {
        panic!("{refusal:?}");
    };
    assert_eq!(exhaustion.dimension, AgentBudgetDimension::ActiveTime);
    assert_eq!(exhaustion.limit, ACTIVE_MS);
    assert_eq!(
        exhaustion.consumed,
        ACTIVE_MS + 100,
        "the active time the park froze, counted at the unknown outcome"
    );
    assert_eq!(
        revision(&fx).await,
        revision_before,
        "the refusal writes nothing"
    );
    assert!(
        stored_json(&fx).await == record_before,
        "the record is as it was"
    );
    assert_eq!(
        call_to(&fx, "a").await.status,
        AgentRunEffectStatus::Indeterminate,
        "the call stays parked"
    );

    // Parked well inside the limit, and answered long after it would have
    // passed on the wall clock: the park spent nothing.
    let fx = Box::pin(world(&["a"], &[], ACTIVE_MS, None)).await;
    let a = call_to(&fx, "a").await;
    answer_unknown(&fx, &a).await;
    move_clock(&fx, end + 5_000);
    apply(&fx, not_executed(&a, "not-executed-a")).await;
    let held = call_to(&fx, "a").await;
    assert_eq!(held.generation, a.generation.next(), "the call is re-sent");
    assert!(held.is_outstanding(), "{:?}", held.status);
}

// ---------------------------------------------------------------------------
// The send step
// ---------------------------------------------------------------------------

/// A call whose gate is still open at the run's elapsed limit, and is
/// approved after it, is not sent: the send step that would send it ends the
/// run instead, in the approval's own pass. The person's approval does not
/// buy the call time the run no longer has, and with no limit on calls at
/// once there is no slot it could have waited for either.
#[tokio::test]
async fn a_call_approved_after_the_elapsed_limit_is_not_sent() {
    /// How far past the deadline the approval comes.
    const LATE_MS: u64 = 200;

    let fx = Box::pin(world_under(&["a"], &["a"], elapsed_definition(LONG_MS))).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    let a = call_to(&fx, "a").await;
    let deadline = budget(&fx)
        .await
        .deadline()
        .expect("the run has a deadline")
        .as_millis();
    assert!(clock_now(&fx) < deadline, "the deadline is still ahead");

    move_clock(&fx, deadline + LATE_MS);
    approve(&fx, &a, "approve-a").await;

    assert_never_sent(&fx, std::slice::from_ref(&a), "after the late approval").await;
    let exhaustion = assert_ended_out_of(
        &fx,
        AgentBudgetDimension::WallClock,
        "after the late approval",
    )
    .await;
    assert_eq!(exhaustion.limit, LONG_MS);
    assert_eq!(
        exhaustion.consumed,
        LONG_MS + LATE_MS,
        "the time elapsed at the approval's pass"
    );
}

/// A run with an active limit and no limit on calls at once, whose crash
/// left a call its turn committed unsent, is past its active limit at its
/// next pass. That pass's send step sends nothing and ends the run out of
/// active time: no call waits for a slot in such a run, but a call a turn
/// committed is held to both limits all the same.
#[tokio::test]
async fn an_unlimited_run_past_its_active_limit_does_not_send_a_committed_call() {
    const ACTIVE_MS: u64 = 1_000;
    /// How far past the active limit the next pass comes.
    const LATE_MS: u64 = 250;

    let fx = Box::pin(committed_and_unsent(active_definition(ACTIVE_MS, None))).await;
    let a = call_to(&fx, "a").await;
    let held = budget(&fx).await;
    assert!(
        !held.active_clock_stopped(),
        "the run works while its call waits to go"
    );
    let end = held
        .active_end()
        .expect("a running clock has an end")
        .as_millis();
    assert!(clock_now(&fx) < end, "the active limit is still ahead");

    move_clock(&fx, end + LATE_MS);
    settle(&fx).await;

    assert_never_sent(&fx, std::slice::from_ref(&a), "past the active limit").await;
    let exhaustion = assert_ended_out_of(
        &fx,
        AgentBudgetDimension::ActiveTime,
        "past the active limit",
    )
    .await;
    assert_eq!(exhaustion.limit, ACTIVE_MS);
    assert_eq!(
        exhaustion.consumed,
        ACTIVE_MS + LATE_MS,
        "the active time at the pass"
    );
}

// ---------------------------------------------------------------------------
// Where it is counted
// ---------------------------------------------------------------------------

/// Each kind of write counts the stretch since the last count, with the
/// status it leaves: a command's own transition, a settle pass's, and an
/// accepted exchange's. Each write is taken alone: the facade is lost as
/// soon as the write commits.
#[tokio::test]
async fn each_kind_of_write_counts() {
    // One call out at a time, so a result frees a slot that only a settle
    // pass fills.
    let fx = Box::pin(world(&["a", "b", "c"], &[], LONG_MS, Some(1))).await;
    assert_eq!(call_to(&fx, "a").await.status, AgentRunEffectStatus::Ready);
    let (used, counted_at, stopped) = clock(&fx).await;
    assert!(!stopped, "the run works while its call is out");

    // A command transition: a's result, through a facade lost after its
    // write and before its own settle pass.
    let at = counted_at + 1_000;
    move_clock(&fx, at);
    let a = call_to(&fx, "a").await;
    let outcome = fx.dispatcher.answer(&a).await;
    fx.runs.crash_at(1, CrashPoint::AfterWrite);
    let lost = try_apply(&fx, result_of(&a, outcome)).await;
    fx.runs.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.runs.survive();
    assert!(lost.is_err(), "the facade was lost after its write");
    assert_eq!(
        call_to(&fx, "a").await.status,
        AgentRunEffectStatus::Succeeded
    );
    assert_eq!(
        call_to(&fx, "b").await.status,
        AgentRunEffectStatus::Pending,
        "nothing more was sent"
    );
    let used = used + 1_000;
    assert_eq!(clock(&fx).await, (used, at, false), "the command counted");

    // A settle-pass write: the send step sends b.
    let at = at + 1_000;
    move_clock(&fx, at);
    settle(&fx).await;
    assert_eq!(call_to(&fx, "b").await.status, AgentRunEffectStatus::Ready);
    let used = used + 1_000;
    assert_eq!(
        clock(&fx).await,
        (used, at, false),
        "the settle pass counted"
    );

    // An accepted exchange: the task's run-cancel winds the run down, and
    // the wind-down stops the clock for good.
    let at = at + 1_000;
    move_clock(&fx, at);
    let envelope = readable_run_cancel(&fx, generation(&fx).await);
    fx.runs.crash_at(1, CrashPoint::AfterWrite);
    let mut run = fx.run();
    let lost = run.accept(&envelope, &fx.router, fx.now()).await;
    fx.runs.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.runs.survive();
    assert!(lost.is_err(), "the facade was lost after its write");
    assert_eq!(status(&fx).await, AgentRunStatus::Cancelling);
    assert_eq!(
        clock(&fx).await,
        (used + 1_000, at, true),
        "the accepted exchange counted, and the wind-down stopped the clock"
    );
}

/// A delivery that reaches the run's transition and leaves its record as it
/// was is not written, and the count must not make it a write: a run-cancel
/// this build cannot read is refused without being recorded, so it is
/// re-delivered for as long as it stands, each time at a later instant than
/// the clock's last count, which a count would change. A duplicate of an
/// exchange the run accepted is answered from its journal and writes nothing
/// either.
#[tokio::test]
async fn a_write_that_changes_nothing_is_not_made() {
    let fx = Box::pin(world(&["a"], &[], LONG_MS, None)).await;
    assert!(!budget(&fx).await.active_clock_stopped());
    let generation = generation(&fx).await;
    let unreadable = run_cancel(
        &fx,
        generation,
        AgentExchangePayload::empty(AGENT_RUN_CANCEL_PAYLOAD_TYPE),
    );
    let (revision_before, record_before) = (revision(&fx).await, stored_json(&fx).await);

    for delivery in 1..=3_u64 {
        move_clock(&fx, clock_now(&fx) + 1_000 * delivery);
        let mut run = fx.run();
        let reply = run
            .accept(&unreadable, &fx.router, fx.now())
            .await
            .expect("the delivery succeeds");
        assert_eq!(
            reply.result().status().rejection_code(),
            Some("run-cancel-undecodable"),
            "delivery {delivery}: this build cannot read it"
        );
        assert!(
            !reply.is_replayed(),
            "delivery {delivery}: the refusal is not recorded, so the transition runs"
        );
        assert_eq!(
            revision(&fx).await,
            revision_before,
            "delivery {delivery}: a delivery that changes nothing is not written"
        );
        assert!(
            stored_json(&fx).await == record_before,
            "delivery {delivery}: the record is as it was"
        );
    }

    // A readable run-cancel is taken, and its duplicate is not.
    let readable = readable_run_cancel(&fx, generation);
    let mut run = fx.run();
    let reply = run
        .accept(&readable, &fx.router, fx.now())
        .await
        .expect("the delivery succeeds");
    assert!(reply.result().is_accepted(), "{:?}", reply.result());
    let (revision_taken, record_taken) = (revision(&fx).await, stored_json(&fx).await);
    move_clock(&fx, clock_now(&fx) + 5_000);
    let mut run = fx.run();
    let duplicate = run
        .accept(&readable, &fx.router, fx.now())
        .await
        .expect("the delivery succeeds");
    assert!(duplicate.is_replayed(), "the journal answers the duplicate");
    assert_eq!(
        revision(&fx).await,
        revision_taken,
        "a duplicate delivery writes nothing"
    );
    assert!(
        stored_json(&fx).await == record_taken,
        "the record is as the delivery it duplicates left it"
    );
}

/// A run that has ended adds no active time, whatever it writes afterwards:
/// a memory promotion it accepts inside its post-terminal window, and that
/// promotion's result, leave its active time where its end left it, at any
/// later instant.
#[tokio::test]
async fn an_ended_run_adds_no_active_time() {
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let private = Arc::new(InMemoryAgentPrivateMemoryStore::new());
    let adapter = DeterministicModelAdapter::new()
        .with_turn_for(
            1,
            AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text("Thinking."),
        )
        .with_turn_for(2, proposing());
    let dispatcher =
        ScriptedDispatcher::with_adapter(adapter).with_memory_promotion_executor(Arc::new(
            SessionMemoryPromotionExecutor::new(session.clone(), private.clone()),
        ));
    let fx = Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        AgentEffectPolicies::default(),
        Arc::new(AtomicU64::new(1)),
    )
    .with_memory(
        AgentRunMemory::new(session, Arc::new(InMemoryContextSnapshotStore::new()))
            .with_private_store(private),
    );
    Box::pin(fx.instantiate_agent()).await;
    Box::pin(
        fx.create_task_with(task_definition().with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(3),
            max_active_millis: Some(LONG_MS),
            ..AgentBudgetCeilings::unbounded()
        })),
    )
    .await;
    Box::pin(fx.pump()).await.expect("the loop runs to its end");
    assert_eq!(status(&fx).await, AgentRunStatus::Completed);

    let ended = budget(&fx).await;
    assert!(ended.active_clock_stopped(), "the end stops the clock");
    let frozen = ended
        .active_millis(AgentTimestampMillis::new(clock_now(&fx)))
        .expect("the run has an active clock");

    // Inside the post-terminal window, which is ten minutes.
    move_clock(&fx, clock_now(&fx) + 100_000);
    let reply = try_apply(
        &fx,
        AgentRunEntityCommand::PromoteMemory {
            operation_id: promotion_operation_id(&run_scope(), "after-the-end")
                .expect("the operation id derives"),
            promotion: Box::new(first_entry_promotion()),
        },
    )
    .await
    .expect("an ended run takes a promotion inside its window");
    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
    move_clock(&fx, clock_now(&fx) + 100_000);
    Box::pin(fx.pump_post_terminal(AgentRunEffectKind::MemoryPromotionCall))
        .await
        .expect("the promotion settles");
    let promoted = loop_state(&fx)
        .await
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::MemoryPromotionCall)
        .map(|effect| effect.status);
    assert_eq!(promoted, Some(AgentRunEffectStatus::Succeeded));
    assert_eq!(status(&fx).await, AgentRunStatus::Completed);

    let after = budget(&fx).await;
    assert!(after.active_clock_stopped());
    for later in [clock_now(&fx), clock_now(&fx) + LONG_MS, u64::MAX] {
        assert_eq!(
            after.active_millis(AgentTimestampMillis::new(later)),
            Some(frozen),
            "at {later}: the clock stays where the end left it"
        );
    }
}

// ---------------------------------------------------------------------------
// The fire, and what a reader sees
// ---------------------------------------------------------------------------

/// The run's operational snapshot, observed at the fixture's next instant.
async fn snapshot_now(fx: &Fixture) -> AgentOperationalSnapshot {
    agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        fx.now(),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists")
}

/// Asserts the snapshot reports `expected` both as the instant a time limit
/// ends the run and as its next wake: no checkpoint deadline wakes it
/// sooner.
async fn assert_reported(fx: &Fixture, expected: Option<u64>, at: &str) {
    let snapshot = snapshot_now(fx).await;
    let expected = expected.map(AgentTimestampMillis::new);
    assert_eq!(
        snapshot.time_limit_at, expected,
        "{at}: the instant a time limit ends the run"
    );
    assert_eq!(snapshot.next_wake, expected, "{at}: the next wake");
}

/// Fires the run's checkpoint timers at exactly `at`, under `key`, as the
/// host does at the snapshot's `next_wake`.
async fn fire_at(fx: &Fixture, at: u64, key: &str) -> AgentRunEntityReply {
    move_clock(fx, at);
    try_apply(
        fx,
        AgentRunEntityCommand::FireCheckpointTimers {
            operation_id: decision_key(key),
        },
    )
    .await
    .expect("the fire is taken")
}

/// Asserts a fire at `at`, under `key`, acts: it answers `Applied`.
async fn assert_fire_acts(fx: &Fixture, at: u64, key: &str) {
    let reply = fire_at(fx, at, key).await;
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "the fire at {at} acts: {reply:?}"
    );
}

/// Asserts a fire at `at`, under `key`, finds nothing to do: it answers
/// `Unchanged` and writes nothing.
async fn assert_fire_changes_nothing(fx: &Fixture, at: u64, key: &str, context: &str) {
    let (revision_before, record_before) = (revision(fx).await, stored_json(fx).await);
    let reply = fire_at(fx, at, key).await;
    assert!(
        matches!(reply, AgentRunEntityReply::Unchanged { .. }),
        "{context}: the fire finds nothing to do: {reply:?}"
    );
    assert_eq!(
        revision(fx).await,
        revision_before,
        "{context}: the fire writes nothing"
    );
    assert!(
        stored_json(fx).await == record_before,
        "{context}: the record is as it was"
    );
}

/// Asserts the run's end is decided out of time on `dimension` and that it
/// has not ended: it waits, under `status`, for what it sent. Returns the
/// exhaustion it recorded.
async fn assert_end_waits(
    fx: &Fixture,
    dimension: AgentBudgetDimension,
    status: AgentRunStatus,
    at: &str,
) -> AgentBudgetExhaustion {
    let state = stored(fx).await;
    let run = state.run().expect("the run accepted");
    assert_eq!(run.status, status, "{at}: the run waits for what it sent");
    assert_eq!(run.terminal_at, None, "{at}: the run has not ended");
    let exhaustion = match &run.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => *exhaustion,
        other => panic!("{at}: the run's end is decided out of time, not {other:?}"),
    };
    assert_eq!(
        exhaustion.dimension, dimension,
        "{at}: on the limit it crossed"
    );
    exhaustion
}

/// The run's elapsed deadline, as its ledger holds it.
async fn deadline_of(fx: &Fixture) -> u64 {
    budget(fx)
        .await
        .deadline()
        .expect("the run has a deadline")
        .as_millis()
}

/// The instant the run's active time reaches its limit, as its ledger
/// holds it.
async fn active_end_of(fx: &Fixture) -> u64 {
    budget(fx)
        .await
        .active_end()
        .expect("the run's active end can be told")
        .as_millis()
}

/// A run parked on an approval that has no deadline of its own is ended by
/// the fire at its elapsed limit (design case 1). From the park on, the
/// snapshot reports the deadline as the instant a time limit ends the run
/// and as its next wake, so the host knows to fire then. A fire a
/// millisecond early finds nothing to do. The fire at the deadline ends the
/// run out of elapsed time: the call it never sent is cancelled, and the
/// approval is closed.
#[tokio::test]
async fn the_fire_ends_a_run_parked_past_its_elapsed_limit() {
    let fx = Box::pin(world_under(&["a"], &["a"], elapsed_definition(LONG_MS))).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    let a = call_to(&fx, "a").await;
    let deadline = deadline_of(&fx).await;
    let parked = snapshot_now(&fx).await;
    assert_eq!(parked.open_checkpoints.len(), 1, "the approval is open");
    assert_eq!(
        (
            parked.open_checkpoints[0].due_at,
            parked.open_checkpoints[0].expires_at
        ),
        (None, None),
        "the approval has no deadline of its own"
    );
    assert_reported(&fx, Some(deadline), "parked on the approval").await;

    assert_fire_changes_nothing(&fx, deadline - 1, "fire-early", "a millisecond early").await;

    assert_fire_acts(&fx, deadline, "fire-at-the-deadline").await;
    let exhaustion =
        assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the deadline").await;
    assert_eq!(
        (exhaustion.limit, exhaustion.consumed),
        (LONG_MS, LONG_MS),
        "the time elapsed at the fire"
    );
    assert_never_sent(&fx, std::slice::from_ref(&a), "at the deadline").await;
    let ended = snapshot_now(&fx).await;
    assert!(
        ended.open_checkpoints.is_empty(),
        "the approval is closed: {:?}",
        ended.open_checkpoints
    );
    assert_eq!(
        (ended.time_limit_at, ended.next_wake),
        (None, None),
        "an ended run is not woken"
    );
}

/// A run waiting for a person spends none of its active time, so while it
/// waits the snapshot reports no instant a time limit ends it and no wake
/// for one (design case 2). A fire long after the limit would have passed
/// on the wall clock finds nothing to do. The approval starts the clock
/// again: the snapshot then reports the active end, and the fire there
/// ends the run out of active time. The approved call is out at the fire,
/// so the run ends when its result lands.
#[tokio::test]
async fn while_a_person_decides_no_active_end_is_reported() {
    const ACTIVE_MS: u64 = 1_000;

    let fx = Box::pin(world(&["a"], &["a"], ACTIVE_MS, None)).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    assert_reported(&fx, None, "while the person decides").await;

    let later = clock_now(&fx) + 10 * LONG_MS;
    assert_fire_changes_nothing(
        &fx,
        later,
        "fire-while-waiting",
        "long after, while the person decides",
    )
    .await;
    assert_reported(&fx, None, "after that fire").await;

    let a = call_to(&fx, "a").await;
    approve(&fx, &a, "approve-a").await;
    assert_eq!(
        call_to(&fx, "a").await.status,
        AgentRunEffectStatus::Ready,
        "the approved call is out"
    );
    let held = budget(&fx).await;
    let end = held.active_end().expect("a running clock has an end");
    assert_eq!(
        held.time_limit_at(),
        Some(end),
        "no elapsed limit is earlier"
    );
    assert_reported(&fx, Some(end.as_millis()), "after the approval").await;

    assert_fire_acts(&fx, end.as_millis(), "fire-at-the-active-end").await;
    let exhaustion = assert_end_waits(
        &fx,
        AgentBudgetDimension::ActiveTime,
        AgentRunStatus::Cancelling,
        "at the active end",
    )
    .await;
    assert_eq!(
        (exhaustion.limit, exhaustion.consumed),
        (ACTIVE_MS, ACTIVE_MS),
        "the active time at the fire, with nothing for the wait"
    );
    answer(&fx, &call_to(&fx, "a").await).await;
    assert_ended_out_of(
        &fx,
        AgentBudgetDimension::ActiveTime,
        "when the call's result lands",
    )
    .await;
}

/// A world whose first turn calls `a`, gated behind an approval that
/// expires `expire_after_ms` after it opens and has no due time, under
/// `definition`'s ceilings. The run is parked on the approval.
async fn parked_with_expiry(expire_after_ms: u64, definition: AgentTaskDefinition) -> Fixture {
    let adapter = DeterministicModelAdapter::new()
        .with_turn_for(1, calling(&["a"]))
        .with_turn_for(2, proposing());
    let fx = Fixture::with_sink(
        ScriptedDispatcher::with_adapter(adapter),
        InMemoryAgentRunEffectSink::new(),
        policies(&["a"], &["a"]).with_checkpoint_sla(AgentCheckpointSla {
            due_after_ms: None,
            expire_after_ms: Some(expire_after_ms),
            escalation_target: None,
        }),
        Arc::new(AtomicU64::new(1)),
    );
    Box::pin(fx.instantiate_agent()).await;
    Box::pin(fx.create_task_with(definition)).await;
    Box::pin(commit_the_turn(&fx)).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    fx
}

/// The expiry of the one approval `snapshot` shows open.
fn expiry_of(snapshot: &AgentOperationalSnapshot) -> u64 {
    assert_eq!(snapshot.open_checkpoints.len(), 1, "the approval is open");
    snapshot.open_checkpoints[0]
        .expires_at
        .expect("the approval has an expiry")
        .as_millis()
}

/// A run parked on an approval that expires after its elapsed deadline is
/// woken at the deadline (design case 1): `next_wake` is the earlier of the
/// approval's expiry and the instant a time limit ends the run.
#[tokio::test]
async fn next_wake_is_a_deadline_before_the_expiry() {
    let fx = Box::pin(parked_with_expiry(2 * LONG_MS, elapsed_definition(LONG_MS))).await;
    let deadline = deadline_of(&fx).await;
    let snapshot = snapshot_now(&fx).await;
    let expiry = expiry_of(&snapshot);
    assert!(deadline < expiry, "the approval expires after the deadline");
    assert_eq!(
        snapshot.time_limit_at,
        Some(AgentTimestampMillis::new(deadline)),
        "the instant a time limit ends the run"
    );
    assert_eq!(
        snapshot.next_wake,
        Some(AgentTimestampMillis::new(deadline)),
        "the deadline wakes the run before the expiry"
    );
}

/// A run parked on an approval that expires before its elapsed deadline is
/// woken at the expiry (design case 1), and the snapshot still reports the
/// deadline as the instant a time limit ends it.
#[tokio::test]
async fn next_wake_is_an_expiry_before_the_deadline() {
    let fx = Box::pin(parked_with_expiry(5_000, elapsed_definition(LONG_MS))).await;
    let deadline = deadline_of(&fx).await;
    let snapshot = snapshot_now(&fx).await;
    let expiry = expiry_of(&snapshot);
    assert!(
        expiry < deadline,
        "the approval expires before the deadline"
    );
    assert_eq!(
        snapshot.time_limit_at,
        Some(AgentTimestampMillis::new(deadline)),
        "the instant a time limit ends the run"
    );
    assert_eq!(
        snapshot.next_wake,
        Some(AgentTimestampMillis::new(expiry)),
        "the expiry wakes the run before the deadline"
    );
}

/// A run with neither time limit reports none, and its `next_wake` is the
/// checkpoint's wake alone: the approval's expiry.
#[tokio::test]
async fn a_run_with_neither_limit_wakes_only_for_its_checkpoint() {
    let fx = Box::pin(parked_with_expiry(5_000, task_definition())).await;
    let held = budget(&fx).await;
    assert_eq!(
        (held.deadline(), held.active_end()),
        (None, None),
        "the run has neither limit"
    );
    let snapshot = snapshot_now(&fx).await;
    let expiry = expiry_of(&snapshot);
    assert_eq!(snapshot.time_limit_at, None, "no time limit ends the run");
    assert_eq!(
        snapshot.next_wake,
        Some(AgentTimestampMillis::new(expiry)),
        "the checkpoint's wake, unchanged"
    );
}

/// A model turn that proposes an answer the task's rule refuses: the answer
/// is empty, and `NonEmptyString` says no.
fn proposing_a_refused_answer() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "" }))
                .expect("the proposal is inline-bounded"),
        )
}

/// A run resting on its result proposal has done its work, and its task is
/// deciding (design case 6). Its active clock runs, but however far past
/// both limits, the snapshot reports no instant a time limit ends it and no
/// wake for one, and the fire finds nothing to do.
///
/// The task's decision is held back: the model's turn is applied through a
/// router that reaches no entity, so the courier keeps the proposal and the
/// task never sees it. A settle pass then delivers it. The task refuses it
/// with feedback, and the run's next turn's charge ends it, on the elapsed
/// limit, which is checked first.
#[tokio::test]
async fn a_run_resting_on_its_proposal_is_not_ended_by_the_fire() {
    const LIMIT_MS: u64 = 1_000;

    let adapter = DeterministicModelAdapter::new()
        .with_turn_for(1, proposing_a_refused_answer())
        .with_turn_for(2, proposing());
    let fx = Fixture::with_sink(
        ScriptedDispatcher::with_adapter(adapter),
        InMemoryAgentRunEffectSink::new(),
        AgentEffectPolicies::default(),
        Arc::new(AtomicU64::new(1)),
    );
    Box::pin(fx.instantiate_agent()).await;
    Box::pin(
        fx.create_task_with(task_definition().with_budgets(AgentBudgetCeilings {
            max_wall_clock_millis: Some(LIMIT_MS),
            max_active_millis: Some(LIMIT_MS),
            ..AgentBudgetCeilings::unbounded()
        })),
    )
    .await;
    settle(&fx).await;
    let model = model_call(&fx, 1).await;
    let turn = fx.dispatcher.answer(&model).await;
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    Box::pin(run.apply(result_of(&model, turn), &AgentExchangeRouter::new(), now))
        .await
        .expect("the model's turn applies");
    assert!(
        loop_state(&fx).await.proposal().is_some(),
        "the proposal waits for the task's decision"
    );
    assert_live(&fx, "resting on its proposal").await;

    let held = budget(&fx).await;
    assert!(
        !held.active_clock_stopped(),
        "no person is asked: the clock runs"
    );
    let past = deadline_of(&fx).await.max(active_end_of(&fx).await) + 500;
    move_clock(&fx, past);
    let snapshot = snapshot_now(&fx).await;
    assert!(snapshot.has_pending_proposal, "it rests on its proposal");
    assert_eq!(
        (snapshot.time_limit_at, snapshot.next_wake),
        (None, None),
        "past both limits, resting on its proposal"
    );
    assert_fire_changes_nothing(&fx, past + 1, "fire-on-the-proposal", "past both limits").await;
    assert_live(&fx, "after the fire").await;
    assert_eq!(
        fx.task_snapshot().await.rejection_count,
        0,
        "the task has not seen the proposal"
    );

    settle(&fx).await;
    assert_eq!(
        fx.task_snapshot().await.rejection_count,
        1,
        "the task refused the proposal, with feedback"
    );
    let exhaustion = assert_ended_out_of(
        &fx,
        AgentBudgetDimension::WallClock,
        "at the next turn's charge",
    )
    .await;
    assert_eq!(exhaustion.limit, LIMIT_MS);
    assert!(
        loop_state(&fx)
            .await
            .effects()
            .iter()
            .all(|effect| effect.kind() != AgentRunEffectKind::ModelCall || effect.turn == 1),
        "no second model call was committed"
    );
}

/// A model turn that hands the task off to the billing specialist.
fn handing_off() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Transferring the ticket to billing.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-handoff").expect("the call id is valid"),
                handoff_tool_id(),
                json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
            )
            .expect("the tool call is bounded"),
        )
}

/// The handoff's task definition, under an elapsed limit of `LONG_MS` and an
/// active limit it never reaches first. Its per-run allocation is bounded, as in `handoff_record.rs`, so the task
/// can afford the target's generation beside the source's escrow, which
/// stays open across the transfer.
fn handoff_definition() -> AgentTaskDefinition {
    let mut per_run = AgentBudgetAllocation::unbounded();
    per_run.set(AgentBudgetDimension::LoopIterations, Some(3));
    task_definition()
        .with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(12),
            max_wall_clock_millis: Some(LONG_MS),
            max_active_millis: Some(2 * LONG_MS),
            ..AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(per_run)
}

/// A world whose run hands its task off in its first turn, and whose send
/// is out: handed to the sink and not yet answered. The handoff's cell is
/// still `Pending`. The target agent exists when `target` is set.
async fn handoff_send_out(target: bool) -> Fixture {
    let fx = Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn(handing_off())
            .with_turn(proposing()),
    ))
    .with_delegation(handoff_config());
    let executor = ApplyingHandoffExecutor::over(&fx);
    let _ = fx.dispatcher.clone().with_a2a_handoff_executor(executor);
    Box::pin(fx.instantiate_agent()).await;
    if target {
        Box::pin(fx.instantiate_agent_at(handoff_target_scope())).await;
    }
    Box::pin(fx.apply_task_command(goal_task_creation_command(
        handoff_definition(),
        goal_spec_draft(goal_spec_with_handoff(), true),
    )))
    .await
    .expect("the goal task creates");

    // Drive the run until its handoff's send is out, without answering it.
    for _ in 0..8 {
        Box::pin(fx.settle_task_at(&task_scope()))
            .await
            .expect("the task settles");
        let now = fx.now();
        let mut run = fx.run();
        run.recover(now).await.expect("the run recovers");
        Box::pin(run.settle_side_effects(&fx.router, now))
            .await
            .expect("the run settles");
        let out = run
            .state()
            .expect("the run state reads")
            .loop_state()
            .is_some_and(|held| {
                held.effects().iter().any(|effect| {
                    effect.is_outstanding() && effect.kind() == AgentRunEffectKind::A2aSendCall
                })
            });
        if out {
            break;
        }
        Box::pin(fx.dispatcher.drive(&mut run, &fx.router, fx.now()))
            .await
            .expect("the dispatcher drives");
    }
    fx
}

/// A world whose run hands its task off in its first turn and rests
/// awaiting its target's answer. The send went out, and its executor
/// recorded the transfer on the task over a router that delivers nothing.
/// No task settle has run since, so the target has not had its offer. The
/// target agent exists when `target` is set, and accepts the offer; without
/// it the offer is refused.
async fn awaiting_the_handoff(target: bool) -> Fixture {
    let fx = Box::pin(handoff_send_out(target)).await;

    // Answer the send once: the transfer is recorded, and nothing delivers.
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    let answered = Box::pin(fx.dispatcher.drive(&mut run, &fx.router, fx.now()))
        .await
        .expect("the send answers");
    assert!(answered >= 1, "the handoff's send was answered");
    drop(run);

    let held = loop_state(&fx).await;
    let cell = held.handoff().expect("the run holds its handoff");
    assert!(
        matches!(cell.status, AgentHandoffStatus::Sent { .. }),
        "the handoff awaits its target: {:?}",
        cell.status
    );
    assert_eq!(held.phase(), AgentLoopPhase::AwaitingChildren);
    assert_eq!(status(&fx).await, AgentRunStatus::Running);
    assert!(
        !held.budget().active_clock_stopped(),
        "the wait for a handoff's answer is not a fan-in wait: the clock runs (issue #336)"
    );
    fx
}

/// A run awaiting its handoff's answer is not ended by the fire, however
/// far past its limit: its target's answer decides. Ended there, the run
/// would hold a handoff its target could still accept, and the acceptance
/// would record `HandedOff` on a run that ended `Failed`. While it waits,
/// the snapshot reports no instant a time limit ends it and no wake for
/// one, and a fire past the deadline finds nothing to do.
///
/// The target accepts, and the run ends `HandedOff`, its status and its
/// reason agreeing.
#[tokio::test]
async fn a_run_awaiting_its_handoff_is_left_to_the_answer() {
    let fx = Box::pin(awaiting_the_handoff(true)).await;
    assert_reported(&fx, None, "awaiting the handoff's answer").await;
    let deadline = deadline_of(&fx).await;
    move_clock(&fx, deadline + 500);
    assert_reported(&fx, None, "past the deadline, awaiting the answer").await;
    assert_fire_changes_nothing(
        &fx,
        deadline + 1_000,
        "fire-on-the-handoff",
        "past the deadline, awaiting the answer",
    )
    .await;
    assert_live(&fx, "after the fire").await;

    for _ in 0..8 {
        Box::pin(fx.settle_task_at(&task_scope()))
            .await
            .expect("the task settles");
    }
    let ended = stored(&fx).await;
    let run = ended.run().expect("the run accepted");
    assert_eq!(run.status, AgentRunStatus::HandedOff, "the target accepted");
    assert!(
        matches!(
            run.terminal_reason,
            Some(AgentRunTerminalReason::HandedOff { .. })
        ),
        "the reason agrees with the status: {:?}",
        run.terminal_reason
    );
    assert!(
        matches!(
            run.loop_state.handoff().map(|cell| &cell.status),
            Some(AgentHandoffStatus::Accepted { .. })
        ),
        "the handoff settled accepted"
    );
    let task = fx.task_snapshot().await;
    let assignment = task.assignment.as_ref().expect("the task is assigned");
    assert_eq!(
        assignment.agent.as_str(),
        HANDOFF_TARGET,
        "the target owns the task"
    );
}

/// A run whose target refuses its handoff resumes, and its next turn's
/// charge ends it when it is over a limit. The fire left it to the answer,
/// and the answer gave it its work back.
#[tokio::test]
async fn a_refused_handoff_resumes_the_run_into_its_limit() {
    let fx = Box::pin(awaiting_the_handoff(false)).await;
    let deadline = deadline_of(&fx).await;
    assert_fire_changes_nothing(
        &fx,
        deadline + 1_000,
        "fire-on-the-handoff",
        "past the deadline, awaiting the answer",
    )
    .await;
    assert_live(&fx, "after the fire").await;

    for _ in 0..8 {
        Box::pin(fx.settle_task_at(&task_scope()))
            .await
            .expect("the task settles");
    }
    let held = loop_state(&fx).await;
    assert!(
        matches!(
            held.handoff().map(|cell| &cell.status),
            Some(AgentHandoffStatus::Refused { .. })
        ),
        "the target refused: {:?}",
        held.handoff().map(|cell| &cell.status)
    );
    settle(&fx).await;
    let exhaustion = assert_ended_out_of(
        &fx,
        AgentBudgetDimension::WallClock,
        "at the next turn's charge",
    )
    .await;
    assert_eq!(exhaustion.limit, LONG_MS);
    assert!(
        loop_state(&fx)
            .await
            .effects()
            .iter()
            .all(|effect| effect.kind() != AgentRunEffectKind::ModelCall || effect.turn == 1),
        "no second model call was committed"
    );
}

/// A run whose handoff's send is out, handed to the sink with no answer
/// yet, is left to the answer as well. The task has not recorded the
/// transfer, so the cell is still `Pending`, but the send has left the run
/// and the target could still accept it. Past the deadline the snapshot
/// reports no instant a time limit ends the run, and a fire finds nothing
/// to do.
#[tokio::test]
async fn a_run_whose_handoff_send_is_out_is_left_to_the_answer() {
    let fx = Box::pin(handoff_send_out(true)).await;
    let held = loop_state(&fx).await;
    let cell = held.handoff().expect("the run holds its handoff");
    assert_eq!(
        cell.status,
        AgentHandoffStatus::Pending,
        "the task has not recorded the transfer"
    );
    let send = handoff_send(&fx).await;
    assert_eq!(send.status, AgentRunEffectStatus::Ready, "the send is out");
    assert!(ever_sent(&fx, &send), "the send reached the sink");
    let deadline = deadline_of(&fx).await;
    move_clock(&fx, deadline + 500);
    assert_reported(&fx, None, "past the deadline, the send out").await;
    assert_fire_changes_nothing(
        &fx,
        deadline + 1_000,
        "fire-on-the-send",
        "past the deadline, the send out",
    )
    .await;
    assert_live(&fx, "after the fire").await;
}

/// Effect policies under which every A2A send, a handoff's among them,
/// waits behind an approval.
fn gated_sends() -> AgentEffectPolicies {
    AgentEffectPolicies::new()
        .with_a2a_send_spec(
            AgentEffectSpec::idempotent(2)
                .expect("the spec is valid")
                .with_checkpoint_required(),
        )
        .expect("the gated send spec is valid")
}

/// The handoff's send, as the run now holds it.
async fn handoff_send(fx: &Fixture) -> AgentRunEffect {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::A2aSendCall)
        .cloned()
        .expect("the run holds its handoff's send")
}

/// A world whose run hands its task off in its first turn under an A2A
/// send policy that requires an approval. The handoff is committed, its
/// cell `Pending`, and its send waits behind the approval: it has not left
/// the run. The run rests `WaitingForApproval`.
async fn handing_off_behind_an_approval() -> Fixture {
    let fx = Fixture::with_sink(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn(handing_off())
                .with_turn(proposing()),
        ),
        InMemoryAgentRunEffectSink::new(),
        gated_sends(),
        Arc::new(AtomicU64::new(1)),
    )
    .with_delegation(handoff_config());
    Box::pin(fx.instantiate_agent()).await;
    Box::pin(fx.apply_task_command(goal_task_creation_command(
        handoff_definition(),
        goal_spec_draft(goal_spec_with_handoff(), true),
    )))
    .await
    .expect("the goal task creates");
    Box::pin(commit_the_turn(&fx)).await;

    let held = loop_state(&fx).await;
    let cell = held.handoff().expect("the run holds its handoff");
    assert_eq!(
        cell.status,
        AgentHandoffStatus::Pending,
        "the handoff is committed"
    );
    let send = handoff_send(&fx).await;
    assert_eq!(
        send.status,
        AgentRunEffectStatus::Pending,
        "the send has not left the run"
    );
    assert_eq!(
        send.effect_id, cell.record.effect,
        "it is the handoff's send"
    );
    let _gate = gate_of(&held, &send);
    assert!(!ever_sent(&fx, &send), "the send has not reached the sink");
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForApproval);
    fx
}

/// A run whose handoff's send waits behind an approval has handed its task
/// to no one: the send has not left the run, and no target can accept it.
/// So a time limit ends it like any run whose call waits unsent behind a
/// gate. From the park on, the snapshot reports the elapsed deadline as the
/// instant a time limit ends the run and as its next wake, so the person
/// asked can be shown it. A fire a millisecond early finds nothing to do.
/// The fire at the deadline ends the run out of elapsed time: the send is
/// cancelled where it stood and never made, the handoff settles `Failed`,
/// and the approval is closed.
#[tokio::test]
async fn a_handoff_whose_send_waits_behind_an_approval_is_ended_at_the_limit() {
    let fx = Box::pin(handing_off_behind_an_approval()).await;
    let send = handoff_send(&fx).await;
    let deadline = deadline_of(&fx).await;
    assert_reported(&fx, Some(deadline), "the send waits behind its approval").await;

    assert_fire_changes_nothing(&fx, deadline - 1, "fire-early", "a millisecond early").await;

    assert_fire_acts(&fx, deadline, "fire-at-the-deadline").await;
    let exhaustion =
        assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the deadline").await;
    assert_eq!(
        (exhaustion.limit, exhaustion.consumed),
        (LONG_MS, LONG_MS),
        "the time elapsed at the fire"
    );
    let held = loop_state(&fx).await;
    assert!(
        matches!(
            held.handoff().map(|cell| &cell.status),
            Some(AgentHandoffStatus::Failed { .. })
        ),
        "the handoff settled failed: {:?}",
        held.handoff().map(|cell| &cell.status)
    );
    assert_never_sent(&fx, std::slice::from_ref(&send), "at the deadline").await;
    let ended = snapshot_now(&fx).await;
    assert!(
        ended.open_checkpoints.is_empty(),
        "the approval is closed: {:?}",
        ended.open_checkpoints
    );
    assert_eq!(
        (ended.time_limit_at, ended.next_wake),
        (None, None),
        "an ended run is not woken"
    );
}

/// The fire ends a run while a tool call is out (design case 7). The end is
/// decided and recorded at the fire, and the run waits, `Cancelling`, for
/// the call it sent; nothing reports a time limit for it any more. When the
/// call's result lands, the result is taken and the run ends under the
/// exhaustion the fire recorded.
#[tokio::test]
async fn the_end_waits_for_a_call_out() {
    const ACTIVE_MS: u64 = 1_000;

    let fx = Box::pin(world(&["a"], &[], ACTIVE_MS, None)).await;
    let a = call_to(&fx, "a").await;
    assert_eq!(a.status, AgentRunEffectStatus::Ready, "a is out");
    let end = active_end_of(&fx).await;
    assert_reported(&fx, Some(end), "while a is out").await;

    assert_fire_acts(&fx, end, "fire-at-the-active-end").await;
    let exhaustion = assert_end_waits(
        &fx,
        AgentBudgetDimension::ActiveTime,
        AgentRunStatus::Cancelling,
        "at the active end",
    )
    .await;
    assert_eq!(
        (exhaustion.limit, exhaustion.consumed),
        (ACTIVE_MS, ACTIVE_MS)
    );
    assert!(ever_sent(&fx, &a), "a went out before the end");
    assert_eq!(
        call_to(&fx, "a").await.status,
        AgentRunEffectStatus::Ready,
        "a is still out"
    );
    assert_reported(&fx, None, "while the end waits").await;

    move_clock(&fx, end + 700);
    answer(&fx, &a).await;
    assert_eq!(
        call_to(&fx, "a").await.status,
        AgentRunEffectStatus::Succeeded,
        "the result is taken"
    );
    let ended = assert_ended_out_of(
        &fx,
        AgentBudgetDimension::ActiveTime,
        "when the call's result lands",
    )
    .await;
    assert_eq!(ended, exhaustion, "under the exhaustion the fire recorded");
}

/// Two fires past the limit end the run once (design case 14): the second
/// finds it ended, answers `Unchanged` and writes nothing.
#[tokio::test]
async fn two_fires_end_the_run_once() {
    let fx = Box::pin(world_under(&["a"], &["a"], elapsed_definition(LONG_MS))).await;
    let deadline = deadline_of(&fx).await;

    assert_fire_acts(&fx, deadline + 10, "first-fire").await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "after the first fire").await;
    let terminal_at = stored(&fx)
        .await
        .run()
        .expect("the run accepted")
        .terminal_at;
    assert_eq!(terminal_at, Some(AgentTimestampMillis::new(deadline + 10)));

    assert_fire_changes_nothing(&fx, deadline + 1_000, "second-fire", "the second fire").await;
}

/// A run whose active clock crosses its limit and then stops before any
/// fire is ended by the next fire (design case 15). The call is out when
/// the limit passes, and its unknown outcome lands after it, so the park
/// counts the run past its limit. Stopped, it still reports the instant it
/// crossed, which is already due, as the instant a time limit ends it and
/// as its next wake. The fire decides its end, and it waits,
/// `WaitingForReconciliation`, for the answer. The answer ends it, and the
/// call is not sent again.
#[tokio::test]
async fn a_run_stopped_and_already_over_is_ended_by_the_next_fire() {
    const ACTIVE_MS: u64 = 1_000;

    let fx = Box::pin(world(&["a"], &[], ACTIVE_MS, None)).await;
    let a = call_to(&fx, "a").await;
    let end = active_end_of(&fx).await;
    move_clock(&fx, end + 100);
    answer_unknown(&fx, &a).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForReconciliation);
    let held = budget(&fx).await;
    assert!(held.active_clock_stopped(), "the park stops the clock");
    assert_eq!(
        held.active_end(),
        Some(AgentTimestampMillis::new(end)),
        "it reports the instant it crossed"
    );

    move_clock(&fx, end + 5_000);
    let snapshot = snapshot_now(&fx).await;
    assert_eq!(snapshot.time_limit_at, held.active_end());
    assert_eq!(snapshot.next_wake, held.active_end());
    assert!(
        snapshot.time_limit_at <= Some(snapshot.observed_at),
        "it is already due"
    );

    assert_fire_acts(&fx, end + 5_000, "fire-on-the-park").await;
    let exhaustion = assert_end_waits(
        &fx,
        AgentBudgetDimension::ActiveTime,
        AgentRunStatus::WaitingForReconciliation,
        "after the fire",
    )
    .await;
    assert_eq!(
        (exhaustion.limit, exhaustion.consumed),
        (ACTIVE_MS, ACTIVE_MS + 100),
        "the active time the park froze"
    );
    assert_reported(&fx, None, "while the end waits for the answer").await;

    apply(&fx, not_executed(&a, "not-executed-a")).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::ActiveTime, "after the answer").await;
    let held = call_to(&fx, "a").await;
    assert_eq!(held.generation, a.generation, "a is not sent again");
    assert_eq!(held.status, AgentRunEffectStatus::Cancelled);
}

/// A run whose clock stopped past its active limit and started again
/// before any fire reports its start less the time over, which is due as
/// well (carried from the active end's doc). Nothing in the pass that
/// started it checks the time: the turn still has a call out, so it does
/// not rest, and the send step takes no call. The fire ends it.
#[tokio::test]
async fn a_clock_started_again_past_its_limit_is_ended_by_the_fire() {
    const ACTIVE_MS: u64 = 1_000;

    let fx = Box::pin(world(&["a", "b"], &[], ACTIVE_MS, None)).await;
    let (a, b) = (call_to(&fx, "a").await, call_to(&fx, "b").await);
    let end = active_end_of(&fx).await;
    move_clock(&fx, end + 100);
    answer_unknown(&fx, &a).await;
    assert_eq!(status(&fx).await, AgentRunStatus::WaitingForReconciliation);

    let restart = end + 5_000;
    move_clock(&fx, restart);
    let outcome = fx.dispatcher.answer(&a).await;
    apply(
        &fx,
        AgentRunEntityCommand::ResolveIndeterminateEffect {
            operation_id: decision_key("executed-a"),
            effect_id: a.effect_id.clone(),
            generation: a.generation,
            resolution: Box::new(AgentEffectResolution::ConfirmedExecuted {
                outcome: Box::new(outcome),
            }),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    )
    .await;
    assert_live(&fx, "after the answer").await;
    assert_eq!(
        call_to(&fx, "b").await.status,
        AgentRunEffectStatus::Ready,
        "b is still out"
    );
    let held = budget(&fx).await;
    assert!(!held.active_clock_stopped(), "the answer starts the clock");
    assert_eq!(
        held.active_end(),
        Some(AgentTimestampMillis::new(restart - 100)),
        "its start less the time over"
    );
    assert_reported(&fx, Some(restart - 100), "started again past its limit").await;

    assert_fire_acts(&fx, restart + 1_000, "fire-after-the-restart").await;
    let exhaustion = assert_end_waits(
        &fx,
        AgentBudgetDimension::ActiveTime,
        AgentRunStatus::Cancelling,
        "after the fire",
    )
    .await;
    assert_eq!(
        (exhaustion.limit, exhaustion.consumed),
        (ACTIVE_MS, ACTIVE_MS + 100 + 1_000),
        "the time over, and the stretch since the restart"
    );
    answer(&fx, &b).await;
    assert_ended_out_of(
        &fx,
        AgentBudgetDimension::ActiveTime,
        "when b's result lands",
    )
    .await;
}

/// A world whose run fans out to two children in its first turn, under
/// `definition`'s ceilings, awaits them both and rests on the wait. Its
/// second turn proposes.
async fn waiting_on_children(definition: AgentTaskDefinition) -> Fixture {
    let fx = fan_out_fixture(SkillNamedExecutor::new());
    Box::pin(create_goal_task(&fx, definition)).await;
    Box::pin(fx.pump())
        .await
        .expect("the run parks awaiting its children");
    assert_waits_on_children(&fx, "once its sends answered").await;
    fx
}

/// Instantiates the agent and creates the fan-out goal task under
/// `definition`.
async fn create_goal_task(fx: &Fixture, definition: AgentTaskDefinition) {
    Box::pin(fx.instantiate_agent()).await;
    Box::pin(fx.apply_task_command(goal_task_creation_command(
        definition,
        goal_spec_draft(goal_spec_with_fan_out(None, None), true),
    )))
    .await
    .expect("the goal task creates");
}

/// Asserts the run rests on a closed group no policy has resolved yet.
async fn assert_waits_on_children(fx: &Fixture, at: &str) {
    let parked = loop_state(fx).await;
    assert_eq!(parked.phase(), AgentLoopPhase::AwaitingChildren, "{at}");
    assert!(parked.awaits_fan_in(), "{at}: the group is unresolved");
    assert_eq!(status(fx).await, AgentRunStatus::Running, "{at}");
}

/// A run waiting on its children past its elapsed limit is ended by the
/// fire, through the ordinary end path (review focus 3): both limits are
/// its own. It ends there and then, waiting for neither child, and the same
/// write owes each of them a cancel (issue #337). What the children do with
/// it is `budget_end_cancels_children.rs`'s.
#[tokio::test]
async fn a_run_waiting_on_its_children_is_ended_at_its_elapsed_limit() {
    let fx = Box::pin(waiting_on_children(elapsed_definition(LONG_MS))).await;
    let created = loop_state(&fx).await.delegations().len();
    assert_eq!(created, 2, "both children were created");
    let deadline = deadline_of(&fx).await;
    assert_reported(&fx, Some(deadline), "awaiting its children").await;

    assert_fire_acts(&fx, deadline, "fire-on-the-children").await;
    let exhaustion =
        assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the deadline").await;
    assert_eq!((exhaustion.limit, exhaustion.consumed), (LONG_MS, LONG_MS));
    assert_eq!(
        stored(&fx)
            .await
            .run()
            .expect("the run accepted")
            .terminal_at,
        Some(AgentTimestampMillis::new(deadline)),
        "it ended at the fire"
    );
    // Neither child exists behind this executor, so each cancel comes back
    // refused.
    for cell in loop_state(&fx).await.delegations().values() {
        assert!(
            matches!(
                cell.cancel,
                Some(rakka_agent::AgentDelegationCancelOutcome::Refused { .. })
            ),
            "each child was sent its cancel: {:?}",
            cell.cancel
        );
    }
}

/// A fire past a time limit finds a run that is winding down for a cancel
/// as it is (review focus 4). The cancel lands 100 ms past the active end,
/// with the call still out, and its write freezes the run's active time
/// past the limit: the ledger alone reports the instant it crossed, already
/// due. Only the run's winding down keeps the snapshot from reporting it and
/// the fire from ending the run: the fire answers `Unchanged`, and the run's
/// reason stays the cancel's. The run then ends cancelled when its call
/// comes back.
#[tokio::test]
async fn a_fire_finds_a_cancelling_run_as_it_is() {
    const ACTIVE_MS: u64 = 1_000;

    let fx = Box::pin(world(&["a"], &[], ACTIVE_MS, None)).await;
    let a = call_to(&fx, "a").await;
    let end = active_end_of(&fx).await;
    move_clock(&fx, end + 100);
    let envelope = readable_run_cancel(&fx, generation(&fx).await);
    let mut run = fx.run();
    let reply = run
        .accept(&envelope, &fx.router, fx.now())
        .await
        .expect("the delivery succeeds");
    assert!(reply.result().is_accepted(), "{:?}", reply.result());
    let cancelling = stored(&fx).await;
    let run = cancelling.run().expect("the run accepted");
    assert_eq!(
        run.status,
        AgentRunStatus::Cancelling,
        "the run waits for its call"
    );
    let reason = run.terminal_reason.clone();
    assert!(
        matches!(
            reason,
            Some(AgentRunTerminalReason::CancellationRequested { .. })
        ),
        "{reason:?}"
    );
    let held = budget(&fx).await;
    assert!(held.active_clock_stopped(), "the wind-down stops the clock");
    assert_eq!(
        held.active_millis(AgentTimestampMillis::new(end + 500)),
        Some(ACTIVE_MS + 100),
        "the cancel froze the run's active time past its limit"
    );
    assert_eq!(
        held.time_limit_at(),
        Some(AgentTimestampMillis::new(end)),
        "the ledger alone reports the instant it crossed"
    );
    assert_reported(&fx, None, "while it winds down").await;

    assert_fire_changes_nothing(
        &fx,
        end + 500,
        "fire-on-the-cancel",
        "past the active limit",
    )
    .await;

    answer(&fx, &a).await;
    let ended = stored(&fx).await;
    let run = ended.run().expect("the run accepted");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(run.terminal_reason, reason, "the cancel's reason");
}

// ---------------------------------------------------------------------------
// The wait for a fan-in stops the active clock (issue #336)
// ---------------------------------------------------------------------------

/// Ten minutes, the active limit of the coordinators below.
const TEN_MINUTES_MS: u64 = 600_000;

/// An hour, how long their children take.
const HOUR_MS: u64 = 3_600_000;

/// More than the fixture's clock moves by itself over a whole test. An
/// active time below it holds the coordinator's own turns and nothing of a
/// wait.
const OWN_TURNS_MS: u64 = 1_000;

/// Delivers `child`'s result to the run, at the fixture's next instant.
async fn deliver_child_result(
    fx: &Fixture,
    (delegation, child_task): &(AgentDelegationId, AgentTaskId),
) {
    let envelope = child_result_envelope(fx, delegation, child_task, AgentTaskStatus::Completed);
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    let reply = Box::pin(run.accept(&envelope, &fx.router, now))
        .await
        .expect("the delivery succeeds");
    assert!(reply.result().is_accepted(), "{:?}", reply.result());
}

/// Asserts the run completed, and that its active time holds its own turns
/// alone, however long it waited.
async fn assert_completed_on_its_own_turns(fx: &Fixture) {
    assert_eq!(status(fx).await, AgentRunStatus::Completed);
    let active = budget(fx)
        .await
        .active_millis(AgentTimestampMillis::new(clock_now(fx)))
        .expect("the run has an active limit");
    assert!(
        active < OWN_TURNS_MS,
        "the run's active time holds its own turns alone, not {active} ms"
    );
}

/// A coordinator with ten minutes of active time waits an hour for its
/// children, and its timers fire all the while. No fire finds anything to
/// do, no snapshot names an instant a time limit ends it, and the first
/// child's result, which leaves it waiting for the second, leaves its clock
/// standing still. Then it wakes, reads the results and completes.
#[tokio::test]
async fn the_wait_for_its_children_stops_a_coordinators_active_clock() {
    let fx = Box::pin(waiting_on_children(active_definition(TEN_MINUTES_MS, None))).await;
    let parked = budget(&fx).await;
    assert!(parked.active_clock_stopped(), "the wait stops the clock");
    assert_eq!(parked.active_end(), None, "no active end can be told");
    assert_reported(&fx, None, "waiting on its children").await;

    let children = committed_children(&fx).await;
    let began = clock_now(&fx);
    for fire in 1..=11_u64 {
        let at = began + fire * HOUR_MS / 12;
        assert_fire_changes_nothing(&fx, at, &format!("fire-{fire}"), "waiting").await;
        if fire == 6 {
            deliver_child_result(&fx, &children[0]).await;
            assert_waits_on_children(&fx, "after the first result").await;
            assert!(
                budget(&fx).await.active_clock_stopped(),
                "the wait goes on, and the clock stands still"
            );
            assert_reported(&fx, None, "waiting on the second child").await;
        }
    }

    move_clock(&fx, began + HOUR_MS);
    deliver_child_result(&fx, &children[1]).await;
    Box::pin(fx.pump())
        .await
        .expect("the run reads the results");
    assert_completed_on_its_own_turns(&fx).await;
}

/// What the children do with their time is no part of it. One of them is a
/// person's task, and the person takes the hour to answer it.
#[tokio::test]
async fn a_childs_wait_for_a_person_does_not_count_against_its_coordinator() {
    let fx = Box::pin(waiting_on_children(active_definition(TEN_MINUTES_MS, None))).await;
    let children = committed_children(&fx).await;
    let (delegation, child_task) = &children[0];
    create_real_child(&fx, delegation, child_task, SKILL).await;
    deliver_child_result(&fx, &children[1]).await;

    let answered = clock_now(&fx) + HOUR_MS;
    assert_fire_changes_nothing(&fx, answered, "fire-on-the-person", "a person decides").await;
    let tenant = TenantId::new(TENANT);
    let child =
        AgentTaskScope::new(tenant.clone(), child_task.clone()).expect("the scope is valid");
    fx.apply_task_command_at(
        &child,
        AgentTaskEntityCommand::SubmitHumanResult {
            operation_id: human_result_operation_id(&tenant, child_task, "answer")
                .expect("the operation id derives"),
            submission: Box::new(AgentHumanResultSubmission {
                principal: "operator".to_string(),
                definition_id: task_definition_id(),
                definition_version: AgentRevisionNumber::INITIAL,
                result_schema: schema("ticket-result"),
                content: AgentTaskContent::inline(json!({ "answer": "resolved" }))
                    .expect("the content is inline-bounded"),
                evidence: Vec::new(),
                causation_id: AgentCausationId::new("cause-answer"),
                submitted_at: AgentTimestampMillis::new(answered),
            }),
        },
    )
    .await
    .expect("the person's answer is taken");
    for _ in 0..4 {
        Box::pin(fx.settle_task_at(&child))
            .await
            .expect("the child reports its end");
    }
    Box::pin(fx.pump())
        .await
        .expect("the run reads the results");
    assert_completed_on_its_own_turns(&fx).await;
}

/// The elapsed limit bounds the wait. The snapshot reports its deadline all
/// through it, long after the active limit would have been reached, and the
/// fire at the deadline ends the run on the elapsed limit.
#[tokio::test]
async fn the_elapsed_limit_still_ends_a_run_that_waits_on_its_children() {
    let both = task_definition().with_budgets(AgentBudgetCeilings {
        max_wall_clock_millis: Some(HOUR_MS),
        max_active_millis: Some(TEN_MINUTES_MS),
        ..AgentBudgetCeilings::unbounded()
    });
    let fx = Box::pin(waiting_on_children(both)).await;
    let deadline = deadline_of(&fx).await;
    assert_reported(&fx, Some(deadline), "waiting on its children").await;
    assert_fire_changes_nothing(&fx, deadline - 1, "fire-early", "a millisecond early").await;
    assert_reported(&fx, Some(deadline), "just before the deadline").await;
    assert_fire_acts(&fx, deadline, "fire-at-the-deadline").await;
    let exhaustion =
        assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the deadline").await;
    assert_eq!((exhaustion.limit, exhaustion.consumed), (HOUR_MS, HOUR_MS));
}

/// The clock starts again when the group resolves. Here the wait's own
/// deadline resolves it, an hour in: the snapshot reports an active end once
/// more, which allows the run what it had left, and a run still at work then
/// is ended there.
#[tokio::test]
async fn active_time_counts_again_once_the_group_resolves() {
    let mut fan_out = calling(&[]);
    for (call_id, tool, arguments) in [
        (
            "delegate-1",
            delegation_tool_id(),
            json!({ "skill": SKILL, "input": { "text": "hello" } }),
        ),
        ("await-1", fan_in_tool_id(), json!({ "deadline": HOUR_MS })),
    ] {
        fan_out = fan_out.with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new(call_id).expect("the call id is valid"),
                tool,
                arguments,
            )
            .expect("the tool call is bounded"),
        );
    }
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn_for(1, fan_out)
                .with_turn_for(2, proposing()),
        )
        .with_a2a_send_executor(SkillNamedExecutor::new()),
    )
    .with_delegation(delegation_config_with_fan_in());
    Box::pin(create_goal_task(
        &fx,
        active_definition(TEN_MINUTES_MS, None),
    ))
    .await;
    Box::pin(fx.pump()).await.expect("the run parks");
    assert_waits_on_children(&fx, "once its send answered").await;
    let (used, _, stopped) = clock(&fx).await;
    assert!(stopped, "the wait stops the clock");

    move_clock(&fx, HOUR_MS);
    apply(
        &fx,
        AgentRunEntityCommand::FireFanInDeadline {
            operation_id: decision_key("the-wait-is-over"),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    )
    .await;
    let model = model_call(&fx, 2).await;
    assert!(
        !budget(&fx).await.active_clock_stopped(),
        "the run is at work again"
    );
    let end = HOUR_MS + TEN_MINUTES_MS - used;
    assert_reported(&fx, Some(end), "its next turn's call is out").await;
    assert_fire_changes_nothing(&fx, end - 1, "fire-early", "a millisecond early").await;

    assert_fire_acts(&fx, end, "fire-at-the-end").await;
    let exhaustion = assert_end_waits(
        &fx,
        AgentBudgetDimension::ActiveTime,
        AgentRunStatus::Cancelling,
        "after the fire",
    )
    .await;
    assert_eq!(
        (exhaustion.limit, exhaustion.consumed),
        (TEN_MINUTES_MS, TEN_MINUTES_MS)
    );
    answer(&fx, &model).await;
    assert_ended_out_of(
        &fx,
        AgentBudgetDimension::ActiveTime,
        "when the model's answer lands",
    )
    .await;
}

/// A coordinator whose own call is still out is at work, though its group is
/// closed and waits too: its clock runs until the call comes back.
#[tokio::test]
async fn a_coordinator_with_a_call_of_its_own_out_is_timed() {
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn_for(1, fan_out_turn().with_tool_call(call("a")))
                .with_turn_for(2, proposing()),
        )
        .with_a2a_send_executor(SkillNamedExecutor::new()),
    )
    .with_delegation(delegation_config_with_fan_in());
    Box::pin(create_goal_task(
        &fx,
        active_definition(TEN_MINUTES_MS, None),
    ))
    .await;
    // The task assigns the run; its model answers, and both sends do. The
    // call to `a` stays out.
    Box::pin(fx.settle_task_at(&task_scope()))
        .await
        .expect("the task assigns the run");
    commit_the_turn(&fx).await;
    let sends: Vec<AgentRunEffect> = loop_state(&fx)
        .await
        .effects()
        .iter()
        .filter(|effect| effect.kind() == AgentRunEffectKind::A2aSendCall)
        .cloned()
        .collect();
    assert_eq!(sends.len(), 2);
    for send in &sends {
        answer(&fx, send).await;
    }
    let held = loop_state(&fx).await;
    assert_eq!(held.phase(), AgentLoopPhase::AwaitingTools);
    assert!(held.awaits_fan_in(), "the group is closed and unresolved");
    assert!(
        !held.budget().active_clock_stopped(),
        "the run's own call is out: the clock runs"
    );
    let end = active_end_of(&fx).await;
    assert_reported(&fx, Some(end), "its own call is out").await;

    move_clock(&fx, end - 100);
    let a = call_to(&fx, "a").await;
    answer(&fx, &a).await;
    assert_waits_on_children(&fx, "once its call came back").await;
    let rested = budget(&fx).await;
    assert!(rested.active_clock_stopped(), "it only waits now");
    assert_eq!(
        rested.active_millis(AgentTimestampMillis::new(end + HOUR_MS)),
        Some(TEN_MINUTES_MS - 100),
        "the time its call took counts, and the wait does not"
    );
}

/// Rewrites the run's record with its active clock marked running, as a
/// build before issue #336 left it over a fan-in wait.
async fn mark_the_clock_running(fx: &Fixture) {
    let id = run_scope().persistence_id();
    let stored = DurableStateStore::load(&fx.runs, &id)
        .await
        .expect("the record loads")
        .expect("the record exists");
    let mut value = serde_json::to_value(&stored.state).expect("the record serializes");
    value["run"]["loop_state"]["budget"]["active"]["stopped"] = json!(false);
    let marked = serde_json::from_value(value).expect("the record deserializes");
    fx.runs
        .compare_and_set(&id, stored.revision, marked)
        .await
        .expect("the record as the older build left it persists");
}

/// A coordinator a build before issue #336 left waiting has a clock its
/// record says is running. The run rests on the wait all the same, and has
/// since that write, so nothing of the wait counts: no active end is
/// reported, no fire ends it, and the next write adds nothing, whether it
/// leaves the run waiting or resolves its group.
#[tokio::test]
async fn a_wait_an_older_build_recorded_as_running_does_not_count() {
    let fx = Box::pin(waiting_on_children(active_definition(TEN_MINUTES_MS, None))).await;
    mark_the_clock_running(&fx).await;
    let (used, counted_at, stopped) = clock(&fx).await;
    assert!(!stopped, "as the older build left it");

    assert_reported(&fx, None, "waiting on its children").await;
    assert_fire_changes_nothing(&fx, counted_at + HOUR_MS, "fire-later", "waiting").await;

    let children = committed_children(&fx).await;
    deliver_child_result(&fx, &children[0]).await;
    assert_waits_on_children(&fx, "after the first result").await;
    assert_eq!(
        clock(&fx).await,
        (used, counted_at, true),
        "the write stops the clock where the older build last counted it"
    );

    mark_the_clock_running(&fx).await;
    move_clock(&fx, counted_at + 2 * HOUR_MS);
    deliver_child_result(&fx, &children[1]).await;
    Box::pin(fx.pump())
        .await
        .expect("the run reads the results");
    assert_completed_on_its_own_turns(&fx).await;
}

/// A goal evaluation is the run judging its own work, and one of its turn's
/// effects. One requested during the wait starts the clock, exactly as one
/// requested just before it would have held the turn open and kept the clock
/// running. Its result leaves the run with nothing but the wait, and the
/// clock stands still again.
#[tokio::test]
async fn a_goal_evaluation_requested_during_the_wait_is_timed() {
    let fx = Box::pin(waiting_on_children(active_definition(TEN_MINUTES_MS, None))).await;
    let (used, _, _) = clock(&fx).await;
    let requested = clock_now(&fx) + HOUR_MS;
    move_clock(&fx, requested);
    apply(
        &fx,
        AgentRunEntityCommand::EvaluateGoal {
            operation_id: evaluation_operation_id(&run_scope(), "during-the-wait")
                .expect("the operation id derives"),
            evaluation: Box::new(goal_evaluation_request(AgentRevisionNumber::INITIAL)),
        },
    )
    .await;
    assert_waits_on_children(&fx, "with the evaluation out").await;
    assert_eq!(
        clock(&fx).await,
        (used, requested, false),
        "the evaluation starts the clock, with nothing added for the wait before it"
    );
    let end = requested + TEN_MINUTES_MS - used;
    assert_reported(&fx, Some(end), "with the evaluation out").await;

    let evaluation = loop_state(&fx)
        .await
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::GoalEvaluationCall)
        .cloned()
        .expect("the run holds the evaluation");
    move_clock(&fx, end - 100);
    answer(&fx, &evaluation).await;
    assert_waits_on_children(&fx, "once the evaluation came back").await;
    let rested = budget(&fx).await;
    assert!(rested.active_clock_stopped(), "it only waits now");
    assert_eq!(
        rested.active_millis(AgentTimestampMillis::new(end + HOUR_MS)),
        Some(TEN_MINUTES_MS - 100),
        "the evaluation's time counts, and the wait's does not"
    );
}

/// A memory promotion copies work the run already recorded, and is no part
/// of its turn. One requested during the wait and still out leaves the run
/// at rest: the clock stands still, and a fire finds nothing to do.
#[tokio::test]
async fn a_memory_promotion_during_the_wait_is_not_timed() {
    let memory = AgentRunMemory::new(
        Arc::new(InMemorySessionMemoryStore::new()),
        Arc::new(InMemoryContextSnapshotStore::new()),
    )
    .with_private_store(Arc::new(InMemoryAgentPrivateMemoryStore::new()));
    let fx = fan_out_fixture(SkillNamedExecutor::new()).with_memory(memory);
    Box::pin(create_goal_task(
        &fx,
        active_definition(TEN_MINUTES_MS, None),
    ))
    .await;
    Box::pin(fx.pump()).await.expect("the run parks");
    assert_waits_on_children(&fx, "once its sends answered").await;
    apply(
        &fx,
        AgentRunEntityCommand::PromoteMemory {
            operation_id: promotion_operation_id(&run_scope(), "during-the-wait")
                .expect("the operation id derives"),
            promotion: Box::new(first_entry_promotion()),
        },
    )
    .await;
    assert!(
        loop_state(&fx).await.effects().iter().any(|effect| {
            effect.kind() == AgentRunEffectKind::MemoryPromotionCall && effect.is_outstanding()
        }),
        "the promotion is out"
    );
    assert_waits_on_children(&fx, "with the promotion out").await;
    assert!(budget(&fx).await.active_clock_stopped());
    assert_reported(&fx, None, "with the promotion out").await;
    let later = clock_now(&fx) + HOUR_MS;
    assert_fire_changes_nothing(&fx, later, "fire-later", "with the promotion out").await;
}

/// A person's review of the goal is an evaluation too, and no status shows
/// it: the run stays `Running`, so the review is timed during the wait as it
/// is anywhere else.
#[tokio::test]
async fn a_persons_review_of_the_goal_during_the_wait_is_timed() {
    let fx = Box::pin(waiting_on_children(active_definition(TEN_MINUTES_MS, None))).await;
    let mut review = goal_evaluation_request(AgentRevisionNumber::INITIAL);
    review.method = AgentGoalEvaluationMethod::HumanReview;
    apply(
        &fx,
        AgentRunEntityCommand::EvaluateGoal {
            operation_id: evaluation_operation_id(&run_scope(), "review")
                .expect("the operation id derives"),
            evaluation: Box::new(review),
        },
    )
    .await;
    assert_waits_on_children(&fx, "with the review open").await;
    assert_eq!(loop_state(&fx).await.open_checkpoints().len(), 1);
    let end = active_end_of(&fx).await;
    assert_eq!(
        snapshot_now(&fx).await.time_limit_at,
        Some(AgentTimestampMillis::new(end)),
        "the review is timed"
    );
}
