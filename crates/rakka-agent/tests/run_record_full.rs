//! What a run does when its record is full (issue #266).
//!
//! It still records what it already sent. A result, an unknown outcome and a
//! proposal record work that has already been done, so a full record never
//! refuses them. A refusal would repeat on every retry and leave the run stuck
//! for ever, with a call sent and its answer unrecorded.
//!
//! It starts nothing new. A step that would commit a call to a record past its
//! limit ends the run `Failed` with the code `run-state-too-large`, and the
//! run winds down as it does when a call fails. What the record only owes a
//! session store or a decision sink does not count, so an outage of either
//! fails no run.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use common::{
    assert_decision_stream_whole, child_result_envelope, committed_children, create_real_child,
    delegation_config_with_fan_in, delegation_tool_id, fan_in_tool_id, fill_to, goal_spec,
    goal_spec_draft, goal_spec_with_fan_out, goal_spec_with_workflow, goal_task_creation_command,
    proposing_turn, record_bytes, run_scope, stored, task_definition, workflow_tool_descriptor,
    CountingDecisionSink, SkillNamedExecutor, OVER, SKILL, SKILL_2, TENANT, WORKFLOW_TOOL,
};
use rakka_agent::testkit::{CrashPoint, DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    child_workflow_run_id, claim_append_operation_id, effect_id_for, AgentCheckpointKind,
    AgentClaimAppendExecutor, AgentClaimAppendFinding, AgentClaimAppendProvenance,
    AgentClaimAppendRequest, AgentClaimObjectRequest, AgentCommunalClaimId, AgentDecisionEvent,
    AgentDecisionEventPage, AgentDecisionEventSink, AgentDecisionKind, AgentDecisionWriteStatus,
    AgentDelegationCancelOutcome, AgentDispatchFuture, AgentEffectPolicies, AgentEffectSpec,
    AgentGoalSpec, AgentLoopPhase, AgentModelTurn, AgentObservabilityError,
    AgentObservabilityFuture, AgentRunEffect, AgentRunEffectKind, AgentRunEffectOutcome,
    AgentRunEffectStatus, AgentRunEntityCommand, AgentRunEntityReply, AgentRunMemory,
    AgentRunScope, AgentRunStatus, AgentRunTerminalReason, AgentTaskContent, AgentTaskStatus,
    AgentTaskTerminalReason, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    AgentWorkflowStartReceipt, AgentWorkflowTerminalStatus, InMemoryAgentRunEffectSink,
    InMemoryContextSnapshotStore, InMemorySessionMemoryStore, KnowledgeSpaceId, MemoryEntryRole,
    MemoryError, MemoryFuture, SessionMemoryCursor, SessionMemoryEntry, SessionMemoryPage,
    SessionMemoryStore, SessionPurgeOutcome, SessionRetentionPolicy, TenantId,
    AGENT_RUN_MATERIALIZED_MAX_BYTES, AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentTimestampMillis, PrincipalRef};
use serde_json::json;

type Fixture = common::Fixture;

/// An executor double that records every append it was asked to perform and
/// answers with a derived claim id.
struct RecordingClaimAppendExecutor {
    seen: Mutex<Vec<(AgentClaimAppendRequest, AgentClaimAppendProvenance)>>,
}

impl RecordingClaimAppendExecutor {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
        })
    }
}

impl AgentClaimAppendExecutor for RecordingClaimAppendExecutor {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        append: &'a AgentClaimAppendRequest,
        provenance: &'a AgentClaimAppendProvenance,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentClaimAppendFinding> {
        let mut seen = self
            .seen
            .lock()
            .expect("the append log should not be poisoned");
        seen.push((append.clone(), provenance.clone()));
        let claim = AgentCommunalClaimId::new(format!("claim-{}", seen.len()))
            .expect("the claim id is valid");
        Box::pin(async move { Ok(AgentClaimAppendFinding::Appended { claim }) })
    }
}

fn space(id: &str) -> KnowledgeSpaceId {
    KnowledgeSpaceId::new(id).expect("the space id is valid")
}

/// A claim whose statement differs at each `step`, carrying an inline object
/// of 512 serialized bytes and no evidence.
fn small_claim(step: usize) -> AgentClaimAppendRequest {
    let envelope = serde_json::to_vec(&json!({ "note": "" }))
        .expect("the object encodes")
        .len();
    let object = json!({ "note": "n".repeat(512 - envelope) });
    AgentClaimAppendRequest {
        space: space("space-alpha"),
        subject: format!("finding-{step}"),
        predicate: "links".to_string(),
        object: AgentClaimObjectRequest::Value(
            AgentTaskContent::inline(object).expect("the object is inline-bounded"),
        ),
        confidence_bps: 5_000,
        classification: rakka_agent::MemoryClassification::Unclassified,
        evidence: Vec::new(),
        requested_by: PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "researcher".to_string(),
            display_name: None,
        },
    }
}

async fn apply_append(
    fx: &Fixture,
    step: &str,
    request: AgentClaimAppendRequest,
) -> Result<AgentRunEntityReply, rakka_agent::AgentRunError> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let scope = common::run_scope();
    run.apply(
        AgentRunEntityCommand::AppendClaim {
            operation_id: claim_append_operation_id(&scope, step)
                .expect("the operation id derives"),
            append: Box::new(request),
        },
        &fx.router,
        fx.now(),
    )
    .await
}

fn committed_append(fx_state: &rakka_agent::AgentRunState) -> Vec<AgentRunEffect> {
    fx_state
        .loop_state()
        .map(|loop_state| {
            loop_state
                .effects()
                .iter()
                .filter(|effect| effect.kind() == AgentRunEffectKind::ClaimAppendCall)
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

/// Where the run durably rests: phase, status, turn, and how many effects of
/// any kind are outstanding.
async fn resting_at(fx: &Fixture) -> (AgentLoopPhase, AgentRunStatus, u64, usize) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let state = run.state().expect("state");
    let loop_state = state.loop_state().expect("the loop is started");
    (
        loop_state.phase(),
        state.status().expect("the run exists"),
        loop_state.turn(),
        loop_state.outstanding_effects().count(),
    )
}

/// Records the dispatcher's scripted answer to exactly one effect and nothing
/// else, so a test chooses which result lands first. The refusal, when the
/// run refuses it, is the caller's to judge.
async fn answer_effect(
    fx: &Fixture,
    effect: &AgentRunEffect,
) -> Result<AgentRunEntityReply, rakka_agent::AgentRunError> {
    let outcome = fx.dispatcher.answer(effect).await;
    record_outcome(fx, effect, outcome).await
}

/// Records `outcome` against `effect` and nothing else.
async fn record_outcome(
    fx: &Fixture,
    effect: &AgentRunEffect,
    outcome: AgentRunEffectOutcome,
) -> Result<AgentRunEntityReply, rakka_agent::AgentRunError> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&common::run_scope())
                .expect("the result operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: effect.attempts.saturating_add(1),
            fence: 0,
            outcome: Box::new(outcome),
        },
        &fx.router,
        fx.now(),
    )
    .await
}

/// Answers every dispatched effect — here, the turn's model call.
async fn drive(fx: &Fixture) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("answer the dispatched effects");
}

/// Settles the run so its committed effects are dispatchable.
async fn settle(fx: &Fixture) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("settle");
}

/// Drives the run to its tool wait on `turn`: the turn's model call is
/// answered and its tool calls dispatched.
async fn drive_to_tools(fx: &Fixture, turn: u64) {
    settle(fx).await;
    drive(fx).await;
    settle(fx).await;
    let (phase, status, at, _) = resting_at(fx).await;
    assert_eq!(
        (phase, at),
        (AgentLoopPhase::AwaitingTools, turn),
        "the run waits on turn {turn}'s tool (status {status:?})"
    );
}

/// Applies a claim append's `outcome` against the run's one outstanding
/// claim-append effect and nothing else, asserting the result is recorded.
async fn resolve_claim_append(fx: &Fixture, outcome: AgentRunEffectOutcome) -> AgentRunEffect {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("settle");
    let effect = committed_append(run.state().expect("state"))
        .into_iter()
        .find(AgentRunEffect::is_outstanding)
        .expect("one claim-append effect is outstanding");
    let reply = record_outcome(fx, &effect, outcome)
        .await
        .unwrap_or_else(|error| panic!("the result applies: {}: {error}", error.code()));
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "the result is recorded, got {reply:?}"
    );
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    committed_append(run.state().expect("state"))
        .into_iter()
        .find(|held| held.effect_id == effect.effect_id)
        .expect("the effect record survives its resolution")
}

/// A model turn that calls `first` and `second` at once.
fn two_calls() -> AgentModelTurn {
    ["first", "second"].into_iter().fold(
        AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text("Calling tools."),
        |turn, tool| {
            turn.with_tool_call(
                AgentToolCallRequest::new(
                    AgentToolCallId::new(format!("call-{tool}")).expect("the call id is valid"),
                    AgentToolId::new(tool).expect("the tool id is valid"),
                    json!({}),
                )
                .expect("the tool call is bounded"),
            )
        },
    )
}

/// A world whose first turn calls two tools at once and whose second
/// proposes, driven to its tool wait with both calls out. Under
/// `non_idempotent` the tools are non-idempotent, so an unknown outcome parks.
async fn two_calls_world(non_idempotent: bool) -> (Fixture, Vec<AgentRunEffect>) {
    let adapter = DeterministicModelAdapter::new()
        .with_turn_for(1, two_calls())
        .with_turn_for(2, common::proposing_turn());
    let policies = if non_idempotent {
        ["first", "second"]
            .into_iter()
            .fold(AgentEffectPolicies::new(), |policies, tool| {
                policies
                    .with_tool_spec(
                        AgentToolId::new(tool).expect("the tool id is valid"),
                        AgentEffectSpec::non_idempotent(),
                    )
                    .expect("the tool spec is valid")
            })
    } else {
        AgentEffectPolicies::default()
    };
    let fx = Fixture::with_sink(
        ScriptedDispatcher::with_adapter(adapter),
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(std::sync::atomic::AtomicU64::new(1)),
    );
    fx.instantiate_agent().await;
    fx.create_task_with(common::unbounded_task_definition())
        .await;
    drive_to_tools(&fx, 1).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let calls: Vec<AgentRunEffect> = run
        .state()
        .expect("state")
        .loop_state()
        .expect("the loop is started")
        .effects()
        .iter()
        .filter(|effect| effect.kind() == AgentRunEffectKind::ToolCall)
        .cloned()
        .collect();
    assert_eq!(calls.len(), 2, "both calls are sent");
    assert!(
        calls
            .iter()
            .all(|call| call.status == AgentRunEffectStatus::Ready),
        "both calls are out: {:?}",
        calls.iter().map(|call| call.status).collect::<Vec<_>>()
    );
    (fx, calls)
}

/// A result is recorded whatever the size of the record: the call it answers
/// was sent, and a refusal would repeat on every retry.
#[tokio::test]
async fn a_tool_result_is_recorded_past_the_limit() {
    let (fx, calls) = two_calls_world(false).await;
    fill_to(&fx, OVER).await;

    let reply = answer_effect(&fx, &calls[0])
        .await
        .unwrap_or_else(|error| panic!("the result applies: {}: {error}", error.code()));
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "the result is recorded, got {reply:?}"
    );

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let loop_state = run
        .state()
        .expect("state")
        .loop_state()
        .expect("the loop is started");
    let status_of = |id: &AgentRunEffect| {
        loop_state
            .effects()
            .iter()
            .find(|effect| effect.effect_id == id.effect_id)
            .expect("the effect is held")
            .status
    };
    assert_eq!(status_of(&calls[0]), AgentRunEffectStatus::Succeeded);
    assert_eq!(
        status_of(&calls[1]),
        AgentRunEffectStatus::Ready,
        "the other call is still out"
    );
    assert_eq!(
        loop_state.tool_results().len(),
        1,
        "the result is in the turn's tool results"
    );
}

/// An unknown outcome is recorded whatever the size of the record, and parks
/// the run for reconciliation.
#[tokio::test]
async fn an_unknown_outcome_is_recorded_past_the_limit() {
    let (fx, calls) = two_calls_world(true).await;
    fill_to(&fx, OVER).await;

    let reply = record_outcome(
        &fx,
        &calls[0],
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await
    .unwrap_or_else(|error| panic!("the outcome applies: {}: {error}", error.code()));
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "the outcome is recorded, got {reply:?}"
    );

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let state = run.state().expect("state");
    let loop_state = state.loop_state().expect("the loop is started");
    let held = loop_state
        .effects()
        .iter()
        .find(|effect| effect.effect_id == calls[0].effect_id)
        .expect("the effect is held");
    assert_eq!(held.status, AgentRunEffectStatus::Indeterminate);
    assert_eq!(
        loop_state
            .open_checkpoints()
            .iter()
            .map(|checkpoint| checkpoint.kind)
            .collect::<Vec<_>>(),
        vec![AgentCheckpointKind::IndeterminateEffectReconciliation],
        "the unknown outcome waits on a reconciliation checkpoint"
    );
    assert_eq!(
        state.status().expect("the run exists"),
        AgentRunStatus::WaitingForReconciliation
    );
}

/// A world whose first model turn proposes, settled to the point its model
/// call is out.
async fn proposing_world(memory: bool) -> Fixture {
    let adapter = DeterministicModelAdapter::new().with_turn_for(1, common::proposing_turn());
    let mut fx = Fixture::new(ScriptedDispatcher::with_adapter(adapter));
    if memory {
        fx = fx.with_memory(AgentRunMemory::new(
            Arc::new(InMemorySessionMemoryStore::new()),
            Arc::new(InMemoryContextSnapshotStore::new()),
        ));
    }
    fx.instantiate_agent().await;
    fx.create_task().await;
    settle(&fx).await;
    let (phase, _, turn, outstanding) = resting_at(&fx).await;
    assert_eq!(
        (phase, turn, outstanding),
        (AgentLoopPhase::AwaitingModel, 1, 1),
        "the model call is out"
    );
    fx
}

/// A run whose record is full still proposes the answer its model gave, with
/// or without session memory.
#[tokio::test]
async fn a_full_run_still_proposes_its_answer() {
    for memory in [false, true] {
        let fx = proposing_world(memory).await;
        fill_to(&fx, OVER).await;
        fx.pump().await.expect("the loop runs");

        let run = fx.run_snapshot().await.expect("the run exists");
        assert_eq!(
            run.status,
            AgentRunStatus::Completed,
            "memory {memory}: the run completes"
        );
        assert!(
            fx.task_snapshot().await.status.is_terminal(),
            "memory {memory}: the task ends"
        );
    }
}

/// A claim append sent before the run ended is recorded when its result
/// arrives, however full the ended record is.
#[tokio::test]
async fn an_ended_run_records_a_late_result_past_the_limit() {
    let adapter = DeterministicModelAdapter::new().with_turn_for(1, common::proposing_turn());
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(adapter)
            .with_claim_append_executor(RecordingClaimAppendExecutor::new()),
    );
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.knowledge_spaces.insert(space("space-alpha"));
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    fx.pump().await.expect("the loop runs to its end");
    let ended = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(ended.status, AgentRunStatus::Completed);

    apply_append(&fx, "late", small_claim(1))
        .await
        .expect("the post-terminal append applies");
    fill_to(&fx, OVER).await;

    let finished = resolve_claim_append(
        &fx,
        AgentRunEffectOutcome::ClaimAppend {
            claim: AgentCommunalClaimId::new("claim-1").expect("the claim id is valid"),
        },
    )
    .await;
    assert_eq!(finished.status, AgentRunEffectStatus::Succeeded);
}

// --- a run that can't start new work ---------------------------------------

/// The code a run whose record is full fails under.
const TOO_LARGE: &str = "run-state-too-large";

/// A model turn that makes one call of `tool`, and says what it used.
fn tool_calling_turn(tool: &str) -> AgentModelTurn {
    common::calling(tool, json!({ "query": "ticket" })).with_usage(rakka_agent::AgentModelUsage {
        input_tokens: 8,
        output_tokens: 4,
        cost_micros: 2,
        ..Default::default()
    })
}

/// A world whose model gives `turns` in order, under `policies`, with the
/// goal task created under `spec`. `wire` adds what one test needs wired.
async fn goal_world(
    turns: Vec<AgentModelTurn>,
    policies: AgentEffectPolicies,
    spec: AgentGoalSpec,
    wire: impl FnOnce(Fixture) -> Fixture,
) -> Fixture {
    let adapter = (1..)
        .zip(turns)
        .fold(DeterministicModelAdapter::new(), |adapter, (turn, says)| {
            adapter.with_turn_for(turn, says)
        });
    let fx = wire(Fixture::with_sink(
        ScriptedDispatcher::with_adapter(adapter)
            .with_claim_append_executor(RecordingClaimAppendExecutor::new())
            .with_a2a_send_executor(SkillNamedExecutor::new()),
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(std::sync::atomic::AtomicU64::new(1)),
    ));
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    fx
}

/// A goal contract that lets the run append claims to `space-alpha`.
fn goal_with_a_space() -> AgentGoalSpec {
    let mut spec = goal_spec();
    spec.knowledge_spaces.insert(space("space-alpha"));
    spec
}

/// A world whose first turn calls a tool and whose second proposes, driven to
/// its tool wait, with that tool's call.
async fn tool_out_world(wire: impl FnOnce(Fixture) -> Fixture) -> (Fixture, AgentRunEffect) {
    let fx = goal_world(
        vec![tool_calling_turn("lookup"), proposing_turn()],
        AgentEffectPolicies::default(),
        goal_with_a_space(),
        wire,
    )
    .await;
    drive_to_tools(&fx, 1).await;
    let call = dispatched_effect(&fx, AgentRunEffectKind::ToolCall).await;
    (fx, call)
}

/// The one dispatched, still-outstanding effect of `kind` the run holds.
async fn dispatched_effect(fx: &Fixture, kind: AgentRunEffectKind) -> AgentRunEffect {
    let effects: Vec<AgentRunEffect> = stored(fx)
        .await
        .state
        .loop_state()
        .expect("the loop is started")
        .effects()
        .iter()
        .filter(|effect| effect.kind() == kind && effect.status == AgentRunEffectStatus::Ready)
        .cloned()
        .collect();
    assert_eq!(effects.len(), 1, "exactly one dispatched {kind} effect");
    effects[0].clone()
}

/// Records the scripted answer to `effect`, which the run must take.
async fn take_answer(fx: &Fixture, effect: &AgentRunEffect) {
    let outcome = fx.dispatcher.answer(effect).await;
    take_outcome(fx, effect, outcome).await;
}

/// Records `outcome` against `effect`, which the run must take.
async fn take_outcome(fx: &Fixture, effect: &AgentRunEffect, outcome: AgentRunEffectOutcome) {
    let reply = record_outcome(fx, effect, outcome)
        .await
        .unwrap_or_else(|error| panic!("the result applies: {}: {error}", error.code()));
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "the result is recorded, got {reply:?}"
    );
}

/// The run waits on the model call of `turn`.
async fn assert_model_call_out(fx: &Fixture, turn: u64) {
    let (phase, status, at, _) = resting_at(fx).await;
    assert_eq!(
        (phase, at),
        (AgentLoopPhase::AwaitingModel, turn),
        "turn {turn}'s model call is out (status {status:?})"
    );
}

/// Why a run that could not commit its call in `slot` of `turn` failed.
fn full_at(turn: u64, slot: usize) -> AgentRunTerminalReason {
    AgentRunTerminalReason::EffectFailed {
        effect_id: effect_id_for(&run_scope(), turn, slot).expect("the effect id derives"),
        code: TOO_LARGE.to_string(),
        reason: None,
        attempts: None,
        max_attempts: None,
    }
}

/// The run failed because its record is full. It names the first call the
/// refused step would have committed, in `slot` of `turn`, which the record
/// does not hold, and a settle pass over it succeeds.
async fn assert_failed_as_full(fx: &Fixture, turn: u64, slot: usize) {
    settle(fx).await;
    let record = stored(fx).await;
    let run = record.state.run().expect("the run exists");
    assert_eq!(run.terminal_reason, Some(full_at(turn, slot)));
    assert_eq!(run.status, AgentRunStatus::Failed);
    assert_eq!(run.loop_state.turn(), turn);
    let named = effect_id_for(&run_scope(), turn, slot).expect("the effect id derives");
    assert!(
        run.loop_state
            .effects()
            .iter()
            .all(|effect| effect.effect_id != named),
        "the record never held the call"
    );
}

/// The run carries on: it has not ended, and nothing has decided its end.
async fn assert_carries_on(fx: &Fixture, when: &str) {
    let record = stored(fx).await;
    let run = record.state.run().expect("the run exists");
    assert_eq!(run.terminal_reason, None, "{when}");
    assert!(
        !run.status.is_terminal() && run.status != AgentRunStatus::Cancelling,
        "{when}: the run is {:?}",
        run.status
    );
}

/// The task ends as it does for any failed run, with the run's code as the
/// cause.
async fn assert_task_failed_as_full(fx: &Fixture) {
    for _round in 0..8 {
        fx.pump().await.expect("the task and its run settle");
        if fx.task_snapshot().await.status.is_terminal() {
            break;
        }
    }
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Failed);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::RunFailed {
            agent: run_scope().agent().clone(),
            run: run_scope().run().clone(),
            code: "effect-failed".to_string(),
            cause: Some(TOO_LARGE.to_string()),
            reason: None,
        })
    );
    assert_eq!(task.accepted_result, None);
}

/// The result of the call that was out is recorded, and the next model call is
/// not made. Nothing of it stays: the budget is what turn 1 left.
#[tokio::test]
async fn a_full_run_fails_instead_of_starting_its_next_model_call() {
    let (fx, call) = tool_out_world(|fx| fx).await;
    let after_turn_one = fx.run_snapshot().await.expect("the run exists").budget;
    assert_eq!(after_turn_one.model_calls(), 1);
    fill_to(&fx, OVER).await;

    take_answer(&fx, &call).await;

    assert_failed_as_full(&fx, 2, 0).await;
    let budget = fx.run_snapshot().await.expect("the run exists").budget;
    assert_eq!(budget.model_calls(), after_turn_one.model_calls());
    assert_eq!(budget.loop_iterations(), after_turn_one.loop_iterations());
    assert_eq!(budget.reserved_attempts(), 0, "nothing is reserved");
    assert_eq!(fx.dispatcher.model_calls(), 1);
    assert_task_failed_as_full(&fx).await;
}

/// A model that asks for calls the record has no room for ends the run. The
/// two calls are gated, and neither the calls nor their gates are committed.
#[tokio::test]
async fn a_full_run_fails_instead_of_sending_the_calls_its_model_asked_for() {
    let policies =
        ["first", "second"]
            .into_iter()
            .fold(AgentEffectPolicies::new(), |policies, tool| {
                policies
                    .with_tool_spec(
                        AgentToolId::new(tool).expect("the tool id is valid"),
                        AgentEffectSpec::non_idempotent().with_checkpoint_required(),
                    )
                    .expect("the tool spec is valid")
            });
    let fx = goal_world(
        vec![two_calls(), proposing_turn()],
        policies,
        goal_spec(),
        |fx| fx,
    )
    .await;
    settle(&fx).await;
    assert_model_call_out(&fx, 1).await;
    fill_to(&fx, OVER).await;

    drive(&fx).await;

    // Slot 0 is the model call's, so the first of the two calls takes slot 1.
    assert_failed_as_full(&fx, 1, 1).await;
    let record = stored(&fx).await;
    let loop_state = record.state.loop_state().expect("the loop is started");
    assert!(
        loop_state
            .effects()
            .iter()
            .all(|effect| effect.kind() != AgentRunEffectKind::ToolCall),
        "no tool call is committed"
    );
    assert!(loop_state.open_checkpoints().is_empty(), "no gate is open");
    assert_eq!(loop_state.budget().reserved_attempts(), 0);
    assert_eq!(loop_state.budget().tool_calls(), 0);
    assert_eq!(fx.dispatcher.tool_calls(), 0, "no tool is called");
    assert_eq!(fx.dispatched_effects(), 1, "only the model call was sent");
}

/// Proposing without the calls would report a result whose work was never
/// done.
#[tokio::test]
async fn a_full_run_with_calls_and_an_answer_proposes_nothing() {
    let answer = AgentTaskContent::inline(json!({ "answer": "resolved" }))
        .expect("the proposal is inline-bounded");
    let fx = goal_world(
        vec![tool_calling_turn("lookup").with_proposal(answer)],
        AgentEffectPolicies::default(),
        goal_spec(),
        |fx| fx,
    )
    .await;
    settle(&fx).await;
    assert_model_call_out(&fx, 1).await;
    fill_to(&fx, OVER).await;

    drive(&fx).await;

    assert_failed_as_full(&fx, 1, 1).await;
    let record = stored(&fx).await;
    let loop_state = record.state.loop_state().expect("the loop is started");
    assert_eq!(loop_state.proposal(), None, "nothing is proposed");
    let consumed = loop_state.budget().consumption();
    assert_eq!(
        (consumed.tokens, consumed.cost_micros),
        (12, 2),
        "the turn it ended in is charged once (issue #357)"
    );
    assert_task_failed_as_full(&fx).await;
}

/// The run waits for a call it sent before its record was full, as any failed
/// run does, and keeps its reason.
#[tokio::test]
async fn a_full_run_waits_for_a_call_still_out() {
    let (fx, call) = tool_out_world(|fx| fx).await;
    apply_append(&fx, "out", small_claim(1))
        .await
        .expect("the append applies");
    settle(&fx).await;
    let append = dispatched_effect(&fx, AgentRunEffectKind::ClaimAppendCall).await;
    fill_to(&fx, OVER).await;

    take_answer(&fx, &call).await;
    settle(&fx).await;

    let waiting = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(waiting.status, AgentRunStatus::Cancelling);
    assert_eq!(waiting.terminal_reason, Some(full_at(2, 0)));

    take_answer(&fx, &append).await;
    assert_failed_as_full(&fx, 2, 0).await;
}

/// The same when the step refused is the one that would send the calls the
/// model asked for: the run waits for the write that is out before it ends.
#[tokio::test]
async fn a_full_run_refused_its_models_calls_waits_for_a_call_still_out() {
    let fx = goal_world(
        vec![two_calls(), proposing_turn()],
        AgentEffectPolicies::default(),
        goal_with_a_space(),
        |fx| fx,
    )
    .await;
    settle(&fx).await;
    assert_model_call_out(&fx, 1).await;
    let model_call = dispatched_effect(&fx, AgentRunEffectKind::ModelCall).await;
    apply_append(&fx, "out", small_claim(1))
        .await
        .expect("the append applies");
    settle(&fx).await;
    let append = dispatched_effect(&fx, AgentRunEffectKind::ClaimAppendCall).await;
    fill_to(&fx, OVER).await;

    take_answer(&fx, &model_call).await;
    settle(&fx).await;

    // Slot 0 is the model call's and slot 1 the append's.
    let waiting = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(waiting.status, AgentRunStatus::Cancelling);
    assert_eq!(waiting.terminal_reason, Some(full_at(1, 2)));

    take_answer(&fx, &append).await;
    assert_failed_as_full(&fx, 1, 2).await;
    assert_eq!(fx.dispatcher.tool_calls(), 0, "no tool is called");
}

/// The run cancels a workflow it started as it winds down. The cancel is a new
/// call of the turn the run failed in, and it takes another id than the one
/// the failure names.
#[tokio::test]
async fn a_full_run_cancels_its_workflow_under_another_id() {
    // Turn 1 starts the workflow and does not await it.
    let starting = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Starting the workflow.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("start-1").expect("the call id is valid"),
                AgentToolId::new(WORKFLOW_TOOL).expect("the tool id is valid"),
                json!({ "order": "o-1" }),
            )
            .expect("the tool call is bounded"),
        );
    let fx = goal_world(
        vec![starting, proposing_turn()],
        AgentEffectPolicies::default(),
        goal_spec_with_workflow(None),
        |fx| {
            fx.with_delegation(delegation_config_with_fan_in())
                .with_workflow_tools(
                    rakka_agent::AgentRunWorkflowConfig::new()
                        .with_descriptor(workflow_tool_descriptor().with_cancellation_support())
                        .expect("the configuration accepts the descriptor"),
                )
        },
    )
    .await;
    drive_to_tools(&fx, 1).await;
    let start = dispatched_effect(&fx, AgentRunEffectKind::WorkflowStartCall).await;
    let invocation = stored(&fx)
        .await
        .state
        .loop_state()
        .expect("the loop is started")
        .workflow_invocations()
        .keys()
        .next()
        .expect("the run holds the workflow's cell")
        .clone();
    fill_to(&fx, OVER).await;

    let started = AgentRunEffectOutcome::WorkflowStart {
        receipt: AgentWorkflowStartReceipt {
            invocation: invocation.clone(),
            child_run: child_workflow_run_id(&invocation),
            adopted: false,
        },
    };
    take_outcome(&fx, &start, started).await;
    settle(&fx).await;

    let waiting = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(waiting.status, AgentRunStatus::Cancelling);
    assert_eq!(waiting.terminal_reason, Some(full_at(2, 0)));
    let cancel = dispatched_effect(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_eq!(cancel.turn, 2, "the cancel is a call of the failed turn");
    assert_ne!(
        cancel.effect_id,
        effect_id_for(&run_scope(), 2, 0).expect("the effect id derives"),
        "the failure names a call the run never committed"
    );

    take_outcome(
        &fx,
        &cancel,
        AgentRunEffectOutcome::WorkflowCancel {
            already_finished: false,
        },
    )
    .await;
    let waiting = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        waiting.status,
        AgentRunStatus::Cancelling,
        "the run waits for the workflow's own end"
    );

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    run.apply(
        AgentRunEntityCommand::record_workflow_result(
            &TenantId::new(TENANT),
            invocation.clone(),
            child_workflow_run_id(&invocation),
            AgentWorkflowTerminalStatus::Cancelled,
            None,
            None,
            None,
        )
        .expect("the command derives"),
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the workflow's end is recorded");
    assert_failed_as_full(&fx, 2, 0).await;
}

/// The call that delegates `skill`.
fn delegating(call_id: &str, skill: &str) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(call_id).expect("the call id is valid"),
        delegation_tool_id(),
        json!({ "skill": skill, "input": { "text": "hello" } }),
    )
    .expect("the tool call is bounded")
}

/// A world whose first turn delegates twice and awaits neither, and whose
/// second says `then`, driven to where both sends are out.
async fn two_children_world(then: AgentModelTurn) -> Fixture {
    let delegating_twice = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Delegating to both specialists.")
        .with_tool_call(delegating("delegate-1", SKILL))
        .with_tool_call(delegating("delegate-2", SKILL_2));
    let fx = goal_world(
        vec![delegating_twice, then],
        AgentEffectPolicies::default(),
        goal_spec_with_fan_out(None, None),
        |fx| fx.with_delegation(delegation_config_with_fan_in()),
    )
    .await;
    drive_to_tools(&fx, 1).await;
    fx
}

/// Each child's delegation cancel outcome, as the run's cells hold it.
async fn child_cancels(fx: &Fixture) -> Vec<Option<AgentDelegationCancelOutcome>> {
    stored(fx)
        .await
        .state
        .loop_state()
        .expect("the loop is started")
        .delegations()
        .values()
        .map(|cell| cell.cancel.clone())
        .collect()
}

/// Delivers each child's terminal report to the run, one at a time.
async fn report_children(fx: &Fixture, status: AgentTaskStatus) {
    for (delegation, child_task) in committed_children(fx).await {
        let envelope = child_result_envelope(fx, &delegation, &child_task, status);
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("recover");
        let reply = run
            .accept(&envelope, &fx.router, fx.now())
            .await
            .expect("the delivery succeeds");
        assert!(reply.result().is_accepted(), "the run takes the report");
    }
}

/// A run that fails with children at work cancels them, and ends once both
/// have said how they ended.
#[tokio::test]
async fn a_full_coordinator_cancels_its_children() {
    let fx = two_children_world(proposing_turn()).await;
    // The children exist before the run hears that its sends went out, as a
    // peer creates them.
    let delegated: Vec<_> = stored(&fx)
        .await
        .state
        .loop_state()
        .expect("the loop is started")
        .delegations()
        .iter()
        .map(|(id, cell)| (id.clone(), cell.record.requested_skill.clone()))
        .collect();
    assert_eq!(delegated.len(), 2);
    for (delegation, skill) in &delegated {
        create_real_child(
            &fx,
            delegation,
            &common::child_task_for(skill.as_str()),
            skill.as_str(),
        )
        .await;
    }
    fill_to(&fx, OVER).await;

    drive(&fx).await;
    settle(&fx).await;

    let waiting = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(waiting.status, AgentRunStatus::Cancelling);
    assert_eq!(waiting.terminal_reason, Some(full_at(2, 0)));
    let cancels = child_cancels(&fx).await;
    assert!(
        cancels.len() == 2
            && cancels.iter().all(|cancel| matches!(
                cancel,
                Some(AgentDelegationCancelOutcome::Accepted { .. })
            )),
        "each child took its cancel, got {cancels:?}"
    );

    report_children(&fx, AgentTaskStatus::Cancelled).await;
    assert_failed_as_full(&fx, 2, 0).await;
}

/// A turn that commits no call starts nothing, so it is taken however full the
/// record is: failing there would end the run over an answer to the model. The
/// next model call is the one that is refused.
#[tokio::test]
async fn a_full_run_takes_a_turn_that_starts_nothing() {
    // The turn only awaits its two live children.
    let awaiting = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Awaiting both specialists.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("await-1").expect("the call id is valid"),
                fan_in_tool_id(),
                json!({}),
            )
            .expect("the tool call is bounded"),
        );
    let fx = two_children_world(awaiting).await;
    drive(&fx).await;
    settle(&fx).await;
    assert_model_call_out(&fx, 2).await;
    fill_to(&fx, OVER).await;

    drive(&fx).await;
    settle(&fx).await;

    assert_carries_on(&fx, "awaiting the children").await;
    let (phase, status, turn, _) = resting_at(&fx).await;
    assert_eq!(
        (phase, status, turn),
        (AgentLoopPhase::AwaitingChildren, AgentRunStatus::Running, 2)
    );
    assert_eq!(
        child_cancels(&fx).await,
        vec![None, None],
        "neither child is cancelled"
    );
    report_children(&fx, AgentTaskStatus::Completed).await;
    assert_failed_as_full(&fx, 3, 0).await;

    // The turn's only call is refused at the door: no target serves the skill.
    const UNSERVED: &str = "cartography";
    let refused = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Delegating to a cartographer.")
        .with_tool_call(delegating("delegate-1", UNSERVED));
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let mut spec = goal_spec_with_fan_out(None, None);
    spec.allowed_skills
        .insert(rakka_agent::AgentCapabilityId::new(UNSERVED).expect("the capability id is valid"));
    let fx = goal_world(
        vec![tool_calling_turn("lookup"), refused],
        AgentEffectPolicies::default(),
        spec,
        |fx| {
            fx.with_delegation(delegation_config_with_fan_in())
                .with_memory(AgentRunMemory::new(
                    session.clone(),
                    Arc::new(InMemoryContextSnapshotStore::new()),
                ))
        },
    )
    .await;
    drive_to_tools(&fx, 1).await;
    drive(&fx).await;
    settle(&fx).await;
    assert_model_call_out(&fx, 2).await;
    fill_to(&fx, OVER).await;

    drive(&fx).await;

    assert_failed_as_full(&fx, 3, 0).await;
    let page = session
        .read(&run_scope(), SessionMemoryCursor::start())
        .await
        .expect("the session reads");
    let answers: Vec<_> = page
        .entries
        .iter()
        .filter(|entry| entry.turn == 2 && entry.role == MemoryEntryRole::ToolResult)
        .filter_map(|entry| entry.content.inline_value())
        .map(|content| content["error"].clone())
        .collect();
    assert_eq!(
        answers,
        vec![json!("delegation-skill-unknown")],
        "turn 2 closed with the refusal the model reads"
    );
}

// --- a store or a sink that is down ----------------------------------------

/// A session-memory store that refuses every append while `down` is set.
struct OutageSessionStore {
    inner: InMemorySessionMemoryStore,
    down: Arc<AtomicBool>,
}

impl SessionMemoryStore for OutageSessionStore {
    fn backend_name(&self) -> &'static str {
        "outage"
    }

    fn append<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        entry: &'a SessionMemoryEntry,
    ) -> MemoryFuture<'a, SessionMemoryEntry> {
        if self.down.load(Ordering::SeqCst) {
            return Box::pin(async {
                Err(MemoryError::Backend {
                    backend: "outage".to_string(),
                    message: "the store is down".to_string(),
                })
            });
        }
        self.inner.append(scope, entry)
    }

    fn read<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        cursor: SessionMemoryCursor,
    ) -> MemoryFuture<'a, SessionMemoryPage> {
        self.inner.read(scope, cursor)
    }

    fn purge_run<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        policy: &'a SessionRetentionPolicy,
        terminal_at: AgentTimestampMillis,
        now: AgentTimestampMillis,
    ) -> MemoryFuture<'a, SessionPurgeOutcome> {
        self.inner.purge_run(scope, policy, terminal_at, now)
    }
}

/// A decision sink that always refuses.
#[derive(Debug)]
struct UnavailableSink;

fn the_sink_is_down() -> AgentObservabilityError {
    AgentObservabilityError::Sink {
        code: "unavailable".to_string(),
        message: "the backend is down".to_string(),
    }
}

impl AgentDecisionEventSink for UnavailableSink {
    fn backend_name(&self) -> &'static str {
        "unavailable"
    }

    fn append<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _event: &'a AgentDecisionEvent,
    ) -> AgentObservabilityFuture<'a, AgentDecisionWriteStatus> {
        Box::pin(async { Err(the_sink_is_down()) })
    }

    fn read<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _after: u64,
        _limit: usize,
    ) -> AgentObservabilityFuture<'a, AgentDecisionEventPage> {
        Box::pin(async { Err(the_sink_is_down()) })
    }
}

/// The size the run's stored record would have if `outbox`, one of its two
/// lists of owed entries, were empty.
async fn record_bytes_without(fx: &Fixture, outbox: &str) -> usize {
    let record = stored(fx).await;
    let mut run =
        serde_json::to_value(record.state.run().expect("the run exists")).expect("the run encodes");
    let owed = run["loop_state"][outbox]
        .as_array_mut()
        .unwrap_or_else(|| panic!("the record owes entries in {outbox}"));
    assert!(!owed.is_empty(), "the record owes entries in {outbox}");
    owed.clear();
    serde_json::from_value::<rakka_agent::AgentRun>(run)
        .expect("the run decodes")
        .materialized_size_bytes()
}

/// How far below the limit a run near it is left, without what it owes: room
/// for a few digits, and far less than one owed entry.
const NEAR: usize = 64;

/// Answers turn 1's tool in two worlds `build` makes the same way. The first
/// measures the record that starts turn 2. The second is filled so that this
/// record is [`NEAR`] bytes below the limit without the entries it owes in
/// `outbox`, and past the limit with them: a byte of filling is a byte of
/// either record.
///
/// Returns the second world and the code its answer's pass failed under.
async fn answered_near_the_limit<World: std::future::Future<Output = (Fixture, AgentRunEffect)>>(
    build: impl Fn() -> World,
    outbox: &str,
) -> (Fixture, Option<&'static str>) {
    const MEASURED_AT: usize = 64 * 1024;
    let (fx, call) = build().await;
    fill_to(&fx, MEASURED_AT).await;
    let _measured = answer_effect(&fx, &call).await;
    assert_carries_on(&fx, "far below the limit").await;
    let measured = record_bytes_without(&fx, outbox).await;

    let (fx, call) = build().await;
    let to_go = AGENT_RUN_MATERIALIZED_MAX_BYTES - NEAR - measured;
    fill_to(&fx, MEASURED_AT + to_go).await;
    let failed = answer_effect(&fx, &call)
        .await
        .err()
        .map(|error| error.code());

    let (whole, settled) = (
        record_bytes(&fx).await,
        record_bytes_without(&fx, outbox).await,
    );
    assert!(
        settled <= AGENT_RUN_MATERIALIZED_MAX_BYTES && AGENT_RUN_MATERIALIZED_MAX_BYTES < whole,
        "the record is {whole} bytes, and {settled} without what it owes"
    );
    (fx, failed)
}

/// The entries a run owes its session store leave the record once the store
/// answers, so an outage near the limit fails no run: its passes fail as they
/// do anywhere else, and it carries on when the store is back.
#[tokio::test]
async fn a_session_store_outage_does_not_fail_a_run_near_its_limit() {
    let down = Arc::new(AtomicBool::new(false));
    let build = || async {
        down.store(false, Ordering::SeqCst);
        let world = tool_out_world(|fx| {
            fx.with_memory(AgentRunMemory::new(
                Arc::new(OutageSessionStore {
                    inner: InMemorySessionMemoryStore::new(),
                    down: down.clone(),
                }),
                Arc::new(InMemoryContextSnapshotStore::new()),
            ))
        })
        .await;
        down.store(true, Ordering::SeqCst);
        world
    };
    let (fx, failed) = answered_near_the_limit(build, "session_outbox").await;
    assert_eq!(
        failed,
        Some("memory-backend-failed"),
        "the store's own error ends the pass"
    );

    for _pass in 0..3 {
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("recover");
        let error = run
            .settle_side_effects(&fx.router, fx.now())
            .await
            .expect_err("the store is down");
        assert_eq!(error.code(), "memory-backend-failed");
        assert_carries_on(&fx, "while the store is down").await;
    }

    down.store(false, Ordering::SeqCst);
    fx.pump().await.expect("the store is back");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Completed);
}

/// The decision events a run owes its sink don't count either, and a sink that
/// is down fails no pass.
#[tokio::test]
async fn a_sink_outage_does_not_fail_a_run_near_its_limit() {
    let build = || tool_out_world(|fx| fx.with_decision_events(Arc::new(UnavailableSink)));
    let (fx, failed) = answered_near_the_limit(build, "decision_outbox").await;
    assert_eq!(failed, None, "a sink that is down fails no pass");
    assert_carries_on(&fx, "while the sink is down").await;

    fx.pump().await.expect("the loop runs");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Completed);
}

/// The write that fails the run can be lost like any other: to another
/// writer, or to a crash on either side of it. The next pass reaches the same
/// end, and the decision stream holds one `fail`.
#[tokio::test]
async fn a_lost_failing_write_is_made_again_once() {
    // The answer, the recorded turn, the next turn's start, the failure.
    const FAILING_WRITE: usize = 4;
    for point in [
        CrashPoint::ConflictBeforeWrite,
        CrashPoint::BeforeWrite,
        CrashPoint::AfterWrite,
    ] {
        let sink = CountingDecisionSink::new();
        let (fx, call) = tool_out_world(|fx| fx.with_decision_events(sink.clone())).await;
        fill_to(&fx, OVER).await;

        fx.runs.crash_at(FAILING_WRITE, point);
        answer_effect(&fx, &call)
            .await
            .expect_err("the armed write fails the pass");
        fx.runs.assert_crash_fired(FAILING_WRITE, point);
        fx.runs.survive();
        let lost = stored(&fx).await;
        let lost = lost.state.run().expect("the run exists");
        if point == CrashPoint::AfterWrite {
            assert_eq!(lost.terminal_reason, Some(full_at(2, 0)), "{point:?}");
        } else {
            assert_eq!(lost.terminal_reason, None, "{point:?}");
            assert_eq!(
                (lost.loop_state.phase(), lost.loop_state.turn()),
                (AgentLoopPhase::PreparingContext, 2),
                "{point:?}: the lost write is the one that fails the run"
            );
        }

        assert_failed_as_full(&fx, 2, 0).await;
        assert_task_failed_as_full(&fx).await;
        assert_decision_stream_whole(&sink, &run_scope());
        let ends = sink
            .events(&run_scope())
            .iter()
            .filter(|event| event.kind == AgentDecisionKind::Fail)
            .count();
        assert_eq!(ends, 1, "{point:?}: the run fails once");
    }
}

/// A world like [`two_children_world`], with `executor` as the peer the
/// sends reach, and the model giving `turns` in order.
async fn delegating_world(
    executor: Arc<SkillNamedExecutor>,
    turns: Vec<AgentModelTurn>,
    spec: AgentGoalSpec,
) -> Fixture {
    let adapter = (1..)
        .zip(turns)
        .fold(DeterministicModelAdapter::new(), |adapter, (turn, says)| {
            adapter.with_turn_for(turn, says)
        });
    let fx = Fixture::with_sink(
        ScriptedDispatcher::with_adapter(adapter).with_a2a_send_executor(executor),
        InMemoryAgentRunEffectSink::new(),
        AgentEffectPolicies::default(),
        Arc::new(std::sync::atomic::AtomicU64::new(1)),
    )
    .with_delegation(delegation_config_with_fan_in());
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    fx
}

/// A delegation sent again after its outcome was unknown carries the input
/// it first carried: the run keeps the input while the send is held, and the
/// send's own copy is what the peer sees.
#[tokio::test]
async fn a_re_sent_delegation_carries_its_input() {
    let peer = SkillNamedExecutor::new();
    let delegating_once = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Delegating.")
        .with_tool_call(delegating("delegate-1", SKILL));
    let fx = delegating_world(
        peer.clone(),
        vec![delegating_once, proposing_turn()],
        goal_spec_with_fan_out(None, None),
    )
    .await;
    drive_to_tools(&fx, 1).await;
    let send = dispatched_effect(&fx, AgentRunEffectKind::A2aSendCall).await;

    // The send reaches the peer, and the answer is lost on the way back.
    let _lost = fx.dispatcher.answer(&send).await;
    take_outcome(
        &fx,
        &send,
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await;
    let held = stored(&fx).await;
    let cell = held
        .state
        .loop_state()
        .expect("the loop is started")
        .delegations()
        .values()
        .next()
        .expect("the delegation is held")
        .clone();
    assert_eq!(
        cell.record.input,
        AgentTaskContent::inline(json!({ "text": "hello" })).expect("bounded"),
        "the input stays while the send's outcome is unknown"
    );

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let reply = run
        .apply(
            AgentRunEntityCommand::ResolveIndeterminateEffect {
                operation_id: rakka_agent::AgentOperationId::for_agent(
                    rakka_agent::AgentOperationKind::CheckpointResolution,
                    &common::agent_scope(),
                    "not-executed",
                )
                .expect("the decision key derives"),
                effect_id: send.effect_id.clone(),
                generation: send.generation,
                resolution: Box::new(rakka_agent::AgentEffectResolution::ConfirmedNotExecuted),
                telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
            },
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the decision applies");
    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
    settle(&fx).await;
    let again = dispatched_effect(&fx, AgentRunEffectKind::A2aSendCall).await;
    assert_eq!(again.generation, send.generation.next());
    let _ = fx.dispatcher.answer(&again).await;

    let seen = peer.seen.lock().expect("the log is not poisoned").clone();
    assert_eq!(seen.len(), 2, "the peer was sent the delegation twice");
    assert_eq!(
        seen[1].input, seen[0].input,
        "the second send carries the first's input"
    );
    assert_eq!(seen[1].input, cell.record.input);
}

/// What the room for an evaluation comes to: the part of the record's limit
/// the growth reserve does not hold back.
const EVALUATION_ROOM: usize =
    AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES;

/// The call that delegates `skill` with an input of `bytes` bytes.
fn delegating_with(call_id: &str, skill: &str, bytes: usize) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(call_id).expect("the call id is valid"),
        delegation_tool_id(),
        json!({ "skill": skill, "input": { "text": "x".repeat(bytes) } }),
    )
    .expect("the tool call is bounded")
}

/// A coordinator that has delegated 16 times over two turns, each with a
/// large input, can still have its goal evaluated: the inputs left the record
/// when their turns closed. Put back, the same record leaves no room.
#[tokio::test]
async fn a_coordinator_with_many_delegations_can_have_its_goal_evaluated() {
    const INPUT_BYTES: usize = 1_800;
    let turn_of = |turn: usize| {
        (0..8).fold(
            AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text("Delegating."),
            |says, slot| {
                let skill = if slot % 2 == 0 { SKILL } else { SKILL_2 };
                says.with_tool_call(delegating_with(
                    &format!("delegate-{turn}-{slot}"),
                    skill,
                    INPUT_BYTES,
                ))
            },
        )
    };
    let mut spec = goal_spec_with_fan_out(None, None);
    spec.evaluator = common::goal_spec_with_evaluator().evaluator;
    spec.required_evidence = common::goal_spec_with_evaluator().required_evidence;
    let fx = delegating_world(
        SkillNamedExecutor::new(),
        vec![turn_of(1), turn_of(2), proposing_turn()],
        spec,
    )
    .await;
    for turn in 1..=2 {
        drive_to_tools(&fx, turn).await;
        drive(&fx).await;
        settle(&fx).await;
    }
    let (_, _, turn, _) = resting_at(&fx).await;
    assert_eq!(turn, 3, "both delegating turns are closed");
    report_children(&fx, AgentTaskStatus::Completed).await;
    // The fixture's identifiers and traces are short. Pad the record to what
    // a coordinator with real ones holds besides its inputs, so the room left
    // is what decides whether the evaluation fits.
    fill_to(&fx, 45_000).await;

    let record = stored(&fx).await;
    let loop_state = record.state.loop_state().expect("the loop is started");
    assert_eq!(loop_state.delegation_count(), 16);
    assert!(
        loop_state
            .delegations()
            .values()
            .all(|cell| cell.record.input == AgentTaskContent::Inline(serde_json::Value::Null)),
        "every sent input left its cell"
    );

    let put_inputs_back = |value: &mut serde_json::Value| {
        for cell in value["run"]["loop_state"]["delegations"]
            .as_object_mut()
            .expect("the delegations are held")
            .values_mut()
        {
            cell["record"]["input"] = json!({ "inline": { "text": "x".repeat(INPUT_BYTES) } });
        }
    };
    let without = record_bytes(&fx).await;
    common::rewrite_run(&fx, put_inputs_back).await;
    let with = record_bytes(&fx).await;
    assert!(
        with >= without + 16 * INPUT_BYTES,
        "the inputs are {} bytes of the record",
        with - without
    );
    let before = stored(&fx).await;
    let refused = evaluate(&fx, "with-inputs")
        .await
        .expect_err("the same record with its inputs leaves no room");
    assert_eq!(refused.code(), "run-state-no-room", "{refused}");
    let after = stored(&fx).await;
    assert_eq!(after.revision, before.revision, "the refusal wrote nothing");

    common::rewrite_run(&fx, |value| {
        for cell in value["run"]["loop_state"]["delegations"]
            .as_object_mut()
            .expect("the delegations are held")
            .values_mut()
        {
            cell["record"]["input"] = json!({ "inline": null });
        }
    })
    .await;
    assert_eq!(record_bytes(&fx).await, without, "the record is as it was");
    assert!(
        without <= EVALUATION_ROOM,
        "the record is {without} bytes, past the {EVALUATION_ROOM} bytes of room"
    );
    let reply = evaluate(&fx, "without-inputs")
        .await
        .unwrap_or_else(|error| panic!("the evaluation applies: {}: {error}", error.code()));
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "the evaluation is committed, got {reply:?}"
    );
}

/// Commands the evaluation of the goal under `name`.
async fn evaluate(
    fx: &Fixture,
    name: &str,
) -> Result<AgentRunEntityReply, rakka_agent::AgentRunError> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    Box::pin(
        run.apply(
            AgentRunEntityCommand::EvaluateGoal {
                operation_id: rakka_agent::evaluation_operation_id(&run_scope(), name)
                    .expect("the operation id derives"),
                evaluation: Box::new(common::goal_evaluation_request(
                    rakka_agent::AgentRevisionNumber::INITIAL,
                )),
            },
            &fx.router,
            fx.now(),
        ),
    )
    .await
}
