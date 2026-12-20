//! A run whose record is full still records what it already sent (issue #266).
//!
//! A result, an unknown outcome and a proposal record work that has already
//! been done, so a full record never refuses them. A refusal would repeat on
//! every retry and leave the run stuck for ever, with a call sent and its
//! answer unrecorded.

mod common;

use std::sync::{Arc, Mutex};

use common::{goal_spec, goal_spec_draft, goal_task_creation_command, task_definition};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    claim_append_operation_id, AgentCheckpointKind, AgentClaimAppendExecutor,
    AgentClaimAppendFinding, AgentClaimAppendProvenance, AgentClaimAppendRequest,
    AgentClaimObjectRequest, AgentCommunalClaimId, AgentDispatchFuture, AgentEffectPolicies,
    AgentEffectSpec, AgentLoopPhase, AgentModelTurn, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEffectStatus, AgentRunEntityCommand, AgentRunEntityReply,
    AgentRunMemory, AgentRunScope, AgentRunStatus, AgentTaskContent, AgentToolCallId,
    AgentToolCallRequest, AgentToolId, InMemoryAgentRunEffectSink, InMemoryContextSnapshotStore,
    InMemorySessionMemoryStore, KnowledgeSpaceId, AGENT_RUN_MATERIALIZED_MAX_BYTES,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentTimestampMillis, PrincipalRef};
use rakka_persistence::DurableStateStore;
use serde_json::json;

type Fixture = common::Fixture;

/// A record size past the limit, which a run cannot reach by recording work.
const OVER: usize = AGENT_RUN_MATERIALIZED_MAX_BYTES + 8 * 1024;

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

/// The run's stored record and its revision.
async fn stored(fx: &Fixture) -> rakka_persistence::StateRecord<rakka_agent::AgentRunState> {
    fx.runs
        .load(&common::run_scope().persistence_id())
        .await
        .expect("the run record loads")
        .expect("the run record exists")
}

/// Rewrites the run's stored record with `edit`, the way an older build
/// could have left it.
async fn rewrite_run(fx: &Fixture, edit: impl FnOnce(&mut serde_json::Value)) {
    let id = common::run_scope().persistence_id();
    let record = stored(fx).await;
    let mut value = serde_json::to_value(&record.state).expect("the run state serializes");
    edit(&mut value);
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.runs
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
}

/// The size of the run's stored record, as the run bounds it.
async fn record_bytes(fx: &Fixture) -> usize {
    stored(fx)
        .await
        .state
        .run()
        .expect("the run exists")
        .materialized_size_bytes()
}

/// Pads the stored run's input until its record is exactly `bytes`, and
/// checks the entity still loads and decodes what it left.
async fn fill_to(fx: &Fixture, bytes: usize) {
    rewrite_run(fx, |value| {
        value["run"]["input"] = json!({ "inline": { "input": "" } });
    })
    .await;
    let bare = record_bytes(fx).await;
    assert!(
        bare <= bytes,
        "the record is {bare} bytes without padding, past the {bytes} asked for"
    );
    let padding = "x".repeat(bytes - bare);
    rewrite_run(fx, |value| {
        value["run"]["input"] = json!({ "inline": { "input": padding } });
    })
    .await;
    assert_eq!(
        record_bytes(fx).await,
        bytes,
        "the record is padded exactly"
    );
    let mut run = fx.run();
    run.recover(fx.now())
        .await
        .expect("the entity loads the padded record");
    assert_eq!(
        run.state()
            .expect("state")
            .run()
            .expect("the run exists")
            .materialized_size_bytes(),
        bytes,
        "the entity decodes the padded record as it was written"
    );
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
