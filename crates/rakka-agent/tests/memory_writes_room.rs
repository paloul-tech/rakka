//! Memory writes leave room in a run's record (issue #259).
//!
//! A memory write — a memory promotion or a claim append — is held outside the
//! turn: the turn neither waits on it nor rests on its outcome, so it often
//! finishes after the turn it was stamped with has been recorded. Recording a
//! turn drops every finished write, whatever turn it was stamped with, so a
//! live run's record does not fill with them until it can never record again.
//! A run resting on its proposal records no turn, and an ended run records
//! none, so both keep the writes they finished.
//!
//! A memory promotion, a claim append, a goal evaluation and a person's
//! escalation of such a write's checkpoint are refused `run-state-no-room`,
//! recording nothing, when they would leave the record no room for the growth
//! its unfinished writes can still bring.

mod common;

use std::sync::{Arc, Mutex};

use common::{goal_spec, goal_spec_draft, goal_task_creation_command, task_definition};
use rakka_agent::testkit::{DeterministicModelAdapter, ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    claim_append_operation_id, evaluation_operation_id, AgentCheckpointDecision,
    AgentCheckpointKind, AgentClaimAppendExecutor, AgentClaimAppendFinding,
    AgentClaimAppendProvenance, AgentClaimAppendRequest, AgentClaimObjectRequest,
    AgentCommunalClaimId, AgentDispatchFuture, AgentLoopPhase, AgentModelTurn, AgentModelUsage,
    AgentOperationId, AgentOperationKind, AgentOperationalSnapshot, AgentReconciliationDecision,
    AgentRunEffect, AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEffectStatus,
    AgentRunEntityCommand, AgentRunEntityReply, AgentRunScope, AgentRunStatus, AgentTaskContent,
    AgentTaskDefinition, AgentToolCallId, AgentToolCallRequest, AgentToolId, KnowledgeSpaceId,
    AGENT_CLAIM_APPEND_MAX_EVIDENCE, AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES,
    AGENT_RUN_MATERIALIZED_MAX_BYTES, AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent::{
    promotion_operation_id, AgentMemoryPromotionRecord, AgentMemoryPromotionRequest,
    AgentPrivateMemoryId, AgentPrivateMemoryKind, AgentPromotedMemoryRef, AgentRevisionNumber,
    AgentRunMemory, InMemoryAgentPrivateMemoryStore, InMemoryContextSnapshotStore,
    InMemorySessionMemoryStore, MemoryEntryId, MemorySequence, SessionMemoryPromotionExecutor,
    AGENT_IDENTITY_MAX_LENGTH, AGENT_RUN_MAX_MEMORY_PROMOTIONS,
    AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
};
use rakka_agent_workflow::{
    AgentAttributes, AgentEffectId, AgentTelemetryContext, AgentTimestampMillis, ArtifactKind,
    ArtifactRef, PrincipalRef, RedactionStatus,
};
use rakka_persistence::DurableStateStore;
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

/// The serialized size of one inline claim object [`large_claim`] carries.
const LARGE_OBJECT_BYTES: usize = 4_000;

/// The serialized size each of [`large_claim`]'s evidence references is
/// padded to.
const LARGE_EVIDENCE_REFERENCE_BYTES: usize = 2_000;

/// A claim whose statement differs at each `step`, carrying an inline object
/// of [`LARGE_OBJECT_BYTES`] and `evidence` references (at most
/// [`AGENT_CLAIM_APPEND_MAX_EVIDENCE`]) of [`LARGE_EVIDENCE_REFERENCE_BYTES`]
/// each.
///
/// With 8 references a claim is about 20 KiB; with 16, about 37 KiB.
fn large_claim(space_id: &str, step: usize, evidence: usize) -> AgentClaimAppendRequest {
    assert!(
        evidence <= AGENT_CLAIM_APPEND_MAX_EVIDENCE,
        "a claim names at most {AGENT_CLAIM_APPEND_MAX_EVIDENCE} evidence references"
    );
    let envelope = serde_json::to_vec(&json!({ "note": "" }))
        .expect("the object encodes")
        .len();
    let object = json!({ "note": "n".repeat(LARGE_OBJECT_BYTES - envelope) });
    assert_eq!(
        serde_json::to_vec(&object)
            .expect("the object encodes")
            .len(),
        LARGE_OBJECT_BYTES
    );
    AgentClaimAppendRequest {
        space: space(space_id),
        subject: format!("finding-{step}"),
        predicate: "links".to_string(),
        object: AgentClaimObjectRequest::Value(
            AgentTaskContent::inline(object).expect("the object is inline-bounded"),
        ),
        confidence_bps: 5_000,
        classification: rakka_agent::MemoryClassification::Unclassified,
        evidence: (0..evidence)
            .map(|index| padded_evidence(step, index))
            .collect(),
        requested_by: PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "researcher".to_string(),
            display_name: None,
        },
    }
}

/// Evidence reference `index` of the claim at `step`, its `uri` padded so it
/// serializes to [`LARGE_EVIDENCE_REFERENCE_BYTES`].
fn padded_evidence(step: usize, index: usize) -> ArtifactRef {
    let mut reference = ArtifactRef {
        artifact_id: format!("evidence-{step}-{index}"),
        kind: ArtifactKind::File,
        uri: format!("s3://evidence/{step}/{index}/"),
        checksum: None,
        content_type: None,
        byte_len: None,
        retention_class: None,
        encryption: None,
        redaction: RedactionStatus::Unredacted,
        created_at: AgentTimestampMillis::new(1),
        metadata: AgentAttributes::default(),
    };
    let encoded = |reference: &ArtifactRef| {
        serde_json::to_vec(reference)
            .expect("the reference encodes")
            .len()
    };
    let padding = LARGE_EVIDENCE_REFERENCE_BYTES - encoded(&reference);
    reference.uri.push_str(&"u".repeat(padding));
    let bytes = encoded(&reference);
    assert!(
        (1_900..=2_048).contains(&bytes),
        "the reference is {bytes} bytes"
    );
    reference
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

/// The claim appends the run holds.
async fn held_appends(fx: &Fixture) -> Vec<AgentRunEffect> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    committed_append(run.state().expect("state"))
}

/// The run's stored record and its revision.
async fn stored(fx: &Fixture) -> rakka_persistence::StateRecord<rakka_agent::AgentRunState> {
    fx.runs
        .load(&common::run_scope().persistence_id())
        .await
        .expect("the run record loads")
        .expect("the run record exists")
}

/// A successful claim append's outcome.
fn appended(step: usize) -> AgentRunEffectOutcome {
    AgentRunEffectOutcome::ClaimAppend {
        claim: AgentCommunalClaimId::new(format!("claim-{step}")).expect("the claim id is valid"),
    }
}

fn text_turn(text: &str) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text(text)
        .with_usage(AgentModelUsage {
            input_tokens: 8,
            output_tokens: 4,
            cost_micros: 2,
            ..Default::default()
        })
}

/// Settles the run so its committed effects are dispatchable, then records
/// `outcome` against its one outstanding claim-append effect without driving
/// anything else — the model wait the run holds is left exactly as it was.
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
    let scope = common::run_scope();
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&scope)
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
    .expect("the result applies");
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    committed_append(run.state().expect("state"))
        .into_iter()
        .find(|held| held.effect_id == effect.effect_id)
        .expect("the effect record survives its resolution")
}

/// How the world's run ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ending {
    Completed,
    Failed,
    Cancelled,
}

impl Ending {
    const ALL: [Self; 3] = [Self::Completed, Self::Failed, Self::Cancelled];

    fn status(self) -> AgentRunStatus {
        match self {
            Self::Completed => AgentRunStatus::Completed,
            Self::Failed => AgentRunStatus::Failed,
            Self::Cancelled => AgentRunStatus::Cancelled,
        }
    }
}

fn tool_calling_turn(tool: &str) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Let me look that up.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id"),
                AgentToolId::new(tool).expect("tool id"),
                serde_json::json!({ "query": "ticket" }),
            )
            .expect("the tool call is bounded"),
        )
        .with_usage(AgentModelUsage {
            input_tokens: 8,
            output_tokens: 4,
            cost_micros: 2,
            ..Default::default()
        })
}

/// A goal world with the recording executor, driven to its terminal status.
async fn ended_goal_world(ending: Ending, executor: Arc<RecordingClaimAppendExecutor>) -> Fixture {
    let adapter = match ending {
        Ending::Failed => {
            DeterministicModelAdapter::new().with_turn_for(1, tool_calling_turn("flaky-tool"))
        }
        Ending::Completed | Ending::Cancelled => DeterministicModelAdapter::new()
            .with_turn_for(1, text_turn("thinking"))
            .with_turn_for(2, common::proposing_turn()),
    };
    let mut dispatcher =
        ScriptedDispatcher::with_adapter(adapter).with_claim_append_executor(executor);
    if ending == Ending::Failed {
        dispatcher =
            dispatcher.with_tool_failure("flaky-tool", "tool-unavailable", "the tool is down");
    }
    let fx = Fixture::new(dispatcher);
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.knowledge_spaces.insert(space("space-alpha"));
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    if ending == Ending::Cancelled {
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("recover");
        run.settle_side_effects(&fx.router, fx.now())
            .await
            .expect("crank to the model wait");
        run.apply(
            AgentRunEntityCommand::Cancel {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::Cancellation,
                    [common::TENANT, common::AGENT, "1"],
                )
                .expect("derivable"),
                reason: "operator stopped the work".to_string(),
            },
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the cancel applies");
    }
    fx.pump().await.expect("the loop runs to its end");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, ending.status(), "the world ended as scripted");
    assert!(
        run.terminal_at.is_some(),
        "the terminal transition stamped the run"
    );
    fx
}

/// A goal world, with the recording executor, whose model calls `lookup` on
/// turns 1 to `tool_turns` and proposes on the turn after.
async fn tool_turns_world(tool_turns: u64, definition: AgentTaskDefinition) -> Fixture {
    let mut adapter = DeterministicModelAdapter::new();
    for turn in 1..=tool_turns {
        adapter = adapter.with_turn_for(turn, tool_calling_turn("lookup"));
    }
    adapter = adapter.with_turn_for(tool_turns + 1, common::proposing_turn());
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(adapter)
            .with_claim_append_executor(RecordingClaimAppendExecutor::new()),
    );
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.knowledge_spaces.insert(space("space-alpha"));
    fx.apply_task_command(goal_task_creation_command(
        definition,
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    fx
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

/// The one dispatched, still-outstanding effect of `kind` the run holds.
async fn dispatched_effect(fx: &Fixture, kind: AgentRunEffectKind) -> AgentRunEffect {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let state = run.state().expect("state");
    let effects: Vec<AgentRunEffect> = state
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

/// Records the dispatcher's scripted answer to exactly one effect and nothing
/// else, so a test chooses which result lands first. The refusal, when the
/// run refuses it, is the caller's to judge.
async fn answer_effect(
    fx: &Fixture,
    effect: &AgentRunEffect,
) -> Result<AgentRunEntityReply, rakka_agent::AgentRunError> {
    let outcome = fx.dispatcher.answer(effect).await;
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
/// answered and its tool call dispatched.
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

/// Records the turn the run is on by answering its one dispatched tool call.
async fn record_the_turn(fx: &Fixture, turn: u64) {
    let tool = dispatched_effect(fx, AgentRunEffectKind::ToolCall).await;
    let reply = answer_effect(fx, &tool)
        .await
        .map_err(|error| format!("{}: {error}", error.code()));
    assert!(
        matches!(reply, Ok(AgentRunEntityReply::Applied { .. })),
        "turn {turn}'s tool result is recorded, got {reply:?}"
    );
}

/// Issue #259's reproduction. Each turn of a live run commits a claim append
/// of about 20 KiB while its tool is out, and the append finishes after the
/// tool result has recorded the turn. Before the fix every such append
/// stayed: it was still out when its own turn was recorded, and was of an
/// earlier turn at every turn after. Twelve of them pass the 208 KiB bound,
/// and the run's tool result on turn ten was refused `run-state-too-large`.
///
/// Recorded turns now drop them, so the record holds the last append alone.
#[tokio::test]
async fn claim_appends_finishing_after_their_turn_no_longer_fill_the_record() {
    const TOOL_TURNS: u64 = 12;
    let fx = tool_turns_world(TOOL_TURNS, common::unbounded_task_definition()).await;

    for turn in 1..=TOOL_TURNS {
        drive_to_tools(&fx, turn).await;
        let step = usize::try_from(turn).expect("the turn fits");
        let reply = apply_append(
            &fx,
            &format!("turn-{turn}"),
            large_claim("space-alpha", step, 8),
        )
        .await
        .unwrap_or_else(|error| panic!("turn {turn}: the append applies: {error}"));
        assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
        settle(&fx).await;
        record_the_turn(&fx, turn).await;
        let resolved = resolve_claim_append(&fx, appended(step)).await;
        assert_eq!(resolved.status, AgentRunEffectStatus::Succeeded);
        assert_eq!(resolved.turn, turn, "the append is stamped with its turn");
    }

    let held = held_appends(&fx).await;
    assert_eq!(
        held.iter()
            .map(|effect| (effect.turn, effect.status))
            .collect::<Vec<_>>(),
        vec![(TOOL_TURNS, AgentRunEffectStatus::Succeeded)],
        "only the last append, which finished after the last recorded turn, is held"
    );

    let record = stored(&fx).await;
    let snapshot = AgentOperationalSnapshot::derive(&record.state, record.revision, fx.now());
    let listed: Vec<_> = snapshot
        .collaboration
        .claim_appends
        .iter()
        .map(|view| &view.effect_id)
        .collect();
    let held_ids: Vec<_> = held.iter().map(|effect| &effect.effect_id).collect();
    assert_eq!(listed, held_ids, "the snapshot lists what the record holds");

    let bytes = record
        .state
        .run()
        .expect("the run exists")
        .materialized_size_bytes();
    assert!(
        bytes <= AGENT_RUN_MATERIALIZED_MAX_BYTES - AGENT_RUN_STATE_GROWTH_RESERVE_BYTES,
        "the record is {bytes} bytes, past the room a run keeps for its growth"
    );
}

/// A result redelivered after its write has left is answered from the
/// operation log: `Duplicate`, and nothing is written.
#[tokio::test]
async fn a_result_redelivered_after_its_write_left_is_answered_from_the_log() {
    let fx = tool_turns_world(2, task_definition()).await;
    drive_to_tools(&fx, 1).await;
    apply_append(&fx, "redelivered", large_claim("space-alpha", 1, 8))
        .await
        .expect("the append applies");
    settle(&fx).await;
    let append = dispatched_effect(&fx, AgentRunEffectKind::ClaimAppendCall).await;
    record_the_turn(&fx, 1).await;
    let result = AgentRunEntityCommand::RecordEffectResult {
        operation_id: append
            .result_operation_id(&common::run_scope())
            .expect("the result operation id derives"),
        effect_id: append.effect_id.clone(),
        generation: append.generation,
        attempt: append.attempts.saturating_add(1),
        fence: 0,
        outcome: Box::new(appended(1)),
    };
    {
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("recover");
        let reply = run
            .apply(result.clone(), &fx.router, fx.now())
            .await
            .expect("the result applies");
        assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
    }
    let finished: Vec<_> = held_appends(&fx)
        .await
        .into_iter()
        .map(|effect| (effect.turn, effect.status))
        .collect();
    assert_eq!(
        finished,
        vec![(1, AgentRunEffectStatus::Succeeded)],
        "the append finished after its turn was recorded"
    );

    drive_to_tools(&fx, 2).await;
    record_the_turn(&fx, 2).await;
    assert!(
        held_appends(&fx).await.is_empty(),
        "the finished append left when turn 2 was recorded"
    );

    let before = stored(&fx).await.revision;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let reply = run
        .apply(result, &fx.router, fx.now())
        .await
        .expect("the redelivered result answers");
    assert!(
        matches!(reply, AgentRunEntityReply::Duplicate { .. }),
        "the redelivered result is answered from the log: {reply:?}"
    );
    assert_eq!(
        stored(&fx).await.revision,
        before,
        "the redelivery wrote nothing"
    );
}

/// A run resting on its proposal records no turn, so a write it accepts and
/// finishes while resting stays, and stays once the task accepts the proposal
/// and the run ends.
#[tokio::test]
async fn a_write_accepted_while_resting_on_a_proposal_stays_when_the_run_ends() {
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new().with_turn_for(1, common::proposing_turn()),
        )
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
    settle(&fx).await;
    // The proposal's first deliveries are lost, so the run rests on it.
    for _ in 0..16 {
        fx.task_transport.inject(ExchangeFault::LoseEnvelope);
    }
    drive(&fx).await;
    settle(&fx).await;
    let resting = fx.run_snapshot().await.expect("the run exists");
    assert!(resting.proposal.is_some(), "the run rests on its proposal");
    assert_eq!(resting.status, AgentRunStatus::Running);

    apply_append(&fx, "while-resting", large_claim("space-alpha", 1, 8))
        .await
        .expect("the append applies");
    let finished = resolve_claim_append(&fx, appended(1)).await;
    assert_eq!(finished.status, AgentRunEffectStatus::Succeeded);
    let still = fx.run_snapshot().await.expect("the run exists");
    assert!(
        still.proposal.is_some() && !still.status.is_terminal(),
        "the run still rests on its proposal"
    );
    assert_eq!(
        held_appends(&fx).await.len(),
        1,
        "the finished append is held while the run rests"
    );

    // The proposal gets through once the lost deliveries are spent, and the
    // task accepts it.
    for _ in 0..32 {
        fx.pump().await.expect("the loop runs");
        if fx
            .run_snapshot()
            .await
            .expect("the run exists")
            .status
            .is_terminal()
        {
            break;
        }
    }
    let ended = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(ended.status, AgentRunStatus::Completed, "the task accepted");

    let held: Vec<_> = held_appends(&fx)
        .await
        .into_iter()
        .map(|effect| (effect.effect_id, effect.status))
        .collect();
    assert_eq!(
        held,
        vec![(finished.effect_id, AgentRunEffectStatus::Succeeded)],
        "the ended run keeps the write it finished while resting"
    );
}

/// An ended run records no turn, so it keeps every write it finished inside
/// its post-terminal window, however often it is settled.
#[tokio::test]
async fn an_ended_run_keeps_its_finished_writes() {
    for ending in Ending::ALL {
        let fx = ended_goal_world(ending, RecordingClaimAppendExecutor::new()).await;
        for step in 1..=2 {
            apply_append(
                &fx,
                &format!("post-{step}"),
                large_claim("space-alpha", step, 8),
            )
            .await
            .unwrap_or_else(|error| {
                panic!("{ending:?}: the post-terminal append applies: {error}")
            });
            let finished = resolve_claim_append(&fx, appended(step)).await;
            assert_eq!(finished.status, AgentRunEffectStatus::Succeeded);
        }
        settle(&fx).await;
        settle(&fx).await;

        let held: Vec<_> = held_appends(&fx)
            .await
            .into_iter()
            .map(|effect| effect.status)
            .collect();
        assert_eq!(
            held,
            vec![AgentRunEffectStatus::Succeeded; 2],
            "{ending:?}: the ended run keeps both finished writes"
        );
        let run = fx.run_snapshot().await.expect("the run exists");
        assert_eq!(
            run.status,
            ending.status(),
            "{ending:?}: the run stays ended"
        );
    }
}

/// A promotion whose receipt would be larger than the whole receipt budget
/// still succeeds: the receipt is provenance, the private store is the
/// source of truth, so the list simply does not keep it.
#[tokio::test]
async fn an_oversized_promotion_receipt_is_not_kept_and_the_promotion_still_succeeds() {
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let snapshots = Arc::new(InMemoryContextSnapshotStore::new());
    let private = Arc::new(InMemoryAgentPrivateMemoryStore::new());
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, text_turn("thinking"))
            .with_turn_for(
                2,
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                    .with_text("I have an answer.")
                    .with_proposal(
                        AgentTaskContent::inline(json!({ "answer": "resolved" }))
                            .expect("the proposal is inline-bounded"),
                    )
                    .with_usage(AgentModelUsage {
                        input_tokens: 10,
                        output_tokens: 5,
                        cost_micros: 3,
                        ..Default::default()
                    }),
            ),
    )
    .with_memory_promotion_executor(Arc::new(SessionMemoryPromotionExecutor::new(
        session.clone(),
        private.clone(),
    )));
    let fx = Fixture::new(dispatcher)
        .with_memory(AgentRunMemory::new(session, snapshots).with_private_store(private));
    fx.instantiate_agent().await;
    fx.create_task().await;

    // Crank to the turn-two wait, so the run is live with session entries.
    settle(&fx).await;
    drive(&fx).await;
    settle(&fx).await;

    let command = AgentRunEntityCommand::PromoteMemory {
        operation_id: promotion_operation_id(&common::run_scope(), "oversized")
            .expect("operation id"),
        promotion: Box::new(AgentMemoryPromotionRequest {
            from_sequence: MemorySequence::new(1),
            to_sequence: MemorySequence::new(2),
            kind: AgentPrivateMemoryKind::Semantic,
            target: None,
            confidence_bps: 9_000,
            requested_by: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "memory-curator".to_string(),
                display_name: None,
            },
            roles: None,
        }),
    };
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .expect("the promotion commits");
    settle(&fx).await;
    let effect = dispatched_effect(&fx, AgentRunEffectKind::MemoryPromotionCall).await;

    let promoted = (0..64)
        .map(|index| AgentPromotedMemoryRef {
            memory_id: AgentPrivateMemoryId::new(format!(
                "{:m<width$}",
                format!("mem-{index}-"),
                width = AGENT_IDENTITY_MAX_LENGTH
            ))
            .expect("the memory id is valid"),
            revision: AgentRevisionNumber::INITIAL,
            source_entry: MemoryEntryId::new(format!(
                "{:e<width$}",
                format!("entry-{index}-"),
                width = AGENT_IDENTITY_MAX_LENGTH
            ))
            .expect("the entry id is valid"),
        })
        .collect();
    let scope = common::run_scope();
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let reply = Box::pin(
        run.apply(
            AgentRunEntityCommand::RecordEffectResult {
                operation_id: effect
                    .result_operation_id(&scope)
                    .expect("result operation id"),
                effect_id: effect.effect_id.clone(),
                generation: effect.generation,
                attempt: effect.attempts.saturating_add(1),
                fence: 0,
                outcome: Box::new(AgentRunEffectOutcome::MemoryPromotion { promoted }),
            },
            &fx.router,
            fx.now(),
        ),
    )
    .await;
    assert!(
        matches!(reply, Ok(AgentRunEntityReply::Applied { .. })),
        "the result is recorded: {reply:?}"
    );

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let state = run.state().expect("state");
    let loop_state = state.loop_state().expect("the loop is started");
    let held = loop_state
        .effects()
        .iter()
        .find(|held| held.effect_id == effect.effect_id)
        .expect("the effect record survives");
    assert_eq!(held.status, AgentRunEffectStatus::Succeeded);
    assert!(
        loop_state
            .memory_promotions()
            .iter()
            .all(|receipt| receipt.effect_id != effect.effect_id),
        "the oversized receipt is not kept"
    );
}

/// A claim whose statement differs at each `step`, carrying an inline object
/// of 512 serialized bytes and no evidence.
fn small_claim(step: usize) -> AgentClaimAppendRequest {
    let envelope = serde_json::to_vec(&json!({ "note": "" }))
        .expect("the object encodes")
        .len();
    let object = json!({ "note": "n".repeat(512 - envelope) });
    AgentClaimAppendRequest {
        object: AgentClaimObjectRequest::Value(
            AgentTaskContent::inline(object).expect("the object is inline-bounded"),
        ),
        evidence: Vec::new(),
        ..large_claim("space-alpha", step, 0)
    }
}

/// Applies claim appends `make(step)` under operation ids `{prefix}-{step}`,
/// resolving each one `Succeeded`, until one is refused. Asserts the refusal
/// is `run-state-no-room` and recorded nothing, record and revision alike,
/// and returns how many were accepted before it and the refused step.
async fn append_until_refused(
    fx: &Fixture,
    prefix: &str,
    make: impl Fn(usize) -> AgentClaimAppendRequest,
) -> (usize, usize) {
    for step in 1..=128 {
        let before = stored(fx).await;
        match apply_append(fx, &format!("{prefix}-{step}"), make(step)).await {
            Ok(reply) => assert!(
                matches!(reply, AgentRunEntityReply::Applied { .. }),
                "{prefix}-{step}: the append applies, got {reply:?}"
            ),
            Err(error) => {
                assert_eq!(
                    error.code(),
                    "run-state-no-room",
                    "{prefix}-{step}: the append is refused for room: {error}"
                );
                let after = stored(fx).await;
                assert_eq!(
                    after.revision, before.revision,
                    "{prefix}-{step}: the refusal moved no revision"
                );
                assert!(
                    after.state == before.state,
                    "{prefix}-{step}: the refusal recorded nothing"
                );
                return (step - 1, step);
            }
        }
        let finished = resolve_claim_append(fx, appended(step)).await;
        assert_eq!(finished.status, AgentRunEffectStatus::Succeeded);
    }
    panic!("{prefix}: no append was refused");
}

/// Issue #259's reproduction inside one turn. While a live run waits on its
/// tool, every claim append it accepts finishes inside that turn, so no
/// recorded turn drops it. Before the fix no append was refused: five of
/// these 37 KiB appends finished, the sixth was accepted but its own result
/// was refused `run-state-too-large`, and so was the turn's tool result
/// (227,800 bytes against the 212,992 byte bound), so the run could never
/// record its turn.
///
/// Now the append that would leave no room is refused `run-state-no-room`
/// and records nothing (measured on 2026-12-15: the second, at 85,799 bytes
/// against the 81,920 byte room). The tool result records the turn, which
/// drops the finished appends, and the refused command, sent again under its
/// own operation id, is accepted.
#[tokio::test]
async fn writes_inside_one_turn_are_refused_once_they_leave_no_room() {
    let fx = tool_turns_world(2, common::unbounded_task_definition()).await;
    drive_to_tools(&fx, 1).await;

    let (accepted, refused) = append_until_refused(&fx, "in-turn", |step| {
        large_claim("space-alpha", step, AGENT_CLAIM_APPEND_MAX_EVIDENCE)
    })
    .await;
    assert!(accepted >= 1, "at least one large append fits");
    assert_eq!(held_appends(&fx).await.len(), accepted);

    record_the_turn(&fx, 1).await;
    assert!(
        held_appends(&fx).await.is_empty(),
        "recording the turn dropped the finished appends"
    );

    let reply = apply_append(
        &fx,
        &format!("in-turn-{refused}"),
        large_claim("space-alpha", refused, AGENT_CLAIM_APPEND_MAX_EVIDENCE),
    )
    .await
    .unwrap_or_else(|error| panic!("the refused append applies once there is room: {error}"));
    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
}

/// An ended run records no turn, so its finished writes stay, and it is
/// held to the same room: the write that would leave none is refused
/// `run-state-no-room`, records nothing, and every write it finished before
/// is still held.
#[tokio::test]
async fn an_ended_run_refuses_a_write_past_the_bound() {
    let fx = ended_goal_world(Ending::Completed, RecordingClaimAppendExecutor::new()).await;
    let (accepted, _) = append_until_refused(&fx, "ended", |step| {
        large_claim("space-alpha", step, AGENT_CLAIM_APPEND_MAX_EVIDENCE)
    })
    .await;
    assert!(accepted >= 1, "at least one large append fits");

    let held: Vec<_> = held_appends(&fx)
        .await
        .into_iter()
        .map(|effect| effect.status)
        .collect();
    assert_eq!(
        held,
        vec![AgentRunEffectStatus::Succeeded; accepted],
        "every finished append is still held"
    );
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Completed, "the run stays ended");
}

/// `EvaluateGoal` is held to the same room as a write.
///
/// The run is padded with small appends, each finished within one turn,
/// until one is refused. The evaluation is then refused too, because it adds
/// more than the refused small append did. The inequality this rests on, at
/// ordinary identifiers on a traced run (measured for issue #259): an
/// evaluation's request, held in its entry of about 950 bytes, plus its
/// 21,847 bytes of growth exceeds a small append's entry of about 1,600 bytes
/// plus its 4,800 bytes of growth. The run-level term counts once for either.
/// Measured here on 2026-12-15: the small append was refused at 83,338 bytes,
/// and the evaluation at 99,742, against the 81,920 byte room.
#[tokio::test]
async fn evaluate_goal_is_refused_when_it_leaves_no_room() {
    let fx = tool_turns_world(1, common::unbounded_task_definition()).await;
    drive_to_tools(&fx, 1).await;
    let (accepted, _) = append_until_refused(&fx, "small", small_claim).await;
    assert!(accepted >= 1, "small appends fit before the room runs out");

    let before = stored(&fx).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let error = Box::pin(
        run.apply(
            AgentRunEntityCommand::EvaluateGoal {
                operation_id: evaluation_operation_id(&common::run_scope(), "no-room")
                    .expect("the operation id derives"),
                evaluation: Box::new(common::goal_evaluation_request(
                    AgentRevisionNumber::INITIAL,
                )),
            },
            &fx.router,
            fx.now(),
        ),
    )
    .await
    .expect_err("the evaluation leaves no room");
    assert_eq!(error.code(), "run-state-no-room", "{error}");
    let after = stored(&fx).await;
    assert_eq!(after.revision, before.revision);
    assert!(after.state == before.state, "the refusal recorded nothing");
}

/// A checkpoint decision key of exactly
/// [`AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES`], made of `\` after a
/// first segment naming `index`.
fn escalation_key(index: usize) -> AgentOperationId {
    let first = format!("escalation-{index}");
    let base = AgentOperationId::new(AgentOperationKind::CheckpointResolution, [first.as_str()])
        .expect("the base derives")
        .as_str()
        .len();
    let mut segments = vec![first];
    let mut remaining = AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES - base;
    while remaining > 0 {
        let take = if remaining > 201 { 100 } else { remaining - 1 };
        segments.push("\\".repeat(take));
        remaining -= take + 1;
    }
    let key = AgentOperationId::new(AgentOperationKind::CheckpointResolution, segments)
        .expect("the key derives");
    assert_eq!(
        key.as_str().len(),
        AGENT_RUN_CHECKPOINT_OPERATION_ID_MAX_BYTES
    );
    key
}

/// A person's escalation of a write's reconciliation checkpoint that would
/// leave no room is refused `run-state-no-room`, and through the entity it
/// records nothing: the stored record and its revision are as they were
/// (issue #259, Amendment A7).
///
/// A claim append is parked, and the run padded with appends until one is
/// refused. Each escalation stores its key, so escalations under fresh keys
/// at the cap are sent until one is refused.
#[tokio::test]
async fn a_refused_escalation_records_nothing() {
    let fx = tool_turns_world(1, common::unbounded_task_definition()).await;
    drive_to_tools(&fx, 1).await;
    apply_append(&fx, "parked", small_claim(0))
        .await
        .expect("the append applies");
    let parked = resolve_claim_append(
        &fx,
        AgentRunEffectOutcome::indeterminate("outcome-unknown", "the store did not answer"),
    )
    .await;
    assert_eq!(parked.status, AgentRunEffectStatus::Indeterminate);
    let checkpoint = stored(&fx)
        .await
        .state
        .loop_state()
        .expect("the loop is started")
        .open_checkpoints()
        .iter()
        .find(|checkpoint| {
            checkpoint.bound_effect.effect_id == parked.effect_id
                && checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
        })
        .expect("the park opens its checkpoint")
        .checkpoint_id
        .clone();

    append_until_refused(&fx, "large", |step| {
        large_claim("space-alpha", step, AGENT_CLAIM_APPEND_MAX_EVIDENCE)
    })
    .await;
    append_until_refused(&fx, "small", |step| small_claim(1_000 + step)).await;

    for index in 0..=8 {
        let before = stored(&fx).await;
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("recover");
        let reply = Box::pin(run.apply(
            AgentRunEntityCommand::ResolveCheckpoint {
                operation_id: escalation_key(index),
                checkpoint_id: checkpoint.clone(),
                resolver: PrincipalRef {
                    principal_type: "user".to_string(),
                    principal_id: "operator".to_string(),
                    display_name: None,
                },
                decision: Box::new(AgentCheckpointDecision::Reconciliation(
                    AgentReconciliationDecision::Escalate,
                )),
                telemetry: AgentTelemetryContext::default(),
            },
            &fx.router,
            fx.now(),
        ))
        .await;
        match reply {
            Ok(reply) => assert!(
                matches!(reply, AgentRunEntityReply::Applied { .. }),
                "escalation {index} applies, got {reply:?}"
            ),
            Err(error) => {
                assert_eq!(error.code(), "run-state-no-room", "{error}");
                let after = stored(&fx).await;
                assert_eq!(after.revision, before.revision, "no revision moved");
                assert!(after.state == before.state, "the refusal recorded nothing");
                return;
            }
        }
    }
    panic!("no escalation was refused");
}

/// A goal world with session memory, a private store and the recording
/// claim executor wired, whose model calls `lookup` on turn 1 and proposes
/// on turn 2.
async fn memory_tool_world() -> Fixture {
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let snapshots = Arc::new(InMemoryContextSnapshotStore::new());
    let private = Arc::new(InMemoryAgentPrivateMemoryStore::new());
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, tool_calling_turn("lookup"))
            .with_turn_for(2, common::proposing_turn()),
    )
    .with_claim_append_executor(RecordingClaimAppendExecutor::new())
    .with_memory_promotion_executor(Arc::new(SessionMemoryPromotionExecutor::new(
        session.clone(),
        private.clone(),
    )));
    let fx = Fixture::new(dispatcher)
        .with_memory(AgentRunMemory::new(session, snapshots).with_private_store(private));
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.knowledge_spaces.insert(space("space-alpha"));
    fx.apply_task_command(goal_task_creation_command(
        common::unbounded_task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    fx
}

/// Applies a memory promotion of the run's first session entry under the
/// operation id `discriminator` names.
async fn apply_promotion(
    fx: &Fixture,
    discriminator: &str,
) -> Result<AgentRunEntityReply, rakka_agent::AgentRunError> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    Box::pin(
        run.apply(
            AgentRunEntityCommand::PromoteMemory {
                operation_id: promotion_operation_id(&common::run_scope(), discriminator)
                    .expect("the operation id derives"),
                promotion: Box::new(AgentMemoryPromotionRequest {
                    from_sequence: MemorySequence::new(1),
                    to_sequence: MemorySequence::new(1),
                    kind: AgentPrivateMemoryKind::Semantic,
                    target: None,
                    confidence_bps: 9_000,
                    requested_by: PrincipalRef {
                        principal_type: "service".to_string(),
                        principal_id: "memory-curator".to_string(),
                        display_name: None,
                    },
                    roles: None,
                }),
            },
            &fx.router,
            fx.now(),
        ),
    )
    .await
}

/// A memory promotion is held to the same room as a claim append, inside one
/// turn: once the run is padded with appends until one is refused, a
/// promotion, whose growth also counts the receipt list's free room, is
/// refused `run-state-no-room` and records nothing. Once the tool result
/// records the turn and the finished appends leave, the same promotion is
/// accepted.
#[tokio::test]
async fn a_promotion_is_refused_when_it_leaves_no_room() {
    let fx = memory_tool_world().await;
    drive_to_tools(&fx, 1).await;
    append_until_refused(&fx, "large", |step| {
        large_claim("space-alpha", step, AGENT_CLAIM_APPEND_MAX_EVIDENCE)
    })
    .await;
    append_until_refused(&fx, "small", |step| small_claim(1_000 + step)).await;

    let before = stored(&fx).await;
    let error = apply_promotion(&fx, "no-room")
        .await
        .expect_err("the promotion leaves no room");
    assert_eq!(error.code(), "run-state-no-room", "{error}");
    let after = stored(&fx).await;
    assert_eq!(after.revision, before.revision, "no revision moved");
    assert!(after.state == before.state, "the refusal recorded nothing");

    record_the_turn(&fx, 1).await;
    let reply = apply_promotion(&fx, "no-room")
        .await
        .unwrap_or_else(|error| panic!("the promotion applies once there is room: {error}"));
    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));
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

/// The run's stored promotion receipts.
async fn stored_receipts(fx: &Fixture) -> Vec<AgentMemoryPromotionRecord> {
    stored(fx)
        .await
        .state
        .loop_state()
        .expect("the loop is started")
        .memory_promotions()
        .to_vec()
}

/// A receipt list over its byte budget, as an older build that bounded it
/// only by count could leave it, decodes as stored, and the next accepted
/// command trims it to the budget, oldest receipts first (issue #259, design
/// test 9).
#[tokio::test]
async fn a_stored_receipt_list_over_budget_is_trimmed_by_the_next_accepted_command() {
    let fx = tool_turns_world(1, common::unbounded_task_definition()).await;
    drive_to_tools(&fx, 1).await;

    let wide = |prefix: String| format!("{prefix:m<width$}", width = AGENT_IDENTITY_MAX_LENGTH);
    let receipts: Vec<AgentMemoryPromotionRecord> = (0..AGENT_RUN_MAX_MEMORY_PROMOTIONS)
        .map(|index| AgentMemoryPromotionRecord {
            effect_id: AgentEffectId::new(format!("earlier-promotion-{index}")),
            promoted: (0..3)
                .map(|slot| AgentPromotedMemoryRef {
                    memory_id: AgentPrivateMemoryId::new(wide(format!("mem-{index}-{slot}-")))
                        .expect("the memory id is valid"),
                    revision: AgentRevisionNumber::INITIAL,
                    source_entry: MemoryEntryId::new(wide(format!("entry-{index}-{slot}-")))
                        .expect("the entry id is valid"),
                })
                .collect(),
            recorded_at: AgentTimestampMillis::new(1),
        })
        .collect();
    let bytes = |receipts: &[AgentMemoryPromotionRecord]| {
        serde_json::to_vec(receipts)
            .expect("the receipts encode")
            .len()
    };
    assert!(
        bytes(&receipts) > AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
        "the list is over its budget: {} bytes",
        bytes(&receipts)
    );
    rewrite_run(&fx, |value| {
        value["run"]["loop_state"]["memory_promotions"] =
            serde_json::to_value(&receipts).expect("the receipts encode");
    })
    .await;
    assert_eq!(
        stored_receipts(&fx).await,
        receipts,
        "the list over budget decodes as stored"
    );

    let reply = apply_append(&fx, "trims-receipts", small_claim(1))
        .await
        .expect("the append applies");
    assert!(matches!(reply, AgentRunEntityReply::Applied { .. }));

    let held = stored_receipts(&fx).await;
    assert!(
        bytes(&held) <= AGENT_RUN_MEMORY_PROMOTIONS_MAX_BYTES,
        "the accepted command trimmed the list to its budget: {} bytes",
        bytes(&held)
    );
    assert!(!held.is_empty(), "the newest receipts are kept");
    assert_eq!(
        held.as_slice(),
        &receipts[receipts.len() - held.len()..],
        "the oldest receipts are dropped first"
    );
}
