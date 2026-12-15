//! Memory writes leave room in a run's record (issue #259).
//!
//! A memory write — a memory promotion or a claim append — is held outside the
//! turn: the turn neither waits on it nor rests on its outcome, so it often
//! finishes after the turn it was stamped with has been recorded. Recording a
//! turn drops every finished write, whatever turn it was stamped with, so a
//! live run's record does not fill with them until it can never record again.
//! A run resting on its proposal records no turn, and an ended run records
//! none, so both keep the writes they finished.

mod common;

use std::sync::{Arc, Mutex};

use common::{goal_spec, goal_spec_draft, goal_task_creation_command, task_definition};
use rakka_agent::testkit::{DeterministicModelAdapter, ExchangeFault, ScriptedDispatcher};
use rakka_agent::{
    claim_append_operation_id, AgentClaimAppendExecutor, AgentClaimAppendFinding,
    AgentClaimAppendProvenance, AgentClaimAppendRequest, AgentClaimObjectRequest,
    AgentCommunalClaimId, AgentDispatchFuture, AgentLoopPhase, AgentModelTurn, AgentModelUsage,
    AgentOperationId, AgentOperationKind, AgentOperationalSnapshot, AgentRunEffect,
    AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEffectStatus, AgentRunEntityCommand,
    AgentRunEntityReply, AgentRunScope, AgentRunStatus, AgentTaskContent, AgentTaskDefinition,
    AgentToolCallId, AgentToolCallRequest, AgentToolId, KnowledgeSpaceId,
    AGENT_CLAIM_APPEND_MAX_EVIDENCE, AGENT_RUN_MATERIALIZED_MAX_BYTES,
    AGENT_RUN_STATE_GROWTH_RESERVE_BYTES, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent::{
    promotion_operation_id, AgentMemoryPromotionRequest, AgentPrivateMemoryId,
    AgentPrivateMemoryKind, AgentPromotedMemoryRef, AgentRevisionNumber, AgentRunMemory,
    InMemoryAgentPrivateMemoryStore, InMemoryContextSnapshotStore, InMemorySessionMemoryStore,
    MemoryEntryId, MemorySequence, SessionMemoryPromotionExecutor, AGENT_IDENTITY_MAX_LENGTH,
};
use rakka_agent_workflow::{
    AgentAttributes, AgentTimestampMillis, ArtifactKind, ArtifactRef, PrincipalRef, RedactionStatus,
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
