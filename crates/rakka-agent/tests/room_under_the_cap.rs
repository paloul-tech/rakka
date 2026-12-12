//! A turn that doesn't fit under the cap of eight waits for room
//! (issue #257).
//!
//! A run may hold eight `Pending` or `Ready` effects of any kind
//! (`AGENT_RUN_MAX_PENDING_EFFECTS`). Memory promotions and claim appends no
//! longer count as calls at once, so a run under a low limit can now reach
//! that cap. A turn that would not fit beside what is out used to fail the
//! whole settle pass with `effect-pending-overflow`, and on every pass after
//! it until something came back.
//!
//! Now the loop takes no step from `PreparingContext` while the run holds
//! eight or more effects, and none from `EvaluatingModelOutput` while what
//! it holds plus the tool calls the model asked for is more than eight. The
//! pass goes on: nothing is written, and the send step still runs. A memory
//! write commanded meanwhile is accepted and sent while it fits. Once enough
//! has come back, the turn commits, and its calls go out as the limit on
//! calls at once allows. A run that only waits for room has not resumed, so
//! no `run-resume` segment closes for it.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    claim_append_operation_id, promotion_operation_id, AgentBudgetAllocation, AgentBudgetCeilings,
    AgentBudgetDimension, AgentClaimAppendExecutor, AgentClaimAppendFinding,
    AgentClaimAppendProvenance, AgentClaimAppendRequest, AgentClaimObjectRequest,
    AgentCommunalClaimId, AgentDispatchFuture, AgentEntityClass, AgentExchangeDeliveryError,
    AgentExchangeDeliveryFuture, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangeRouter,
    AgentExchangeTransport, AgentLoopPhase, AgentLoopState, AgentMemoryPromotionRequest,
    AgentModelTurn, AgentPrivateMemoryKind, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEffectRequest, AgentRunEffectStatus, AgentRunEntityCommand,
    AgentRunEntityReply, AgentRunError, AgentRunMemory, AgentRunScope, AgentRunStatus,
    AgentSchemaPolicy, AgentSegmentOperation, AgentTaskContent, AgentTaskDefinition,
    AgentToolCallId, AgentToolCallRequest, AgentToolId, InMemoryAgentPrivateMemoryStore,
    InMemoryAgentSegmentSink, InMemoryContextSnapshotStore, InMemorySessionMemoryStore,
    KnowledgeSpaceId, MemorySequence, SessionMemoryPromotionExecutor,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentTimestampMillis, PrincipalRef};
use rakka_persistence::DurableStateStore;
use serde_json::json;

mod common;

use common::*;

/// The cap on what a run may hold, `AGENT_RUN_MAX_PENDING_EFFECTS`.
const CAP: usize = 8;

/// The tools the model calls in a turn that does not fit beside three
/// memory writes: six, and 3 + 6 = 9 is more than the cap.
const SIX: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

/// The model's call of `tool`, under the call id `call-{tool}`.
fn call(tool: &str) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(format!("call-{tool}")).expect("the call id is valid"),
        AgentToolId::new(tool).expect("the tool id is valid"),
        json!({}),
    )
    .expect("the tool call is bounded")
}

/// A model turn that calls every tool in `tools`, in that order.
fn calling(tools: &[&str]) -> AgentModelTurn {
    tools.iter().fold(
        AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text("Calling tools."),
        |turn, tool| turn.with_tool_call(call(tool)),
    )
}

/// A model turn that proposes `answer` and calls nothing.
fn proposing(answer: &str) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": answer }))
                .expect("the proposal is inline-bounded"),
        )
}

/// A claim-append executor that appends every claim it is given.
struct Appending {
    appended: AtomicUsize,
}

impl AgentClaimAppendExecutor for Appending {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _append: &'a AgentClaimAppendRequest,
        _provenance: &'a AgentClaimAppendProvenance,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentClaimAppendFinding> {
        let seen = self.appended.fetch_add(1, Ordering::SeqCst) + 1;
        let claim = AgentCommunalClaimId::new(format!("claim-{seen}")).expect("the claim id");
        Box::pin(async move { Ok(AgentClaimAppendFinding::Appended { claim }) })
    }
}

/// A world whose model plays `turns`, one per turn number from one, that
/// carries out memory promotions and claim appends, and whose task is
/// created under `definition`. Its run has been settled once, so the model
/// call of turn one is out.
async fn memory_world(
    turns: Vec<AgentModelTurn>,
    definition: AgentTaskDefinition,
    segments: Option<Arc<InMemoryAgentSegmentSink>>,
) -> Fixture {
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let private = Arc::new(InMemoryAgentPrivateMemoryStore::new());
    let adapter = turns
        .into_iter()
        .zip(1..)
        .fold(DeterministicModelAdapter::new(), |adapter, (turn, at)| {
            adapter.with_turn_for(at, turn)
        });
    let dispatcher = ScriptedDispatcher::with_adapter(adapter)
        .with_memory_promotion_executor(Arc::new(SessionMemoryPromotionExecutor::new(
            session.clone(),
            private.clone(),
        )))
        .with_claim_append_executor(Arc::new(Appending {
            appended: AtomicUsize::new(0),
        }));
    let fx = Fixture::new(dispatcher).with_memory(
        AgentRunMemory::new(session, Arc::new(InMemoryContextSnapshotStore::new()))
            .with_private_store(private),
    );
    let fx = match segments {
        Some(segments) => fx.with_segments(segments),
        None => fx,
    };
    fx.instantiate_agent().await;
    fx.create_task_with(definition).await;
    settle(&fx).await;
    fx
}

/// The fixture's task definition under `limit` calls at once, and no other
/// ceiling.
fn limited(limit: Option<u32>) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_concurrent_effects: limit,
        ..AgentBudgetCeilings::unbounded()
    })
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

/// Runs the run's settle pass from durable state over `router`, and returns
/// how it ended.
async fn try_settle_over(fx: &Fixture, router: &AgentExchangeRouter) -> Result<(), AgentRunError> {
    let mut run = fx.run();
    let now = fx.now();
    run.recover(now).await?;
    Box::pin(run.settle_side_effects(router, now)).await?;
    Ok(())
}

/// Runs the run's settle pass from durable state, which must succeed.
async fn settle(fx: &Fixture) {
    try_settle_over(fx, &fx.router)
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

/// What the fixture's dispatcher answers for `effect`. A memory write is
/// answered under the run's scope, as the dispatcher's own drive answers
/// it, and must succeed.
async fn outcome_of(fx: &Fixture, effect: &AgentRunEffect) -> AgentRunEffectOutcome {
    let outcome = match &effect.request {
        AgentRunEffectRequest::MemoryPromotion { promotion } => {
            fx.dispatcher
                .promotion_outcome(&run_scope(), effect, promotion, fx.now())
                .await
        }
        AgentRunEffectRequest::ClaimAppend { append, provenance } => {
            fx.dispatcher
                .claim_append_outcome(&run_scope(), effect, append, provenance, fx.now())
                .await
        }
        _ => return fx.dispatcher.answer(effect).await,
    };
    assert!(
        !matches!(outcome, AgentRunEffectOutcome::Failed { .. }),
        "the {} succeeds: {outcome:?}",
        effect.kind()
    );
    outcome
}

/// Records what the fixture's dispatcher answers for `effect` over
/// `router`.
async fn answer_over(fx: &Fixture, router: &AgentExchangeRouter, effect: &AgentRunEffect) {
    let outcome = outcome_of(fx, effect).await;
    apply_over(
        fx,
        router,
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&run_scope())
                .expect("the result operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(outcome),
        },
    )
    .await
    .expect("the result applies");
}

/// Records what the fixture's dispatcher answers for `effect`.
async fn answer(fx: &Fixture, effect: &AgentRunEffect) {
    answer_over(fx, &fx.router, effect).await;
}

/// Every effect of `kind` the run holds, in the order it recorded them.
async fn of_kind(fx: &Fixture, kind: AgentRunEffectKind) -> Vec<AgentRunEffect> {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .filter(|effect| effect.kind() == kind)
        .cloned()
        .collect()
}

/// The one effect of `kind` the run holds for `turn`.
async fn the_one(fx: &Fixture, kind: AgentRunEffectKind, turn: u64) -> AgentRunEffect {
    let held: Vec<AgentRunEffect> = of_kind(fx, kind)
        .await
        .into_iter()
        .filter(|effect| effect.turn == turn)
        .collect();
    assert_eq!(held.len(), 1, "one {kind} of turn {turn} is held: {held:?}");
    held.into_iter().next().expect("one effect")
}

/// The memory writes the run holds: its promotions, then its claim
/// appends, each in the order it recorded them.
async fn memory_writes(fx: &Fixture) -> Vec<AgentRunEffect> {
    let mut writes = of_kind(fx, AgentRunEffectKind::MemoryPromotionCall).await;
    writes.extend(of_kind(fx, AgentRunEffectKind::ClaimAppendCall).await);
    writes
}

/// Whether `effect`'s current generation has reached the sink.
fn sent(fx: &Fixture, effect: &AgentRunEffect) -> bool {
    let ticket = effect.dispatch_ticket_id();
    fx.effects
        .dispatched(&run_scope())
        .iter()
        .any(|held| held.effect_id.as_str() == ticket.as_str())
}

/// The revision of the run's stored record.
async fn revision(fx: &Fixture) -> rakka_persistence::Revision {
    fx.runs
        .load(&run_scope().persistence_id())
        .await
        .expect("the run record loads")
        .expect("the run record exists")
        .revision
}

/// The run's status.
async fn status(fx: &Fixture) -> AgentRunStatus {
    fx.run_snapshot().await.expect("the run exists").status
}

/// Asserts the run waits for room at `phase`: it goes on under `Running`,
/// holds `outstanding` effects, and has committed nothing of the step.
async fn assert_waits_for_room(fx: &Fixture, phase: AgentLoopPhase, outstanding: usize, at: &str) {
    let state = loop_state(fx).await;
    assert_eq!(state.phase(), phase, "{at}: the run waits at {phase:?}");
    assert_eq!(
        status(fx).await,
        AgentRunStatus::Running,
        "{at}: a run that waits for room rests `Running`"
    );
    assert_eq!(
        state.outstanding_effects().count(),
        outstanding,
        "{at}: the run holds {outstanding} effects"
    );
    assert!(
        state.pending_top_up().is_none(),
        "{at}: nothing but room holds the run"
    );
}

/// Pumps the run to its end, which must be its accepted result.
async fn assert_completes(fx: &Fixture) {
    Box::pin(fx.pump()).await.expect("the loop converges");
    let snapshot = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (
            snapshot.status,
            snapshot
                .terminal_reason
                .as_ref()
                .map(|reason| reason.code().to_string())
        ),
        (
            AgentRunStatus::Completed,
            Some("result-accepted".to_string())
        ),
        "the run completes with its result accepted"
    );
}

fn curator() -> PrincipalRef {
    PrincipalRef {
        principal_type: "service".to_string(),
        principal_id: "memory-curator".to_string(),
        display_name: None,
    }
}

/// A promotion of the run's first session entry, under `discriminator`.
fn promote(discriminator: &str) -> AgentRunEntityCommand {
    AgentRunEntityCommand::PromoteMemory {
        operation_id: promotion_operation_id(&run_scope(), discriminator)
            .expect("the operation id derives"),
        promotion: Box::new(AgentMemoryPromotionRequest {
            from_sequence: MemorySequence::new(1),
            to_sequence: MemorySequence::new(1),
            kind: AgentPrivateMemoryKind::Semantic,
            target: None,
            confidence_bps: 9_000,
            requested_by: curator(),
            roles: None,
        }),
    }
}

/// A claim append under `discriminator`.
fn append_claim(discriminator: &str) -> AgentRunEntityCommand {
    AgentRunEntityCommand::AppendClaim {
        operation_id: claim_append_operation_id(&run_scope(), discriminator)
            .expect("the operation id derives"),
        append: Box::new(AgentClaimAppendRequest {
            space: KnowledgeSpaceId::new("space-alpha").expect("the space id is valid"),
            subject: "finding".to_string(),
            predicate: "links".to_string(),
            object: AgentClaimObjectRequest::Value(
                AgentTaskContent::inline(json!({ "note": discriminator }))
                    .expect("the object is inline-bounded"),
            ),
            confidence_bps: 5_000,
            classification: rakka_agent::MemoryClassification::Unclassified,
            evidence: Vec::new(),
            requested_by: curator(),
        }),
    }
}

// ---------------------------------------------------------------------------
// A turn that does not fit waits for a memory write
// ---------------------------------------------------------------------------

/// A world under `limit` whose run has one promotion and two claim appends
/// out, and whose model has just asked for six tool calls: 3 + 6 is more
/// than the cap. The result's own settle pass succeeded and committed none
/// of the turn.
async fn a_turn_that_does_not_fit(
    limit: Option<u32>,
    segments: Option<Arc<InMemoryAgentSegmentSink>>,
) -> Fixture {
    let fx = memory_world(
        vec![calling(&SIX), proposing("resolved")],
        limited(limit),
        segments,
    )
    .await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    assert_eq!(model.status, AgentRunEffectStatus::Ready);

    apply(&fx, promote("promote-1")).await;
    apply(&fx, append_claim("append-1")).await;
    apply(&fx, append_claim("append-2")).await;
    let writes = memory_writes(&fx).await;
    assert_eq!(writes.len(), 3);
    assert!(
        writes
            .iter()
            .all(|write| write.status == AgentRunEffectStatus::Ready && sent(&fx, write)),
        "the three memory writes went out: {writes:?}"
    );

    answer(&fx, &model).await;
    fx
}

/// Asserts the turn of six still waits: no tool call is committed, and the
/// model's turn is still pending with its six calls.
async fn assert_the_turn_waits(fx: &Fixture, outstanding: usize, at: &str) {
    assert_waits_for_room(fx, AgentLoopPhase::EvaluatingModelOutput, outstanding, at).await;
    assert!(
        of_kind(fx, AgentRunEffectKind::ToolCall).await.is_empty(),
        "{at}: no tool call is committed"
    );
    assert_eq!(
        loop_state(fx)
            .await
            .pending_turn()
            .map(|turn| turn.tool_calls.len()),
        Some(SIX.len()),
        "{at}: the model's turn of six still waits"
    );
}

/// Three memory writes out and a turn of six, under `limit`. The pass
/// succeeds and commits none of the turn. A fourth write commanded while it
/// waits is accepted and sent, so one write's result leaves the turn still
/// waiting (4 - 1 + 6 = 9). A second one makes room, and all six calls
/// commit; under the limit one of them goes out.
async fn waits_for_a_memory_write(limit: Option<u32>) {
    let fx = a_turn_that_does_not_fit(limit, None).await;
    assert_the_turn_waits(&fx, 3, "after the model's result").await;
    let before = revision(&fx).await;
    settle(&fx).await;
    assert_the_turn_waits(&fx, 3, "after a further settle").await;
    assert_eq!(
        revision(&fx).await,
        before,
        "a settle that leaves the turn waiting writes nothing"
    );

    apply(&fx, append_claim("append-3")).await;
    let fourth = of_kind(&fx, AgentRunEffectKind::ClaimAppendCall)
        .await
        .into_iter()
        .last()
        .expect("the fourth write is held");
    assert_eq!(
        fourth.status,
        AgentRunEffectStatus::Ready,
        "the fourth write was accepted while the turn waits"
    );
    assert!(sent(&fx, &fourth), "the fourth write went out");
    assert_the_turn_waits(&fx, 4, "with the fourth write out").await;

    let writes = memory_writes(&fx).await;
    answer(&fx, &writes[0]).await;
    assert_the_turn_waits(&fx, 3, "after one write's result").await;

    answer(&fx, &writes[1]).await;
    let calls = of_kind(&fx, AgentRunEffectKind::ToolCall).await;
    assert_eq!(
        calls.len(),
        SIX.len(),
        "with room for the turn, all six calls commit"
    );
    let state = loop_state(&fx).await;
    assert_eq!(state.phase(), AgentLoopPhase::AwaitingTools);
    assert_eq!(state.outstanding_effects().count(), CAP, "the cap is full");
    let ready = calls
        .iter()
        .filter(|call| call.status == AgentRunEffectStatus::Ready)
        .count();
    match limit {
        Some(1) => {
            assert_eq!(ready, 1, "under a limit of one, one call goes out");
            assert_eq!(state.calls_at_once(), 1);
            assert!(sent(&fx, &calls[0]), "the first call went out");
        }
        None => {
            assert_eq!(ready, SIX.len(), "with no limit, all six go out");
            assert!(calls.iter().all(|call| sent(&fx, call)));
        }
        other => panic!("no case for {other:?}"),
    }

    assert_completes(&fx).await;
}

/// A turn that doesn't fit beside the memory writes out waits for one to
/// settle, under a limit of one and under no limit.
#[tokio::test]
async fn a_turn_that_does_not_fit_waits_for_a_memory_write() {
    for limit in [Some(1), None] {
        Box::pin(waits_for_a_memory_write(limit)).await;
    }
}

// ---------------------------------------------------------------------------
// A model call waits for room
// ---------------------------------------------------------------------------

/// A transport that will not carry a top-up request, so a run stays parked
/// on one until a pass uses the fixture's own router.
struct HoldTopUps(Arc<dyn AgentExchangeTransport>);

impl AgentExchangeTransport for HoldTopUps {
    fn deliver<'a>(
        &'a self,
        envelope: &'a AgentExchangeEnvelope,
    ) -> AgentExchangeDeliveryFuture<'a> {
        if envelope.kind() == AgentExchangeKind::BudgetAllocation {
            return Box::pin(async {
                Err(AgentExchangeDeliveryError::new(
                    "held",
                    "the top-up request is held back",
                ))
            });
        }
        self.0.deliver(envelope)
    }
}

/// Eight memory writes out before a model call. The run reaches
/// `PreparingContext` with nothing of its own out through a top-up park: it
/// was given one model call, its first turn called one tool, and the tool's
/// result parked the next model call to ask its task for more. Eight writes
/// are commanded while the request is held back. The task grants it, and
/// the model call waits for room: the settle succeeds and commits none.
/// Once one write settles, the model call commits and goes out.
async fn model_call_waits_for_room(limit: Option<u32>) {
    let definition = task_definition()
        .with_budgets(AgentBudgetCeilings {
            max_model_calls: Some(4),
            max_concurrent_effects: limit,
            ..AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(AgentBudgetAllocation {
            model_calls: Some(1),
            ..AgentBudgetAllocation::unbounded()
        });
    let fx = memory_world(
        vec![calling(&["lookup"]), proposing("resolved")],
        definition,
        None,
    )
    .await;
    let holding = AgentExchangeRouter::new()
        .with_route(
            AgentEntityClass::Task,
            Arc::new(HoldTopUps(Arc::new(fx.task_transport.clone()))),
        )
        .with_route(AgentEntityClass::Run, Arc::new(fx.run_transport.clone()));

    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    answer_over(&fx, &holding, &model).await;
    let lookup = the_one(&fx, AgentRunEffectKind::ToolCall, 1).await;
    assert_eq!(lookup.status, AgentRunEffectStatus::Ready);
    answer_over(&fx, &holding, &lookup).await;
    let parked = loop_state(&fx).await;
    assert_eq!(
        (
            parked.turn(),
            parked.phase(),
            parked
                .pending_top_up()
                .map(|top_up| top_up.exhaustion.dimension)
        ),
        (
            2,
            AgentLoopPhase::PreparingContext,
            Some(AgentBudgetDimension::ModelCalls)
        ),
        "the next model call is parked on a top-up request"
    );
    assert_eq!(parked.outstanding_effects().count(), 0, "nothing is out");

    for at in 1..=CAP / 2 {
        for command in [
            promote(&format!("promote-{at}")),
            append_claim(&format!("append-{at}")),
        ] {
            apply_over(&fx, &holding, command)
                .await
                .expect("the write is accepted");
        }
    }
    let writes = memory_writes(&fx).await;
    assert_eq!(writes.len(), CAP);
    assert!(
        writes
            .iter()
            .all(|write| write.status == AgentRunEffectStatus::Ready && sent(&fx, write)),
        "the eight memory writes went out: {writes:?}"
    );
    let refused = apply_over(&fx, &holding, append_claim("append-past-the-cap"))
        .await
        .expect_err("a write past the cap is refused");
    assert_eq!(refused.code(), "effect-pending-overflow");

    // The task's grant reaches the run in this pass, and the model call
    // waits for room.
    settle(&fx).await;
    let granted = loop_state(&fx).await;
    assert!(
        granted.pending_top_up().is_none(),
        "the task granted the top-up"
    );
    assert_waits_for_room(
        &fx,
        AgentLoopPhase::PreparingContext,
        CAP,
        "with the cap full",
    )
    .await;
    assert!(
        of_kind(&fx, AgentRunEffectKind::ModelCall)
            .await
            .iter()
            .all(|call| call.turn == 1),
        "no model call of turn two is committed"
    );
    let before = revision(&fx).await;
    settle(&fx).await;
    assert_waits_for_room(
        &fx,
        AgentLoopPhase::PreparingContext,
        CAP,
        "after a further settle",
    )
    .await;
    assert_eq!(
        revision(&fx).await,
        before,
        "a settle that leaves the model call waiting writes nothing"
    );

    answer(&fx, &writes[0]).await;
    let next = the_one(&fx, AgentRunEffectKind::ModelCall, 2).await;
    assert_eq!(
        next.status,
        AgentRunEffectStatus::Ready,
        "with room, the model call commits and goes out"
    );
    assert!(sent(&fx, &next), "the model call reached the sink");
    assert_eq!(loop_state(&fx).await.phase(), AgentLoopPhase::AwaitingModel);

    assert_completes(&fx).await;
}

/// A model call with eight memory writes out waits for one of them, under a
/// limit of one and under no limit.
#[tokio::test]
async fn a_model_call_waits_for_room() {
    for limit in [Some(1), None] {
        Box::pin(model_call_waits_for_room(limit)).await;
    }
}

// ---------------------------------------------------------------------------
// Waiting for room is no resume
// ---------------------------------------------------------------------------

/// How many `run-resume` segments the sink holds.
fn resumes(sink: &InMemoryAgentSegmentSink) -> usize {
    sink.segments()
        .iter()
        .filter(|segment| matches!(segment.operation, AgentSegmentOperation::RunResume))
        .count()
}

/// The model's result finds the run on its wait for the model, and leaves
/// it waiting for room: it has not resumed, so no `run-resume` segment
/// closes. Nor does the write's result that commits the turn. By the time
/// the run completes, some `run-resume` has closed, so the sink is wired.
#[tokio::test]
async fn no_resume_segment_closes_while_a_turn_waits_for_room() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let before = resumes(&sink);
    let fx = a_turn_that_does_not_fit(None, Some(sink.clone())).await;
    assert_the_turn_waits(&fx, 3, "after the model's result").await;
    assert_eq!(
        resumes(&sink),
        before,
        "the model's result left the run waiting for room: {:?}",
        sink.operations()
    );

    let writes = memory_writes(&fx).await;
    answer(&fx, &writes[0]).await;
    assert_eq!(
        of_kind(&fx, AgentRunEffectKind::ToolCall).await.len(),
        SIX.len(),
        "the turn committed"
    );
    assert_eq!(loop_state(&fx).await.phase(), AgentLoopPhase::AwaitingTools);
    // This holds by the resume timer's rule, not by `has_resumed`: the
    // write's result finds the run at `EvaluatingModelOutput`, a phase that
    // is no wait, and no timer starts there.
    assert_eq!(
        resumes(&sink),
        before,
        "the run went on to wait for its calls: {:?}",
        sink.operations()
    );

    assert_completes(&fx).await;
    assert!(
        resumes(&sink) > before,
        "a resume closes once the run goes on from a wait: {:?}",
        sink.operations()
    );
}
