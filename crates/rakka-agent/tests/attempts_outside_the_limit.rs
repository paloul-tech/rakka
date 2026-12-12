//! Calls that are not the agent's own work, and the run's limit on attempts
//! (issue #257, part 2).
//!
//! A compensation, a workflow cancel, a memory promotion and a claim append
//! are not the agent's own work. Each still reserves its own `max_attempts`
//! when it is committed and settles them when it resolves, as every call
//! does, but none is refused, or left unsent, because the run's attempts are
//! spent. A call the agent makes for itself still is. A workflow cancel an
//! earlier build gave up on, and recorded `Unaffordable`, is sent by this
//! build's next pass while the run still chases its child.
//!
//! What those calls hold and use is not the agent's either. A call the agent
//! makes is checked against its own attempts, less those the uncounted calls
//! made and those they still hold; a refusal reports that figure; and what
//! the run reports it spent, to its task and to every reader, leaves them
//! out.
//!
//! Most tests run under a ceiling on attempts equal to what the run's own
//! calls have already taken, so it has none left. After each step a test
//! checks that the attempts the run holds reserved are those of the calls
//! still out, and what reached the sink; the one that leaks a reservation
//! on purpose checks the leak is still there instead.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    child_workflow_run_id, claim_append_operation_id, evaluation_operation_id,
    load_agent_task_state, promotion_operation_id, AgentBudgetCeilings, AgentBudgetDimension,
    AgentBudgetExhaustion, AgentCheckpoint, AgentCheckpointDecision, AgentCheckpointKind,
    AgentClaimAppendExecutor, AgentClaimAppendFinding, AgentClaimAppendProvenance,
    AgentClaimAppendRequest, AgentClaimObjectRequest, AgentCommunalClaimId, AgentCompensationRef,
    AgentContentDigest, AgentDispatchFuture, AgentEffectPolicies, AgentEffectResolution,
    AgentEffectSpec, AgentEscrowLedger, AgentLoopState, AgentMemoryPromotionRequest,
    AgentModelTurn, AgentModelUsage, AgentOperationId, AgentOperationKind, AgentPrivateMemoryKind,
    AgentReconciliationDecision, AgentRevisionNumber, AgentRunBudget, AgentRunEffect,
    AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEffectRequest, AgentRunEffectStatus,
    AgentRunEntityCommand, AgentRunEntityReply, AgentRunError, AgentRunMemory, AgentRunScope,
    AgentRunStatus, AgentRunTerminalReason, AgentRunWorkflowConfig, AgentSchemaPolicy,
    AgentTaskContent, AgentTaskDefinition, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    AgentWorkflowCancelDisposition, AgentWorkflowInvocationCell, AgentWorkflowInvocationRecord,
    AgentWorkflowInvocationStatus, AgentWorkflowStartExecutor, AgentWorkflowStartFinding,
    AgentWorkflowTerminalStatus, InMemoryAgentPrivateMemoryStore, InMemoryAgentRunEffectSink,
    InMemoryContextSnapshotStore, InMemorySessionMemoryStore, KnowledgeSpaceId, MemorySequence,
    SessionMemoryPromotionExecutor, TenantId, AGENT_GOAL_EVALUATION_DEFAULT_MAX_ATTEMPTS,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{
    AgentEphemeralCredential, AgentTimestampMillis, HumanCheckpointId, PrincipalRef,
};
use rakka_persistence::DurableStateStore;
use serde_json::json;

mod common;

use common::*;

/// The call a test reports unknown.
const CHARGE: &str = "charge-card";
/// The compensation an operator schedules for an unknown [`CHARGE`].
const COMPENSATION: &str = "refund-charge";
/// The communal space a claim is appended to.
const SPACE: &str = "space-alpha";

fn usage() -> AgentModelUsage {
    AgentModelUsage {
        input_tokens: 8,
        output_tokens: 4,
        cost_micros: 2,
        ..Default::default()
    }
}

/// A model turn that neither calls a tool nor proposes, so the run goes on
/// to its next model call.
fn thinking_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Still thinking.")
        .with_usage(usage())
}

fn content() -> AgentTaskContent {
    AgentTaskContent::inline(json!({ "done": true })).expect("the result is inline-bounded")
}

/// The fixture task, under a ceiling of `attempts` effect attempts and no
/// other.
fn ceiling(attempts: u32) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_effect_attempts: Some(attempts),
        ..AgentBudgetCeilings::unbounded()
    })
}

// ---------------------------------------------------------------------------
// Reading and driving the run.
// ---------------------------------------------------------------------------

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

/// The run's stored revision.
async fn revision(fx: &Fixture) -> rakka_persistence::Revision {
    fx.runs
        .load(&run_scope().persistence_id())
        .await
        .expect("the run record loads")
        .expect("the run record exists")
        .revision
}

async fn apply(
    fx: &Fixture,
    command: AgentRunEntityCommand,
) -> Result<AgentRunEntityReply, AgentRunError> {
    let mut run = fx.run();
    run.recover(fx.now()).await?;
    run.apply(command, &fx.router, fx.now()).await
}

/// Applies `command`, which must be applied rather than answered again.
async fn applied(fx: &Fixture, command: AgentRunEntityCommand) {
    let reply = apply(fx, command).await.expect("the command applies");
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "{reply:?}"
    );
}

/// Runs the run's settle pass from durable state.
async fn settle(fx: &Fixture) {
    let mut run = fx.run();
    let now = fx.now();
    run.recover(now).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, now)
        .await
        .expect("the run settles");
}

/// Answers the model call the run has out, and nothing else.
async fn answer_the_model_call(fx: &Fixture) {
    settle(fx).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let answered = fx
        .dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");
    assert_eq!(answered, 1, "only the model call was answered");
    settle(fx).await;
}

/// The run's latest call of `kind`.
async fn the_call(fx: &Fixture, kind: AgentRunEffectKind) -> AgentRunEffect {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .rev()
        .find(|effect| effect.kind() == kind)
        .cloned()
        .unwrap_or_else(|| panic!("the run holds a {kind:?}"))
}

/// The run's call `effect`, read again.
async fn read_again(fx: &Fixture, effect: &AgentRunEffect) -> AgentRunEffect {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .find(|held| held.effect_id == effect.effect_id)
        .cloned()
        .expect("the run still holds the call")
}

/// Every ticket the run has handed to the sink.
fn sent(fx: &Fixture) -> Vec<String> {
    fx.effects
        .dispatched(&run_scope())
        .into_iter()
        .map(|ticket| ticket.effect_id.as_str().to_string())
        .collect()
}

/// Whether `effect`'s current generation reached the sink.
fn reached_the_sink(fx: &Fixture, effect: &AgentRunEffect) -> bool {
    sent(fx).contains(&effect.dispatch_ticket_id().as_str().to_string())
}

/// Records `outcome` as the next attempt of `effect`.
async fn record(fx: &Fixture, effect: &AgentRunEffect, outcome: AgentRunEffectOutcome) {
    record_at(fx, effect, effect.attempts.saturating_add(1), outcome).await;
}

/// Records `outcome` as attempt `attempt` of `effect`: the call has made
/// that many attempts.
async fn record_at(
    fx: &Fixture,
    effect: &AgentRunEffect,
    attempt: u32,
    outcome: AgentRunEffectOutcome,
) {
    applied(
        fx,
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&run_scope())
                .expect("the result operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt,
            fence: 0,
            outcome: Box::new(outcome),
        },
    )
    .await;
}

/// What the dispatcher answers for `effect`.
async fn answer_for(fx: &Fixture, effect: &AgentRunEffect) -> AgentRunEffectOutcome {
    let scope = run_scope();
    match &effect.request {
        AgentRunEffectRequest::MemoryPromotion { promotion } => {
            fx.dispatcher
                .promotion_outcome(&scope, effect, promotion, fx.now())
                .await
        }
        AgentRunEffectRequest::ClaimAppend { append, provenance } => {
            fx.dispatcher
                .claim_append_outcome(&scope, effect, append, provenance, fx.now())
                .await
        }
        _ => fx.dispatcher.answer(effect).await,
    }
}

/// Lands what the dispatcher answers for `effect`, and nothing else.
async fn land(fx: &Fixture, effect: &AgentRunEffect) {
    let outcome = answer_for(fx, effect).await;
    record(fx, effect, outcome).await;
}

/// Lands what the dispatcher answers for `effect` on its attempt `attempt`,
/// and nothing else.
async fn land_at(fx: &Fixture, effect: &AgentRunEffect, attempt: u32) {
    let outcome = answer_for(fx, effect).await;
    record_at(fx, effect, attempt, outcome).await;
}

/// Reports `effect`'s attempt as having an outcome nobody can establish.
async fn report_unknown(fx: &Fixture, effect: &AgentRunEffect) {
    record(
        fx,
        effect,
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await;
}

/// The attempts the run holds reserved are those of the calls it still waits
/// on: a call that has an outcome, or was cancelled before it was sent, holds
/// none.
async fn assert_only_what_is_out_is_reserved(fx: &Fixture, at: &str) {
    let state = loop_state(fx).await;
    let out: u64 = state
        .outstanding_effects()
        .map(|effect| u64::from(effect.max_attempts))
        .sum();
    assert_eq!(
        state.budget().reserved_attempts(),
        out,
        "{at}: the attempts reserved are those of the calls still out: {:?}",
        state
            .effects()
            .iter()
            .map(|effect| (effect.kind(), effect.status, effect.max_attempts))
            .collect::<Vec<_>>()
    );
}

/// The attempts the run's ledger has counted made, as the record stores
/// them: the agent's own and those of its uncounted calls together.
fn stored_attempts_made(budget: &AgentRunBudget) -> u64 {
    serde_json::to_value(budget).expect("the budget serializes")["consumed"]["effect_attempts"]
        .as_u64()
        .expect("the record stores the attempts made")
}

/// The task's escrow, read from its durable state.
async fn escrow(fx: &Fixture) -> AgentEscrowLedger {
    load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .expect("the task exists")
        .task()
        .expect("the task is created")
        .escrow
        .clone()
}

/// Asserts the run's own calls have taken every attempt its ceiling allows.
async fn assert_spent(fx: &Fixture, ceiling: u64) {
    let state = loop_state(fx).await;
    let budget = state.budget();
    assert_eq!(
        budget.consumption().effect_attempts + budget.reserved_attempts(),
        ceiling,
        "the run's own calls have taken all {ceiling} attempts: {budget:?}"
    );
    assert_only_what_is_out_is_reserved(fx, "spent").await;
}

fn operator() -> PrincipalRef {
    PrincipalRef {
        principal_type: "user".to_string(),
        principal_id: "operator".to_string(),
        display_name: None,
    }
}

fn decision_key(discriminator: &str) -> AgentOperationId {
    AgentOperationId::for_agent(
        AgentOperationKind::CheckpointResolution,
        &agent_scope(),
        discriminator,
    )
    .expect("the decision key derives")
}

async fn decide(
    fx: &Fixture,
    checkpoint_id: &HumanCheckpointId,
    key: &str,
    decision: AgentReconciliationDecision,
) -> Result<AgentRunEntityReply, AgentRunError> {
    apply(
        fx,
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: decision_key(key),
            checkpoint_id: checkpoint_id.clone(),
            resolver: operator(),
            decision: Box::new(AgentCheckpointDecision::Reconciliation(decision)),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    )
    .await
}

/// The one reconciliation park the run holds.
async fn the_park(fx: &Fixture) -> AgentCheckpoint {
    let parks: Vec<AgentCheckpoint> = loop_state(fx)
        .await
        .open_checkpoints()
        .iter()
        .filter(|checkpoint| {
            checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
        })
        .cloned()
        .collect();
    assert_eq!(parks.len(), 1, "one park is held: {parks:?}");
    parks.into_iter().next().expect("one park")
}

// ---------------------------------------------------------------------------
// A run that has spent its attempts on model calls, with memory and the
// communal claim store wired.
// ---------------------------------------------------------------------------

/// The memory stores a promotion reads from and writes to.
struct Stores {
    session: Arc<InMemorySessionMemoryStore>,
    snapshots: Arc<InMemoryContextSnapshotStore>,
    private: Arc<InMemoryAgentPrivateMemoryStore>,
}

/// A claim store that records every append it was asked to make.
struct RecordingClaims {
    seen: Mutex<Vec<AgentClaimAppendRequest>>,
}

impl RecordingClaims {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            seen: Mutex::new(Vec::new()),
        })
    }

    fn appended(&self) -> usize {
        self.seen
            .lock()
            .expect("the claim log is not poisoned")
            .len()
    }
}

impl AgentClaimAppendExecutor for RecordingClaims {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        append: &'a AgentClaimAppendRequest,
        _provenance: &'a AgentClaimAppendProvenance,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentClaimAppendFinding> {
        let mut seen = self.seen.lock().expect("the claim log is not poisoned");
        seen.push(append.clone());
        let claim = AgentCommunalClaimId::new(format!("claim-{}", seen.len()))
            .expect("the claim id is valid");
        Box::pin(async move { Ok(AgentClaimAppendFinding::Appended { claim }) })
    }
}

/// A world with memory and the communal claim store wired, whose model
/// answers each turn as `adapter` scripts it, under `policies`. Its agent
/// exists; no task does yet.
async fn memory_fixture(
    adapter: DeterministicModelAdapter,
    policies: AgentEffectPolicies,
) -> (Fixture, Stores, Arc<RecordingClaims>) {
    let stores = Stores {
        session: Arc::new(InMemorySessionMemoryStore::new()),
        snapshots: Arc::new(InMemoryContextSnapshotStore::new()),
        private: Arc::new(InMemoryAgentPrivateMemoryStore::new()),
    };
    let claims = RecordingClaims::new();
    let dispatcher = ScriptedDispatcher::with_adapter(adapter)
        .with_memory_promotion_executor(Arc::new(SessionMemoryPromotionExecutor::new(
            stores.session.clone(),
            stores.private.clone(),
        )))
        .with_claim_append_executor(claims.clone());
    let fx = Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
    .with_memory(
        AgentRunMemory::new(stores.session.clone(), stores.snapshots.clone())
            .with_private_store(stores.private.clone()),
    );
    fx.instantiate_agent().await;
    (fx, stores, claims)
}

/// A run in [`memory_fixture`]'s world, of a task under `definition`. Its
/// first model call is committed and not yet answered.
async fn memory_world(
    adapter: DeterministicModelAdapter,
    policies: AgentEffectPolicies,
    definition: AgentTaskDefinition,
) -> (Fixture, Stores, Arc<RecordingClaims>) {
    let (fx, stores, claims) = memory_fixture(adapter, policies).await;
    fx.create_task_with(definition).await;
    (fx, stores, claims)
}

/// A model that thinks on its first two turns and never proposes.
fn thinking_twice() -> DeterministicModelAdapter {
    DeterministicModelAdapter::new()
        .with_turn_for(1, thinking_turn())
        .with_turn_for(2, thinking_turn())
}

/// A run whose model calls have taken all its attempts. Each of its two
/// turns is one model call of one attempt: the first has made its attempt,
/// and the second, still out, holds its one. Under a ceiling of two, nothing
/// is left.
async fn spent_on_model_calls() -> (Fixture, Stores, Arc<RecordingClaims>) {
    let (fx, stores, claims) =
        memory_world(thinking_twice(), AgentEffectPolicies::default(), ceiling(2)).await;
    answer_the_model_call(&fx).await;

    let state = loop_state(&fx).await;
    assert_eq!(state.turn(), 2, "the second model call is out");
    assert_eq!(state.budget().consumption().effect_attempts, 1);
    assert_spent(&fx, 2).await;
    (fx, stores, claims)
}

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
            requested_by: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "memory-curator".to_string(),
                display_name: None,
            },
            roles: None,
        }),
    }
}

fn append_claim(discriminator: &str) -> AgentRunEntityCommand {
    AgentRunEntityCommand::AppendClaim {
        operation_id: claim_append_operation_id(&run_scope(), discriminator)
            .expect("the operation id derives"),
        append: Box::new(AgentClaimAppendRequest {
            space: KnowledgeSpaceId::new(SPACE).expect("the space id is valid"),
            subject: "finding".to_string(),
            predicate: "links".to_string(),
            object: AgentClaimObjectRequest::Value(
                AgentTaskContent::inline(json!({ "note": "observed" }))
                    .expect("the object is inline-bounded"),
            ),
            confidence_bps: 5_000,
            classification: rakka_agent::MemoryClassification::Unclassified,
            evidence: Vec::new(),
            requested_by: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "researcher".to_string(),
                display_name: None,
            },
        }),
    }
}

/// Commits `command`'s call on a run with no attempts left: it is sent, and
/// it reserves its own `max_attempts` beside what the run already holds.
/// Returns the call.
async fn sent_past_the_ceiling(
    fx: &Fixture,
    command: AgentRunEntityCommand,
    kind: AgentRunEffectKind,
) -> AgentRunEffect {
    let before = loop_state(fx).await.budget().reserved_attempts();
    let sent_before = sent(fx).len();

    applied(fx, command).await;
    settle(fx).await;

    let call = the_call(fx, kind).await;
    assert_eq!(call.status, AgentRunEffectStatus::Ready, "{kind:?} is out");
    assert!(reached_the_sink(fx, &call), "{kind:?} reached the sink");
    assert_eq!(sent(fx).len(), sent_before + 1, "{kind:?} alone was sent");
    assert_eq!(
        loop_state(fx).await.budget().reserved_attempts(),
        before + u64::from(call.max_attempts),
        "{kind:?} reserved its own attempts"
    );
    assert_only_what_is_out_is_reserved(fx, "with the call out").await;
    call
}

/// A memory promotion on a run with no attempts left. It used to be refused
/// `run-memory-promotion-unaffordable`, so an agent that had used its
/// attempts kept no memories of the run.
#[tokio::test]
async fn a_memory_promotion_is_sent_when_the_attempts_are_spent() {
    let (fx, stores, _claims) = spent_on_model_calls().await;

    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;

    land(&fx, &promotion).await;
    assert_eq!(
        read_again(&fx, &promotion).await.status,
        AgentRunEffectStatus::Succeeded
    );
    assert_eq!(stores.private.len(&agent_scope()), 1, "the memory is kept");
    assert_only_what_is_out_is_reserved(&fx, "once the promotion landed").await;
}

/// A claim append on a run with no attempts left. It used to be refused
/// `run-claim-append-unaffordable`.
#[tokio::test]
async fn a_claim_append_is_sent_when_the_attempts_are_spent() {
    let (fx, _stores, claims) = spent_on_model_calls().await;

    let append = sent_past_the_ceiling(
        &fx,
        append_claim("append-1"),
        AgentRunEffectKind::ClaimAppendCall,
    )
    .await;

    land(&fx, &append).await;
    assert_eq!(
        read_again(&fx, &append).await.status,
        AgentRunEffectStatus::Succeeded
    );
    assert_eq!(claims.appended(), 1, "the claim is appended");
    assert_only_what_is_out_is_reserved(&fx, "once the append landed").await;
}

/// "Not executed", on a run with no attempts left, sends an unknown
/// promotion again under its next generation. It used to be refused
/// `run-redispatch-unaffordable`, and the promotion stayed parked.
#[tokio::test]
async fn a_promotion_is_sent_again_after_not_executed_when_the_attempts_are_spent() {
    let (fx, _stores, _claims) = spent_on_model_calls().await;
    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;
    report_unknown(&fx, &promotion).await;
    let parked = read_again(&fx, &promotion).await;
    assert_eq!(parked.status, AgentRunEffectStatus::Indeterminate);
    assert_only_what_is_out_is_reserved(&fx, "with the promotion parked").await;
    let sent_before = sent(&fx).len();

    applied(
        &fx,
        AgentRunEntityCommand::ResolveIndeterminateEffect {
            operation_id: decision_key("not-executed"),
            effect_id: parked.effect_id.clone(),
            generation: parked.generation,
            resolution: Box::new(AgentEffectResolution::ConfirmedNotExecuted),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    )
    .await;

    let resent = read_again(&fx, &parked).await;
    assert_eq!(resent.generation, parked.generation.next());
    assert!(
        matches!(
            resent.status,
            AgentRunEffectStatus::Pending | AgentRunEffectStatus::Ready
        ),
        "the next generation begins: {:?}",
        resent.status
    );
    assert_only_what_is_out_is_reserved(&fx, "with the next generation begun").await;

    settle(&fx).await;
    let resent = read_again(&fx, &parked).await;
    assert_eq!(resent.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(&fx, &resent),
        "the next generation reached the sink"
    );
    assert_eq!(sent(&fx).len(), sent_before + 1, "under its own ticket");
    assert_only_what_is_out_is_reserved(&fx, "with the next generation out").await;
}

// ---------------------------------------------------------------------------
// What the agent's own calls are checked against, with uncounted calls out.
// ---------------------------------------------------------------------------

/// The exhaustion the model turn the run could not afford reports.
///
/// The turn parks the run on a request for more attempts; the task, which
/// escrowed its whole ceiling to the run, grants nothing, and the run ends
/// out of budget with the exhaustion the park carried.
async fn the_refused_turn(fx: &Fixture) -> AgentBudgetExhaustion {
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed, "{run:?}");
    let Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) = run.terminal_reason else {
        panic!("the run ran out of budget: {:?}", run.terminal_reason);
    };
    exhaustion
}

/// The model call of `turn`, if the run holds one.
async fn model_call_of_turn(fx: &Fixture, turn: u64) -> Option<AgentRunEffect> {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::ModelCall && effect.turn == turn)
        .cloned()
}

/// Lands the model call the run has out, alone: the run's other calls stay
/// out. Returns the call.
async fn land_the_model_call(fx: &Fixture) -> AgentRunEffect {
    settle(fx).await;
    let model_call = the_call(fx, AgentRunEffectKind::ModelCall).await;
    assert_eq!(model_call.status, AgentRunEffectStatus::Ready);
    land(fx, &model_call).await;
    settle(fx).await;
    model_call
}

/// The next model turn of a run with no attempts left is still refused, with
/// a memory promotion out: the promotion's attempts are not the agent's, so
/// they neither make room for the turn nor show in what its refusal reports.
#[tokio::test]
async fn the_next_turn_is_still_refused_for_the_agents_own_attempts() {
    let (fx, _stores, _claims) = spent_on_model_calls().await;
    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;
    let sent_before = sent(&fx);

    let model_call = land_the_model_call(&fx).await;
    assert_eq!(model_call.turn, 2);

    let exhaustion = the_refused_turn(&fx).await;
    assert_eq!(
        exhaustion,
        AgentBudgetExhaustion::new(AgentBudgetDimension::EffectAttempts, 2, 2),
        "the refusal reports the two attempts the agent made, not the promotion's"
    );
    assert_eq!(model_call_of_turn(&fx, 3).await, None);
    assert_eq!(sent(&fx), sent_before, "nothing more was sent");
    let promotion = read_again(&fx, &promotion).await;
    assert_eq!(promotion.status, AgentRunEffectStatus::Ready);
    assert_only_what_is_out_is_reserved(&fx, "after the refused turn").await;
}

/// The policies of a world whose memory promotion holds three attempts.
fn promotions_of_three() -> AgentEffectPolicies {
    AgentEffectPolicies::new()
        .with_memory_promotion_spec(AgentEffectSpec::idempotent(3).expect("the spec is valid"))
        .expect("the promotion spec is valid")
}

/// A model turn that fits in what the agent has left is committed beside a
/// memory promotion still out. The promotion holds three attempts, so the
/// raw totals (one made, three held) would refuse the turn's one under a
/// ceiling of two.
#[tokio::test]
async fn a_turn_fits_beside_uncounted_calls_still_out() {
    let (fx, _stores, _claims) =
        memory_world(thinking_twice(), promotions_of_three(), ceiling(2)).await;
    settle(&fx).await;
    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;
    assert_eq!(promotion.max_attempts, 3);
    let sent_before = sent(&fx).len();

    let first = land_the_model_call(&fx).await;
    assert_eq!(first.turn, 1);

    let state = loop_state(&fx).await;
    assert_eq!(state.turn(), 2);
    assert_eq!(state.budget().consumption().effect_attempts, 1);
    let second = model_call_of_turn(&fx, 2)
        .await
        .expect("the second turn's model call is committed");
    assert_eq!(second.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(&fx, &second),
        "the second model call reached the sink"
    );
    assert_eq!(sent(&fx).len(), sent_before + 1);
    assert_eq!(
        read_again(&fx, &promotion).await.status,
        AgentRunEffectStatus::Ready,
        "the promotion is still out"
    );
    assert_eq!(state.budget().reserved_attempts(), 1 + 3);
    assert_only_what_is_out_is_reserved(&fx, "with the second turn out").await;
}

/// A turn's tool call that fits in what the agent has left is committed
/// beside a memory promotion still out, as a model turn is. The model call
/// made one attempt and the call holds one, under a ceiling of two; the
/// promotion's three would refuse it.
#[tokio::test]
async fn a_tool_turn_fits_beside_uncounted_calls_still_out() {
    let calling = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Let me charge the card.")
        .with_usage(usage())
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("the call id is valid"),
                AgentToolId::new(CHARGE).expect("the tool id is valid"),
                json!({ "order": 7 }),
            )
            .expect("the tool call is bounded"),
        );
    let policies = promotions_of_three()
        .with_tool_spec(
            AgentToolId::new(CHARGE).expect("the tool id is valid"),
            AgentEffectSpec::non_idempotent(),
        )
        .expect("the tool spec is valid");
    let (fx, _stores, _claims) = memory_world(
        DeterministicModelAdapter::new().with_turn_for(1, calling),
        policies,
        ceiling(2),
    )
    .await;
    settle(&fx).await;
    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;
    let sent_before = sent(&fx).len();

    land_the_model_call(&fx).await;

    let charge = the_call(&fx, AgentRunEffectKind::ToolCall).await;
    assert_eq!(charge.max_attempts, 1);
    assert_eq!(charge.status, AgentRunEffectStatus::Ready);
    assert!(reached_the_sink(&fx, &charge), "the call reached the sink");
    assert_eq!(sent(&fx).len(), sent_before + 1);
    assert_eq!(
        read_again(&fx, &promotion).await.status,
        AgentRunEffectStatus::Ready,
        "the promotion is still out"
    );
    let state = loop_state(&fx).await;
    assert_eq!(state.budget().consumption().effect_attempts, 1);
    assert_eq!(state.budget().reserved_attempts(), 1 + 3);
    assert_only_what_is_out_is_reserved(&fx, "with the call out").await;
}

/// A goal evaluation still counts against the run's attempts, and one that
/// fits in what the agent has left is committed beside a memory promotion
/// still out. The model call holds one attempt and the evaluation its
/// default two, under a ceiling of three; the promotion's three would refuse
/// it.
#[tokio::test]
async fn a_goal_evaluation_fits_beside_uncounted_calls_still_out() {
    let (fx, _stores, _claims) = memory_fixture(thinking_twice(), promotions_of_three()).await;
    fx.apply_task_command(goal_task_creation_command(
        ceiling(1 + AGENT_GOAL_EVALUATION_DEFAULT_MAX_ATTEMPTS),
        goal_spec_draft(goal_spec_with_evaluator(), true),
    ))
    .await
    .expect("the goal task creates");
    settle(&fx).await;
    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;
    let sent_before = sent(&fx).len();

    applied(
        &fx,
        AgentRunEntityCommand::EvaluateGoal {
            operation_id: evaluation_operation_id(&run_scope(), "evaluate-1")
                .expect("the operation id derives"),
            evaluation: Box::new(goal_evaluation_request(AgentRevisionNumber::INITIAL)),
        },
    )
    .await;
    settle(&fx).await;

    let evaluation = the_call(&fx, AgentRunEffectKind::GoalEvaluationCall).await;
    assert_eq!(
        evaluation.max_attempts,
        AGENT_GOAL_EVALUATION_DEFAULT_MAX_ATTEMPTS
    );
    assert_eq!(evaluation.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(&fx, &evaluation),
        "the evaluation reached the sink"
    );
    assert_eq!(sent(&fx).len(), sent_before + 1);
    assert_eq!(
        read_again(&fx, &promotion).await.status,
        AgentRunEffectStatus::Ready,
        "the promotion is still out"
    );
    let state = loop_state(&fx).await;
    assert_eq!(
        state.budget().reserved_attempts(),
        1 + 3 + u64::from(AGENT_GOAL_EVALUATION_DEFAULT_MAX_ATTEMPTS)
    );
    assert_only_what_is_out_is_reserved(&fx, "with the evaluation out").await;
}

/// A memory promotion that made three attempts settles into the counter of
/// attempts uncounted calls used, and into the stored total beside it; the
/// agent's own figure does not move.
#[tokio::test]
async fn a_settled_promotion_adds_to_the_counter_only() {
    let (fx, stores, _claims) = spent_on_model_calls().await;
    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;
    let before = *loop_state(&fx).await.budget();

    land_at(&fx, &promotion, 3).await;

    let landed = read_again(&fx, &promotion).await;
    assert_eq!(landed.status, AgentRunEffectStatus::Succeeded);
    assert_eq!(landed.attempts, 3);
    assert_eq!(stores.private.len(&agent_scope()), 1, "the memory is kept");
    let after = *loop_state(&fx).await.budget();
    assert_eq!(
        after.reserved_attempts(),
        before.reserved_attempts() - u64::from(promotion.max_attempts)
    );
    assert_eq!(
        stored_attempts_made(&after),
        stored_attempts_made(&before) + 3
    );
    assert_eq!(after.uncounted_attempts(), before.uncounted_attempts() + 3);
    assert_eq!(
        after.consumption().effect_attempts,
        before.consumption().effect_attempts,
        "the agent's own attempts do not move"
    );
    assert_only_what_is_out_is_reserved(&fx, "once the promotion landed").await;
}

/// A reservation an earlier build leaked belongs to no call still out, so
/// the run's uncounted calls do not take it off: it stays counted against
/// the agent. The world is the one where the next turn fits beside a
/// promotion out, less the two leaked attempts.
#[tokio::test]
async fn a_leaked_reservation_stays_counted() {
    let (fx, _stores, _claims) =
        memory_world(thinking_twice(), promotions_of_three(), ceiling(2)).await;
    settle(&fx).await;
    let promotion = sent_past_the_ceiling(
        &fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;

    rewrite_run(&fx, |run| {
        let reserved = &mut run["loop_state"]["budget"]["reserved_attempts"];
        let leaked = reserved.as_u64().expect("the reservation is a count") + 2;
        *reserved = json!(leaked);
    })
    .await;
    let state = loop_state(&fx).await;
    let out: u64 = state
        .outstanding_effects()
        .map(|effect| u64::from(effect.max_attempts))
        .sum();
    assert_eq!(
        state.budget().reserved_attempts(),
        out + 2,
        "two attempts are reserved by no call"
    );
    let sent_before = sent(&fx);

    let first = land_the_model_call(&fx).await;
    assert_eq!(first.turn, 1);

    let exhaustion = the_refused_turn(&fx).await;
    assert_eq!(
        exhaustion,
        AgentBudgetExhaustion::new(AgentBudgetDimension::EffectAttempts, 2, 1 + 2),
        "the one attempt the agent made and the two leaked"
    );
    assert_eq!(model_call_of_turn(&fx, 2).await, None);
    assert_eq!(sent(&fx), sent_before, "nothing more was sent");
    assert_eq!(
        read_again(&fx, &promotion).await.status,
        AgentRunEffectStatus::Ready
    );
    let state = loop_state(&fx).await;
    let out: u64 = state
        .outstanding_effects()
        .map(|effect| u64::from(effect.max_attempts))
        .sum();
    assert_eq!(state.budget().reserved_attempts(), out + 2);
}

/// Rewrites the stored run record through `edit`, as JSON, the way a record
/// an earlier build wrote reads.
async fn rewrite_run(
    fx: &Fixture,
    edit: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
) {
    let id = run_scope().persistence_id();
    let record = fx
        .runs
        .load(&id)
        .await
        .expect("the run record loads")
        .expect("the run record exists");
    let mut value = serde_json::to_value(&record.state).expect("the run state serializes");
    edit(value["run"].as_object_mut().expect("the run is an object"));
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.runs
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
}

// ---------------------------------------------------------------------------
// What a run that ends reports.
// ---------------------------------------------------------------------------

/// A model that thinks on its first turn and proposes on its second.
fn thinking_then_proposing() -> DeterministicModelAdapter {
    DeterministicModelAdapter::new()
        .with_turn_for(1, thinking_turn())
        .with_turn_for(2, proposing_turn())
}

/// A run under `definition` that sends a memory promotion while its first
/// model call is out, lands it on its third attempt, and then completes.
/// Returns the promotion.
async fn completed_after_a_promotion(definition: AgentTaskDefinition) -> (Fixture, AgentRunEffect) {
    let (fx, stores, _claims) = memory_world(
        thinking_then_proposing(),
        AgentEffectPolicies::default(),
        definition,
    )
    .await;
    settle(&fx).await;
    let promotion = send_a_promotion(&fx, promote("promote-1")).await;
    land_at(&fx, &promotion, 3).await;
    assert_eq!(
        read_again(&fx, &promotion).await.status,
        AgentRunEffectStatus::Succeeded
    );
    assert_eq!(stores.private.len(&agent_scope()), 1, "the memory is kept");
    assert_only_what_is_out_is_reserved(&fx, "once the promotion landed").await;

    fx.pump().await.expect("the run completes");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Completed);
    assert_eq!(run.budget.uncounted_attempts(), 3);
    assert_eq!(
        run.budget.consumption().effect_attempts,
        2,
        "the run's own attempts are its two model calls'"
    );
    assert_eq!(
        sent(&fx).len(),
        3,
        "two model calls and the promotion were sent"
    );
    assert_only_what_is_out_is_reserved(&fx, "after the end").await;
    (fx, promotion)
}

/// Commits a memory promotion and sends it. Returns it.
async fn send_a_promotion(fx: &Fixture, command: AgentRunEntityCommand) -> AgentRunEffect {
    let sent_before = sent(fx).len();
    applied(fx, command).await;
    settle(fx).await;
    let promotion = the_call(fx, AgentRunEffectKind::MemoryPromotionCall).await;
    assert_eq!(promotion.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(fx, &promotion),
        "the promotion reached the sink"
    );
    assert_eq!(sent(fx).len(), sent_before + 1);
    assert_only_what_is_out_is_reserved(fx, "with the promotion out").await;
    promotion
}

/// The settlement a run that ends sends its task carries the agent's own
/// attempts only, and the task's escrow gives back the rest of what it
/// escrowed.
#[tokio::test]
async fn the_settlement_carries_the_agents_own_attempts() {
    let (fx, _promotion) = completed_after_a_promotion(ceiling(10)).await;

    let escrow = escrow(&fx).await;
    assert_eq!(
        escrow.consumed().effect_attempts,
        2,
        "the task is charged the two model calls' attempts, not the promotion's three"
    );
    assert_eq!(
        escrow.available(AgentBudgetDimension::EffectAttempts),
        Some(10 - 2)
    );
}

/// A run with no limit on attempts reports the same way: its settlement
/// leaves the uncounted calls' attempts out, and nothing was refused.
#[tokio::test]
async fn a_run_with_no_attempts_limit_still_leaves_uncounted_attempts_out() {
    let (fx, _promotion) = completed_after_a_promotion(
        task_definition().with_budgets(AgentBudgetCeilings::unbounded()),
    )
    .await;

    let escrow = escrow(&fx).await;
    assert_eq!(escrow.consumed().effect_attempts, 2);
    assert_eq!(escrow.available(AgentBudgetDimension::EffectAttempts), None);
}

/// A memory promotion's result that lands on an ended run, inside the
/// post-terminal window, changes neither what the run reports it spent nor
/// what its task was charged. Only the counter of attempts uncounted calls
/// used moves.
#[tokio::test]
async fn a_late_promotion_result_on_an_ended_run_changes_nothing_reported() {
    let (fx, _stores, _claims) = memory_world(
        thinking_then_proposing(),
        AgentEffectPolicies::default(),
        ceiling(10),
    )
    .await;
    fx.pump().await.expect("the run completes");
    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Completed
    );
    let promotion = send_a_promotion(&fx, promote("promote-late")).await;
    let before = (
        *loop_state(&fx).await.budget(),
        *escrow(&fx).await.consumed(),
    );
    assert_eq!(before.0.consumption().effect_attempts, 2);
    assert_eq!(
        before.1.effect_attempts, 2,
        "the run's settlement reached its task before the late result: the two model calls"
    );

    land_at(&fx, &promotion, 2).await;

    assert_eq!(
        read_again(&fx, &promotion).await.status,
        AgentRunEffectStatus::Succeeded
    );
    let after = (
        *loop_state(&fx).await.budget(),
        *escrow(&fx).await.consumed(),
    );
    assert_eq!(after.0.consumption(), before.0.consumption());
    assert_eq!(after.1, before.1, "the task was charged nothing more");
    assert_eq!(
        after.0.uncounted_attempts(),
        before.0.uncounted_attempts() + 2
    );
    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Completed
    );
    assert_only_what_is_out_is_reserved(&fx, "once the late promotion landed").await;
}

// ---------------------------------------------------------------------------
// A run that has spent its attempts on a model call and a tool call whose
// outcome is unknown.
// ---------------------------------------------------------------------------

/// A run whose one turn calls [`CHARGE`] under a ceiling of `attempts`, and
/// whose call is reported unknown: the model call and the call have made one
/// attempt each, and the run is parked on the call. Its memory is wired, so
/// it can promote. Returns the call.
async fn an_unknown_call(attempts: u32) -> (Fixture, AgentRunEffect) {
    let turn = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Let me charge the card.")
        .with_usage(usage())
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("the call id is valid"),
                AgentToolId::new(CHARGE).expect("the tool id is valid"),
                json!({ "order": 7 }),
            )
            .expect("the tool call is bounded"),
        );
    let policies = AgentEffectPolicies::new()
        .with_compensation_spec(AgentEffectSpec::non_idempotent())
        .expect("the compensation spec is valid")
        .with_tool_spec(
            AgentToolId::new(CHARGE).expect("the tool id is valid"),
            AgentEffectSpec::non_idempotent(),
        )
        .expect("the tool spec is valid");
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let private = Arc::new(InMemoryAgentPrivateMemoryStore::new());
    let dispatcher =
        ScriptedDispatcher::with_adapter(DeterministicModelAdapter::new().with_turn_for(1, turn))
            .with_tool_result(CHARGE, content())
            .with_compensation_result(COMPENSATION, content())
            .with_memory_promotion_executor(Arc::new(SessionMemoryPromotionExecutor::new(
                session.clone(),
                private.clone(),
            )));
    let fx = Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
    .with_memory(
        AgentRunMemory::new(session, Arc::new(InMemoryContextSnapshotStore::new()))
            .with_private_store(private),
    );
    fx.instantiate_agent().await;
    fx.create_task_with(ceiling(attempts)).await;
    answer_the_model_call(&fx).await;
    let charge = the_call(&fx, AgentRunEffectKind::ToolCall).await;
    assert!(reached_the_sink(&fx, &charge), "the call was sent");
    report_unknown(&fx, &charge).await;

    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::WaitingForReconciliation,
        "the run is parked on the call"
    );
    (fx, charge)
}

/// [`an_unknown_call`] under a ceiling of two attempts: it has none left.
async fn spent_on_an_unknown_call() -> (Fixture, AgentRunEffect) {
    let (fx, charge) = an_unknown_call(2).await;
    assert_spent(&fx, 2).await;
    (fx, charge)
}

/// A compensation a person asks for, on a run with no attempts left. It used
/// to be refused `run-redispatch-unaffordable`.
#[tokio::test]
async fn a_compensation_is_scheduled_when_the_attempts_are_spent() {
    let (fx, charge) = spent_on_an_unknown_call().await;
    let park = the_park(&fx).await;
    let sent_before = sent(&fx).len();

    decide(
        &fx,
        &park.checkpoint_id,
        "compensate",
        AgentReconciliationDecision::Compensate {
            compensation: AgentCompensationRef::new(COMPENSATION)
                .expect("the compensation ref is valid"),
        },
    )
    .await
    .expect("the decision is accepted");

    assert_eq!(
        read_again(&fx, &charge).await.status,
        AgentRunEffectStatus::Compensated
    );
    let compensation = the_call(&fx, AgentRunEffectKind::CompensationCall).await;
    assert_eq!(compensation.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(&fx, &compensation),
        "the compensation reached the sink"
    );
    assert_eq!(sent(&fx).len(), sent_before + 1);
    assert_only_what_is_out_is_reserved(&fx, "with the compensation out").await;

    fx.pump().await.expect("the compensation lands");
    assert_eq!(
        read_again(&fx, &compensation).await.status,
        AgentRunEffectStatus::Succeeded
    );
    assert!(
        fx.run_snapshot()
            .await
            .expect("the run exists")
            .status
            .is_terminal(),
        "the run ends once its compensation lands"
    );
    assert_only_what_is_out_is_reserved(&fx, "after the end").await;
}

/// Asks to send the unknown [`CHARGE`] again, under its park, and asserts
/// the run refuses: it cannot afford the agent's own call, so nothing is
/// written and nothing is sent.
async fn assert_sending_the_charge_again_is_refused(fx: &Fixture, charge: &AgentRunEffect) {
    let park = the_park(fx).await;
    let before = (revision(fx).await, sent(fx));

    let refused = decide(
        fx,
        &park.checkpoint_id,
        "not-executed",
        AgentReconciliationDecision::ConfirmedNotExecuted,
    )
    .await
    .expect_err("the run cannot afford to send its own call again");

    assert_eq!(refused.code(), "run-redispatch-unaffordable");
    assert_eq!((revision(fx).await, sent(fx)), before);
    let held = read_again(fx, charge).await;
    assert_eq!(held.status, AgentRunEffectStatus::Indeterminate);
    assert_eq!(held.generation, charge.generation);
    assert_only_what_is_out_is_reserved(fx, "after the refusal").await;
}

/// The agent's own work is still held to its attempts. "Not executed" asks
/// to send the unknown tool call again, and on a run with no attempts left
/// it is refused, with nothing written and nothing sent.
#[tokio::test]
async fn a_tool_call_sent_again_is_still_refused() {
    let (fx, charge) = spent_on_an_unknown_call().await;
    assert_sending_the_charge_again_is_refused(&fx, &charge).await;
}

/// Sends a memory promotion, has its attempt reported unknown, and sends it
/// again after "not executed": the new generation is out, holding its
/// attempts, and the promotion's first attempt is counted as uncounted.
/// Returns the new generation.
async fn a_promotion_sent_again(fx: &Fixture) -> AgentRunEffect {
    let promotion = sent_past_the_ceiling(
        fx,
        promote("promote-1"),
        AgentRunEffectKind::MemoryPromotionCall,
    )
    .await;
    report_unknown(fx, &promotion).await;
    let parked = read_again(fx, &promotion).await;
    assert_eq!(parked.status, AgentRunEffectStatus::Indeterminate);
    assert_only_what_is_out_is_reserved(fx, "with the promotion parked").await;
    let sent_before = sent(fx).len();

    applied(
        fx,
        AgentRunEntityCommand::ResolveIndeterminateEffect {
            operation_id: decision_key("promotion-not-executed"),
            effect_id: parked.effect_id.clone(),
            generation: parked.generation,
            resolution: Box::new(AgentEffectResolution::ConfirmedNotExecuted),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    )
    .await;
    settle(fx).await;
    let resent = read_again(fx, &parked).await;
    assert_eq!(resent.generation, parked.generation.next());
    assert_eq!(resent.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(fx, &resent),
        "the next generation reached the sink"
    );
    assert_eq!(sent(fx).len(), sent_before + 1);
    assert_only_what_is_out_is_reserved(fx, "with the promotion out again").await;
    let state = loop_state(fx).await;
    assert_eq!(
        state.attempts_held_uncounted(),
        u64::from(resent.max_attempts)
    );
    assert_eq!(
        state.budget().reserved_attempts(),
        u64::from(resent.max_attempts)
    );
    assert_eq!(state.budget().uncounted_attempts(), 1);
    resent
}

/// The same run sends a memory promotion again after "not executed", and
/// the new generation is out, holding its attempts, when "not executed" is
/// asked of the unknown tool call too. The promotion's attempts are not the
/// agent's, so leaving them out of the check makes no room for the agent's
/// own call: it is still refused.
#[tokio::test]
async fn a_tool_call_sent_again_beside_a_promotion_sent_again_is_still_refused() {
    let (fx, charge) = spent_on_an_unknown_call().await;
    let resent = a_promotion_sent_again(&fx).await;

    assert_sending_the_charge_again_is_refused(&fx, &charge).await;
    assert_eq!(
        read_again(&fx, &resent).await.status,
        AgentRunEffectStatus::Ready,
        "the promotion is still out"
    );
}

/// With one attempt left of its own, the same run sends the unknown tool
/// call again after "not executed", beside a promotion sent again and still
/// out. The promotion made one attempt and holds three; neither is the
/// agent's, so the agent's two made and the call's one fit a ceiling of
/// three.
#[tokio::test]
async fn a_tool_call_sent_again_fits_beside_a_promotion_sent_again() {
    let (fx, charge) = an_unknown_call(3).await;
    let resent = a_promotion_sent_again(&fx).await;
    let park = the_park(&fx).await;
    let sent_before = sent(&fx).len();

    decide(
        &fx,
        &park.checkpoint_id,
        "not-executed",
        AgentReconciliationDecision::ConfirmedNotExecuted,
    )
    .await
    .expect("the agent can afford to send its own call again");
    settle(&fx).await;

    let again = read_again(&fx, &charge).await;
    assert_eq!(again.generation, charge.generation.next());
    assert_eq!(again.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(&fx, &again),
        "the next generation reached the sink"
    );
    assert_eq!(sent(&fx).len(), sent_before + 1);
    assert_eq!(
        read_again(&fx, &resent).await.status,
        AgentRunEffectStatus::Ready,
        "the promotion is still out"
    );
    let budget = *loop_state(&fx).await.budget();
    assert_eq!(budget.consumption().effect_attempts, 2);
    assert_eq!(
        budget.reserved_attempts(),
        u64::from(again.max_attempts) + u64::from(resent.max_attempts)
    );
    assert_only_what_is_out_is_reserved(&fx, "with both sent again").await;
}

// ---------------------------------------------------------------------------
// A run that has spent its attempts on a model call and a workflow start.
// ---------------------------------------------------------------------------

/// A workflow registry that starts every child it is asked to.
struct StartingWorkflows;

impl AgentWorkflowStartExecutor for StartingWorkflows {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _invocation: &'a AgentWorkflowInvocationRecord,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentWorkflowStartFinding> {
        Box::pin(async { Ok(AgentWorkflowStartFinding::Started) })
    }
}

/// A run that has started a child workflow it can cancel, and rests on it.
/// Its one turn is a model call of one attempt that starts the workflow
/// under a start of one attempt, and awaits it. Under a ceiling of two,
/// nothing is left once the start lands.
async fn spent_on_a_workflow_start() -> Fixture {
    let fx = a_started_workflow(2).await;
    assert_spent(&fx, 2).await;
    fx
}

/// The run of [`spent_on_a_workflow_start`], under a ceiling of `attempts`.
/// Its second turn's model call, when the child's result has let it take
/// one, is answered by no script: it stays out.
async fn a_started_workflow(attempts: u32) -> Fixture {
    let turn = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Starting the refund workflow and awaiting it.")
        .with_usage(usage())
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("invoke-1").expect("the call id is valid"),
                AgentToolId::new(WORKFLOW_TOOL).expect("the tool id is valid"),
                json!({ "order": "o-1" }),
            )
            .expect("the tool call is bounded"),
        )
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("await-1").expect("the call id is valid"),
                fan_in_tool_id(),
                json!({}),
            )
            .expect("the tool call is bounded"),
        );
    let policies = AgentEffectPolicies::new()
        .with_workflow_start_spec(AgentEffectSpec::idempotent(1).expect("the spec is valid"))
        .expect("the workflow start spec is valid");
    let fx = Fixture::with_sink(
        ScriptedDispatcher::with_adapter(DeterministicModelAdapter::new().with_turn_for(1, turn))
            .with_workflow_start_executor(Arc::new(StartingWorkflows)),
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
    .with_delegation(delegation_config_with_fan_in())
    .with_workflow_tools(
        AgentRunWorkflowConfig::new()
            .with_descriptor(workflow_tool_descriptor().with_cancellation_support())
            .expect("the workflow configuration accepts the descriptor"),
    );
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        ceiling(attempts),
        goal_spec_draft(goal_spec_with_workflow(None), true),
    ))
    .await
    .expect("the goal task creates");
    fx.pump().await.expect("the loop rests on its child");

    let cell = the_invocation(&fx).await;
    assert!(
        matches!(cell.status, AgentWorkflowInvocationStatus::Started { .. }),
        "the child is started: {:?}",
        cell.status
    );
    assert_eq!(cell.cancel, None);
    let start = the_call(&fx, AgentRunEffectKind::WorkflowStartCall).await;
    assert!(reached_the_sink(&fx, &start), "the start was sent");
    assert_only_what_is_out_is_reserved(&fx, "resting on the child").await;
    fx
}

/// The run's one workflow invocation.
async fn the_invocation(fx: &Fixture) -> AgentWorkflowInvocationCell {
    let state = loop_state(fx).await;
    let cells: Vec<&AgentWorkflowInvocationCell> = state
        .workflow_invocations()
        .values()
        .map(Box::as_ref)
        .collect();
    assert_eq!(cells.len(), 1, "the run holds one invocation");
    cells[0].clone()
}

/// Cancels the run, as an operator does.
async fn cancel_the_run(fx: &Fixture) {
    applied(
        fx,
        AgentRunEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, AGENT, "cancel-1"],
            )
            .expect("the operation id derives"),
            reason: "operator stopped the work".to_string(),
        },
    )
    .await;
}

/// The run's workflow cancels.
async fn workflow_cancels(fx: &Fixture) -> Vec<AgentRunEffect> {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .filter(|effect| effect.kind() == AgentRunEffectKind::WorkflowCancelCall)
        .cloned()
        .collect()
}

/// A cancelled parent on a run with no attempts left still tells its child
/// to stop. The cancel used to be recorded `Unaffordable` and never sent, and
/// the child went on calling its tools after the parent was cancelled.
#[tokio::test]
async fn a_workflow_cancel_is_sent_when_the_attempts_are_spent() {
    let fx = spent_on_a_workflow_start().await;
    let sent_before = sent(&fx).len();

    cancel_the_run(&fx).await;
    settle(&fx).await;

    let cell = the_invocation(&fx).await;
    let Some(AgentWorkflowCancelDisposition::Committed { effect }) = cell.cancel.clone() else {
        panic!("the cancel is committed: {:?}", cell.cancel);
    };
    let cancel = the_call(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_eq!(cancel.effect_id, effect, "the cell names the cancel");
    assert_eq!(cancel.status, AgentRunEffectStatus::Ready);
    assert!(
        reached_the_sink(&fx, &cancel),
        "the cancel reached the sink"
    );
    assert_eq!(sent(&fx).len(), sent_before + 1);
    assert_only_what_is_out_is_reserved(&fx, "with the cancel out").await;
}

// ---------------------------------------------------------------------------
// A workflow cancel an earlier build gave up on.
// ---------------------------------------------------------------------------

/// Marks the run's one workflow invocation as an earlier build left it when
/// the run could not afford its cancel: `Unaffordable`, with no cancel sent.
/// `also` edits the run's record in the same write.
async fn mark_unaffordable(
    fx: &Fixture,
    also: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
) {
    rewrite_run(fx, |run| {
        let cells = run["loop_state"]["workflow_invocations"]
            .as_object_mut()
            .expect("the run's invocations are a map");
        assert_eq!(cells.len(), 1, "the run holds one invocation");
        for cell in cells.values_mut() {
            assert_eq!(cell["cancel"], serde_json::Value::Null, "no cancel decided");
            cell["cancel"] = json!("unaffordable");
        }
        also(run);
    })
    .await;
    assert_eq!(
        the_invocation(fx).await.cancel,
        Some(AgentWorkflowCancelDisposition::Unaffordable)
    );
    assert!(workflow_cancels(fx).await.is_empty(), "no cancel was sent");
    assert_only_what_is_out_is_reserved(fx, "with the invocation marked").await;
}

/// A cancelled run whose child an earlier build gave up telling to stop,
/// because the run's attempts were spent, tells it now: this build's next
/// pass commits the cancel, the cell names it, and it is sent once. The mark
/// goes in before the cancel, because this build may settle a cancel in the
/// same call that applies it.
#[tokio::test]
async fn a_cancel_marked_unaffordable_is_sent_by_the_next_pass() {
    let fx = spent_on_a_workflow_start().await;
    mark_unaffordable(&fx, |_| {}).await;
    let sent_before = sent(&fx).len();

    cancel_the_run(&fx).await;
    settle(&fx).await;

    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Cancelling,
        "the run waits for its child"
    );
    let cell = the_invocation(&fx).await;
    let Some(AgentWorkflowCancelDisposition::Committed { effect }) = cell.cancel else {
        panic!("the cell reads committed: {:?}", cell.cancel);
    };
    let cancels = workflow_cancels(&fx).await;
    assert_eq!(cancels.len(), 1, "one cancel is committed: {cancels:?}");
    let cancel = &cancels[0];
    assert_eq!(cancel.effect_id, effect, "the cell names the cancel");
    assert_eq!(cancel.status, AgentRunEffectStatus::Ready);
    assert!(reached_the_sink(&fx, cancel), "the cancel reached the sink");
    assert_eq!(
        sent(&fx).len(),
        sent_before + 1,
        "the cancel alone was sent"
    );
    assert_only_what_is_out_is_reserved(&fx, "with the cancel out").await;

    settle(&fx).await;
    assert_eq!(workflow_cancels(&fx).await, cancels, "no second cancel");
    let ticket = cancel.dispatch_ticket_id().as_str().to_string();
    assert_eq!(
        sent(&fx).iter().filter(|sent| **sent == ticket).count(),
        1,
        "the cancel reached the sink once"
    );
    assert_eq!(sent(&fx).len(), sent_before + 1);
    assert_only_what_is_out_is_reserved(&fx, "after a second pass").await;
}

/// The same mark on a run that has ended stays: an ended run sends nothing,
/// so a pass commits no cancel for it and writes nothing.
#[tokio::test]
async fn a_cancel_marked_unaffordable_stays_on_an_ended_run() {
    let fx = spent_on_a_workflow_start().await;
    let now = fx.now().as_millis();
    mark_unaffordable(&fx, |run| {
        run["status"] = json!("cancelled");
        run["terminal_reason"] =
            json!({ "cancellation-requested": { "reason": "operator stopped the work" } });
        run["terminal_at"] = json!(now);
    })
    .await;
    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Cancelled
    );
    let before = (revision(&fx).await, sent(&fx));

    settle(&fx).await;

    assert_eq!(
        (revision(&fx).await, sent(&fx)),
        before,
        "the pass wrote nothing and sent nothing"
    );
    assert_eq!(
        the_invocation(&fx).await.cancel,
        Some(AgentWorkflowCancelDisposition::Unaffordable)
    );
    assert!(workflow_cancels(&fx).await.is_empty(), "no cancel exists");
    assert_only_what_is_out_is_reserved(&fx, "after the pass").await;
}

/// The same mark on an invocation whose child has reported stays: a child
/// that has settled is not told to stop. The run has an attempt left for
/// its next turn, so the child's result moves it on, and it is still
/// winding down, for that turn's model call, when the pass runs.
#[tokio::test]
async fn a_cancel_marked_unaffordable_stays_when_its_child_has_settled() {
    let fx = a_started_workflow(3).await;
    let invocation = loop_state(&fx)
        .await
        .workflow_invocations()
        .keys()
        .next()
        .cloned()
        .expect("the run holds its invocation");
    applied(
        &fx,
        AgentRunEntityCommand::record_workflow_result(
            &TenantId::new(TENANT),
            invocation.clone(),
            child_workflow_run_id(&invocation),
            AgentWorkflowTerminalStatus::Completed,
            None,
            None,
            Some(AgentContentDigest::sha256_of_bytes(b"result")),
        )
        .expect("the command derives"),
    )
    .await;
    assert!(the_invocation(&fx).await.child_settled());
    let model_call = model_call_of_turn(&fx, 2)
        .await
        .expect("the child's result moved the run to its next turn");
    assert!(reached_the_sink(&fx, &model_call), "the model call is out");
    assert_only_what_is_out_is_reserved(&fx, "with the child reported").await;
    mark_unaffordable(&fx, |_| {}).await;
    let sent_before = sent(&fx);

    cancel_the_run(&fx).await;
    settle(&fx).await;

    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Cancelling,
        "the run waits for its model call"
    );
    assert_eq!(
        the_invocation(&fx).await.cancel,
        Some(AgentWorkflowCancelDisposition::Unaffordable)
    );
    assert!(workflow_cancels(&fx).await.is_empty(), "no cancel exists");
    assert_eq!(sent(&fx), sent_before, "nothing more was sent");
    assert_only_what_is_out_is_reserved(&fx, "after the pass").await;
}
