//! Calls that are not the agent's own work, and the run's limit on attempts
//! (issue #257, part 2).
//!
//! A compensation, a workflow cancel, a memory promotion and a claim append
//! are not the agent's own work. Each still reserves its own `max_attempts`
//! when it is committed and settles them when it resolves, as every call
//! does, but none is refused, or left unsent, because the run's attempts are
//! spent. A call the agent makes for itself still is.
//!
//! Each test runs under a ceiling on attempts equal to what the run's own
//! calls have already taken, so it has none left. After each step it checks
//! that the attempts the run holds reserved are those of the calls still
//! out, and what reached the sink.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    claim_append_operation_id, promotion_operation_id, AgentBudgetCeilings, AgentCheckpoint,
    AgentCheckpointDecision, AgentCheckpointKind, AgentClaimAppendExecutor,
    AgentClaimAppendFinding, AgentClaimAppendProvenance, AgentClaimAppendRequest,
    AgentClaimObjectRequest, AgentCommunalClaimId, AgentCompensationRef, AgentDispatchFuture,
    AgentEffectPolicies, AgentEffectResolution, AgentEffectSpec, AgentLoopState,
    AgentMemoryPromotionRequest, AgentModelTurn, AgentModelUsage, AgentOperationId,
    AgentOperationKind, AgentPrivateMemoryKind, AgentReconciliationDecision, AgentRunEffect,
    AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEffectRequest, AgentRunEffectStatus,
    AgentRunEntityCommand, AgentRunEntityReply, AgentRunError, AgentRunMemory, AgentRunScope,
    AgentRunStatus, AgentRunWorkflowConfig, AgentSchemaPolicy, AgentTaskContent,
    AgentTaskDefinition, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    AgentWorkflowCancelDisposition, AgentWorkflowInvocationRecord, AgentWorkflowInvocationStatus,
    AgentWorkflowStartExecutor, AgentWorkflowStartFinding, InMemoryAgentPrivateMemoryStore,
    InMemoryAgentRunEffectSink, InMemoryContextSnapshotStore, InMemorySessionMemoryStore,
    KnowledgeSpaceId, MemorySequence, SessionMemoryPromotionExecutor,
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
    applied(
        fx,
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&run_scope())
                .expect("the result operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: effect.attempts.saturating_add(1),
            fence: 0,
            outcome: Box::new(outcome),
        },
    )
    .await;
}

/// Lands what the dispatcher answers for `effect`, and nothing else.
async fn land(fx: &Fixture, effect: &AgentRunEffect) {
    let scope = run_scope();
    let outcome = match &effect.request {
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
    };
    record(fx, effect, outcome).await;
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

/// A run whose model calls have taken all its attempts. Each of its two
/// turns is one model call of one attempt: the first has made its attempt,
/// and the second, still out, holds its one. Under a ceiling of two, nothing
/// is left.
async fn spent_on_model_calls() -> (Fixture, Stores, Arc<RecordingClaims>) {
    let stores = Stores {
        session: Arc::new(InMemorySessionMemoryStore::new()),
        snapshots: Arc::new(InMemoryContextSnapshotStore::new()),
        private: Arc::new(InMemoryAgentPrivateMemoryStore::new()),
    };
    let claims = RecordingClaims::new();
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, thinking_turn())
            .with_turn_for(2, thinking_turn()),
    )
    .with_memory_promotion_executor(Arc::new(SessionMemoryPromotionExecutor::new(
        stores.session.clone(),
        stores.private.clone(),
    )))
    .with_claim_append_executor(claims.clone());
    let fx = Fixture::new(dispatcher).with_memory(
        AgentRunMemory::new(stores.session.clone(), stores.snapshots.clone())
            .with_private_store(stores.private.clone()),
    );
    fx.instantiate_agent().await;
    fx.create_task_with(ceiling(2)).await;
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
// A run that has spent its attempts on a model call and a tool call whose
// outcome is unknown.
// ---------------------------------------------------------------------------

/// A run whose one turn calls [`CHARGE`] under a ceiling of two attempts, and
/// whose call is reported unknown: the model call and the call have made one
/// attempt each, and the run is parked on the call. Returns the call.
async fn spent_on_an_unknown_call() -> (Fixture, AgentRunEffect) {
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
    let dispatcher =
        ScriptedDispatcher::with_adapter(DeterministicModelAdapter::new().with_turn_for(1, turn))
            .with_tool_result(CHARGE, content())
            .with_compensation_result(COMPENSATION, content());
    let fx = Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    );
    fx.instantiate_agent().await;
    fx.create_task_with(ceiling(2)).await;
    answer_the_model_call(&fx).await;
    let charge = the_call(&fx, AgentRunEffectKind::ToolCall).await;
    assert!(reached_the_sink(&fx, &charge), "the call was sent");
    report_unknown(&fx, &charge).await;

    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::WaitingForReconciliation,
        "the run is parked on the call"
    );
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

/// The agent's own work is still held to its attempts. "Not executed" asks
/// to send the unknown tool call again, and on a run with no attempts left
/// it is refused, with nothing written and nothing sent.
#[tokio::test]
async fn a_tool_call_sent_again_on_the_same_run_is_still_refused() {
    let (fx, charge) = spent_on_an_unknown_call().await;
    let park = the_park(&fx).await;
    let before = (revision(&fx).await, sent(&fx));

    let refused = decide(
        &fx,
        &park.checkpoint_id,
        "not-executed",
        AgentReconciliationDecision::ConfirmedNotExecuted,
    )
    .await
    .expect_err("the run cannot afford to send its own call again");

    assert_eq!(refused.code(), "run-redispatch-unaffordable");
    assert_eq!((revision(&fx).await, sent(&fx)), before);
    let held = read_again(&fx, &charge).await;
    assert_eq!(held.status, AgentRunEffectStatus::Indeterminate);
    assert_eq!(held.generation, charge.generation);
    assert_only_what_is_out_is_reserved(&fx, "after the refusal").await;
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
        ceiling(2),
        goal_spec_draft(goal_spec_with_workflow(None), true),
    ))
    .await
    .expect("the goal task creates");
    fx.pump().await.expect("the loop rests on its child");

    let state = loop_state(&fx).await;
    let cell = state
        .workflow_invocations()
        .values()
        .next()
        .expect("the run holds its invocation");
    assert!(
        matches!(cell.status, AgentWorkflowInvocationStatus::Started { .. }),
        "the child is started: {:?}",
        cell.status
    );
    assert_eq!(cell.cancel, None);
    let start = the_call(&fx, AgentRunEffectKind::WorkflowStartCall).await;
    assert!(reached_the_sink(&fx, &start), "the start was sent");
    assert_spent(&fx, 2).await;
    fx
}

/// A cancelled parent on a run with no attempts left still tells its child
/// to stop. The cancel used to be recorded `Unaffordable` and never sent, and
/// the child went on calling its tools after the parent was cancelled.
#[tokio::test]
async fn a_workflow_cancel_is_sent_when_the_attempts_are_spent() {
    let fx = spent_on_a_workflow_start().await;
    let sent_before = sent(&fx).len();

    applied(
        &fx,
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
    settle(&fx).await;

    let state = loop_state(&fx).await;
    let cell = state
        .workflow_invocations()
        .values()
        .next()
        .expect("the run holds its invocation");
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
