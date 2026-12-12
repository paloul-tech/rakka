//! A turn over the limit on calls at once waits for slots (issue #257).
//!
//! A run's limit on calls at once used to be checked when a turn reserved
//! its budget. The turn compared every effect out, memory writes included,
//! against the limit, and a turn that would pass it ended the run
//! `BudgetExhausted { ConcurrentEffects }` with none of its calls sent.
//!
//! The limit is now kept by the send step. A turn commits all its calls, and
//! the send step makes them `Ready` as slots free up: approved calls first,
//! then the rest, each in the order the run recorded them. A `Ready` effect
//! holds a slot unless it is a memory promotion or a claim append. A
//! compensation, a workflow cancel and a goal evaluation still go out at
//! once and hold a slot while they are out, so the level can pass the limit
//! by them. A limit of zero still ends the run at its first model call.
//!
//! A call whose outcome is unknown gives its slot up. A cancel, or a failed
//! call that ends the run, sends none of the calls still waiting. A run
//! recovered after a crash, or settled by a fresh facade, sends each call
//! once, and a facade that holds an older record cannot send past the limit.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{CrashPoint, DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    child_workflow_run_id, claim_append_operation_id, evaluation_operation_id,
    promotion_operation_id, AgentApprovalDecision, AgentBudgetCeilings, AgentBudgetDimension,
    AgentCheckpointDecision, AgentCheckpointKind, AgentClaimAppendExecutor,
    AgentClaimAppendFinding, AgentClaimAppendProvenance, AgentClaimAppendRequest,
    AgentClaimObjectRequest, AgentCommunalClaimId, AgentDelegationStatus, AgentDispatchFuture,
    AgentEffectPolicies, AgentEffectSpec, AgentExchangeRouter, AgentFanInPolicy, AgentLoopState,
    AgentMemoryPromotionRequest, AgentModelTurn, AgentOperationId, AgentOperationKind,
    AgentPrivateMemoryKind, AgentReconciliationDecision, AgentRevisionNumber, AgentRunEffect,
    AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEffectSink, AgentRunEffectStatus,
    AgentRunEntityCommand, AgentRunEntityReply, AgentRunError, AgentRunMemory, AgentRunScope,
    AgentRunStatus, AgentRunTerminalReason, AgentSchemaPolicy, AgentTaskContent,
    AgentTaskDefinition, AgentToolCallId, AgentToolCallRequest, AgentToolId, AgentToolRegistry,
    AgentWorkflowCancelExecutor, AgentWorkflowCancelFinding, AgentWorkflowInvocationId,
    AgentWorkflowInvocationRecord, AgentWorkflowStartExecutor, AgentWorkflowStartFinding,
    AgentWorkflowTerminalStatus, InMemoryAgentPrivateMemoryStore, InMemoryAgentRunEffectSink,
    InMemoryContextSnapshotStore, InMemorySessionMemoryStore, KnowledgeSpaceId, MemoryEntryRole,
    MemorySequence, SessionMemoryCursor, SessionMemoryPromotionExecutor, SessionMemoryStore,
    TenantId, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{
    AgentEphemeralCredential, AgentTimestampMillis, HumanCheckpointId, PrincipalRef,
};
use rakka_persistence::DurableStateStore;
use serde_json::json;

mod common;

use common::*;

/// The knowledge space the memory-write world may append claims to.
const SPACE: &str = "space-alpha";

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

/// The fixture's task definition under a limit on calls at once and no
/// other ceiling.
fn limited(limit: u32) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_concurrent_effects: Some(limit),
        ..AgentBudgetCeilings::unbounded()
    })
}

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

/// A dispatcher whose model plays `turns`, one per turn number from one.
fn scripted(turns: Vec<AgentModelTurn>) -> ScriptedDispatcher {
    let adapter = turns
        .into_iter()
        .zip(1..)
        .fold(DeterministicModelAdapter::new(), |adapter, (turn, at)| {
            adapter.with_turn_for(at, turn)
        });
    ScriptedDispatcher::with_adapter(adapter)
}

/// The run's durable loop state, read exactly as recovery reads it.
async fn loop_state<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
) -> AgentLoopState {
    rakka_agent::load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run state exists")
        .loop_state()
        .expect("the loop state exists")
        .clone()
}

/// Runs the run's settle pass from durable state over `router`.
async fn settle_over(fx: &Fixture, router: &AgentExchangeRouter) {
    let mut run = fx.run();
    let now = fx.now();
    run.recover(now).await.expect("the run recovers");
    Box::pin(run.settle_side_effects(router, now))
        .await
        .expect("the run settles");
}

/// Runs the run's settle pass from durable state.
async fn settle(fx: &Fixture) {
    settle_over(fx, &fx.router).await;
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

/// Records `outcome` as `effect`'s result over `router`.
async fn record_over(
    fx: &Fixture,
    router: &AgentExchangeRouter,
    effect: &AgentRunEffect,
    outcome: AgentRunEffectOutcome,
) {
    apply_over(fx, router, result_of(effect, outcome))
        .await
        .expect("the result applies");
}

/// Records `outcome` as `effect`'s result.
async fn record(fx: &Fixture, effect: &AgentRunEffect, outcome: AgentRunEffectOutcome) {
    record_over(fx, &fx.router, effect, outcome).await;
}

/// Records what the fixture's dispatcher answers for `effect`.
async fn answer(fx: &Fixture, effect: &AgentRunEffect) {
    let outcome = fx.dispatcher.answer(effect).await;
    record(fx, effect, outcome).await;
}

/// Every effect of `kind` the run holds, in the order it recorded them.
async fn of_kind<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
    kind: AgentRunEffectKind,
) -> Vec<AgentRunEffect> {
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

/// The tool a tool-call effect calls.
fn tool_of(effect: &AgentRunEffect) -> String {
    match &effect.request {
        rakka_agent::AgentRunEffectRequest::Tool { call } => call.tool.to_string(),
        other => panic!("not a tool call: {other:?}"),
    }
}

/// The statuses of every effect of `kind`, in record order.
async fn statuses(fx: &Fixture, kind: AgentRunEffectKind) -> Vec<AgentRunEffectStatus> {
    of_kind(fx, kind)
        .await
        .iter()
        .map(|effect| effect.status)
        .collect()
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

/// Pumps the run to its end, which must be its accepted result.
async fn assert_completes(fx: &Fixture) {
    Box::pin(fx.pump()).await.expect("the loop converges");
    assert_eq!(
        standing(fx).await,
        (
            AgentRunStatus::Completed,
            Some("result-accepted".to_string())
        ),
        "the run completes with its result accepted"
    );
}

/// Asserts no more calls are out than `limit`, naming the step `at`.
async fn assert_within<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
    limit: usize,
    at: &str,
) {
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

// ---------------------------------------------------------------------------
// Memory writes do not count
// ---------------------------------------------------------------------------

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

fn curator() -> PrincipalRef {
    PrincipalRef {
        principal_type: "service".to_string(),
        principal_id: "memory-curator".to_string(),
        display_name: None,
    }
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
            requested_by: curator(),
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

/// The host's case. A run limited to one call at once has a memory
/// promotion and two claim appends out when its model calls a tool. The
/// three are not calls at once: the run takes its turn, sends the tool
/// call, and completes.
#[tokio::test]
async fn a_run_with_memory_writes_out_takes_its_next_turn_under_a_limit_of_one() {
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let snapshots = Arc::new(InMemoryContextSnapshotStore::new());
    let private = Arc::new(InMemoryAgentPrivateMemoryStore::new());
    let dispatcher = scripted(vec![calling(&["lookup"]), proposing("resolved")])
        .with_memory_promotion_executor(Arc::new(SessionMemoryPromotionExecutor::new(
            session.clone(),
            private.clone(),
        )))
        .with_claim_append_executor(Arc::new(Appending {
            appended: AtomicUsize::new(0),
        }));
    let fx = Fixture::new(dispatcher).with_memory(
        AgentRunMemory::new(session.clone(), snapshots.clone()).with_private_store(private.clone()),
    );
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.knowledge_spaces
        .insert(KnowledgeSpaceId::new(SPACE).expect("the space id is valid"));
    fx.apply_task_command(goal_task_creation_command(
        limited(1),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    settle(&fx).await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    assert_eq!(model.status, AgentRunEffectStatus::Ready);
    assert_within(&fx, 1, "with the model call out").await;

    apply(&fx, promote("promote-1")).await;
    apply(&fx, append_claim("append-1")).await;
    apply(&fx, append_claim("append-2")).await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::MemoryPromotionCall).await,
        vec![AgentRunEffectStatus::Ready],
        "the promotion went out"
    );
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ClaimAppendCall).await,
        vec![AgentRunEffectStatus::Ready; 2],
        "both appends went out"
    );
    assert_within(&fx, 1, "with the memory writes out").await;

    answer(&fx, &model).await;
    settle(&fx).await;

    assert_live(&fx, "after the model called its tool").await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![AgentRunEffectStatus::Ready],
        "the tool call went out beside the memory writes"
    );
    assert_eq!(loop_state(&fx).await.calls_at_once(), 1);
    assert_eq!(
        loop_state(&fx)
            .await
            .effects()
            .iter()
            .filter(|effect| effect.kind().outside_the_turn() && effect.is_outstanding())
            .count(),
        3,
        "the three memory writes are still out"
    );

    assert_completes(&fx).await;
}

// ---------------------------------------------------------------------------
// A turn's calls go out in order as slots free up
// ---------------------------------------------------------------------------

/// Three tool calls under `limit`: they go out in order, never more than
/// `limit` at once, every result lands in the turn, and the run completes.
async fn three_calls_in_order(limit: usize) {
    let session = Arc::new(InMemorySessionMemoryStore::new());
    let fx = Fixture::new(scripted(vec![
        calling(&["a", "b", "c"]),
        proposing("resolved"),
    ]))
    .with_memory(AgentRunMemory::new(
        session.clone(),
        Arc::new(InMemoryContextSnapshotStore::new()),
    ));
    fx.instantiate_agent().await;
    fx.create_task_with(limited(u32::try_from(limit).expect("a small limit")))
        .await;
    settle(&fx).await;
    assert_within(&fx, limit, "with the model call out").await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;

    answer(&fx, &model).await;
    settle(&fx).await;

    assert_live(&fx, "after the model called three tools").await;
    let calls = of_kind(&fx, AgentRunEffectKind::ToolCall).await;
    assert_eq!(calls.len(), 3, "the turn committed all three calls");
    let sent = |answered: usize| -> Vec<AgentRunEffectStatus> {
        (0..3)
            .map(|at| {
                if at < answered {
                    AgentRunEffectStatus::Succeeded
                } else if at < answered + limit {
                    AgentRunEffectStatus::Ready
                } else {
                    AgentRunEffectStatus::Pending
                }
            })
            .collect()
    };
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        sent(0),
        "under a limit of {limit}, the first {limit} went out"
    );
    assert_within(&fx, limit, "after the turn committed its calls").await;

    for (answered, tool) in ["a", "b", "c"].into_iter().enumerate() {
        let oldest = of_kind(&fx, AgentRunEffectKind::ToolCall)
            .await
            .into_iter()
            .find(|effect| effect.status == AgentRunEffectStatus::Ready)
            .expect("a call is out");
        assert_eq!(tool_of(&oldest), tool, "the oldest call out is {tool}'s");
        answer(&fx, &oldest).await;
        settle(&fx).await;
        assert_within(&fx, limit, &format!("after {tool}'s result")).await;
        if answered + 1 < 3 {
            assert_eq!(
                statuses(&fx, AgentRunEffectKind::ToolCall).await,
                sent(answered + 1),
                "after {tool}'s result, the next call in order went out"
            );
        }
    }

    let state = loop_state(&fx).await;
    assert_eq!(state.turn(), 2, "the turn is over");
    the_one(&fx, AgentRunEffectKind::ModelCall, 2).await;
    let results: Vec<serde_json::Value> = session
        .read(&run_scope(), SessionMemoryCursor::start())
        .await
        .expect("the session reads")
        .entries
        .iter()
        .filter(|entry| entry.role == MemoryEntryRole::ToolResult)
        .filter_map(|entry| entry.content.inline_value().cloned())
        .collect();
    assert_eq!(
        results,
        vec![
            json!({ "tool": "a" }),
            json!({ "tool": "b" }),
            json!({ "tool": "c" })
        ],
        "the turn was recorded with every result"
    );

    assert_completes(&fx).await;
}

#[tokio::test]
async fn three_tool_calls_go_out_in_order_under_a_limit() {
    for limit in [1, 2] {
        Box::pin(three_calls_in_order(limit)).await;
    }
}

/// A turn that cannot afford its tool calls parks to ask for more, as it
/// always did, and nothing of it is committed or sent.
#[tokio::test]
async fn a_turn_that_cannot_afford_its_tool_calls_parks_with_nothing_sent() {
    let fx = Fixture::new(scripted(vec![
        calling(&["a", "b", "c"]),
        proposing("resolved"),
    ]));
    fx.instantiate_agent().await;
    fx.create_task_with(task_definition().with_budgets(AgentBudgetCeilings {
        max_concurrent_effects: Some(1),
        max_tool_calls: Some(2),
        ..AgentBudgetCeilings::unbounded()
    }))
    .await;
    settle(&fx).await;
    assert_within(&fx, 1, "with the model call out").await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    let sent = fx.dispatched_effects();
    // The task cannot be reached, so the top-up request stays unanswered.
    let nowhere = AgentExchangeRouter::new();

    let outcome = fx.dispatcher.answer(&model).await;
    record_over(&fx, &nowhere, &model, outcome).await;
    settle_over(&fx, &nowhere).await;

    assert_live(&fx, "after the turn found it could not afford its calls").await;
    let state = loop_state(&fx).await;
    assert_eq!(
        state
            .pending_top_up()
            .map(|top_up| top_up.exhaustion.dimension),
        Some(AgentBudgetDimension::ToolCalls),
        "the run parked to ask for tool calls"
    );
    assert!(
        of_kind(&fx, AgentRunEffectKind::ToolCall).await.is_empty(),
        "no tool call was committed"
    );
    assert_eq!(fx.dispatched_effects(), sent, "nothing more was sent");
    assert_within(&fx, 1, "parked").await;
}

// ---------------------------------------------------------------------------
// Calls that go out at once, and the turn calls that wait for them
// ---------------------------------------------------------------------------

/// Commands an evaluation of the goal by `method`.
async fn evaluate(fx: &Fixture, method: rakka_agent::AgentGoalEvaluationMethod) {
    let mut evaluation = goal_evaluation_request(AgentRevisionNumber::INITIAL);
    evaluation.method = method;
    apply(
        fx,
        AgentRunEntityCommand::EvaluateGoal {
            operation_id: evaluation_operation_id(&run_scope(), "1")
                .expect("the operation id derives"),
            evaluation: Box::new(evaluation),
        },
    )
    .await;
}

/// A goal evaluation goes out at once with the level full, and a model call
/// committed while it is out waits for it.
///
/// The model's first answer is one the task rejects, and the rejection
/// begins the next turn while the evaluation is out. A tool result could not
/// begin it: an evaluation out holds its turn open.
#[tokio::test]
async fn a_model_call_waits_while_a_goal_evaluation_is_out() {
    let fx = Fixture::new(scripted(vec![proposing(""), proposing("resolved")]));
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        limited(1),
        goal_spec_draft(goal_spec_with_evaluator(), true),
    ))
    .await
    .expect("the goal task creates");
    settle(&fx).await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    assert_eq!(model.status, AgentRunEffectStatus::Ready);

    evaluate(
        &fx,
        rakka_agent::AgentGoalEvaluationMethod::DeterministicAssertion {
            assertion: rakka_agent::AgentPolicyRef::new("ticket-resolved")
                .expect("the policy ref is valid"),
        },
    )
    .await;
    let evaluation = the_one(&fx, AgentRunEffectKind::GoalEvaluationCall, 1).await;
    assert_eq!(
        evaluation.status,
        AgentRunEffectStatus::Ready,
        "the evaluation went out with the level full"
    );
    assert_eq!(loop_state(&fx).await.calls_at_once(), 2);

    answer(&fx, &model).await;
    settle(&fx).await;

    assert_live(&fx, "after the task rejected the first answer").await;
    assert_eq!(
        the_one(&fx, AgentRunEffectKind::ModelCall, 2).await.status,
        AgentRunEffectStatus::Pending,
        "the next turn's model call waits for the evaluation"
    );
    assert_eq!(loop_state(&fx).await.calls_at_once(), 1);

    record(
        &fx,
        &evaluation,
        AgentRunEffectOutcome::failed("evaluator-unavailable", "the evaluator is down"),
    )
    .await;
    settle(&fx).await;

    assert_eq!(
        the_one(&fx, AgentRunEffectKind::ModelCall, 2).await.status,
        AgentRunEffectStatus::Ready,
        "the model call went out once the evaluation came back"
    );
    assert_eq!(loop_state(&fx).await.calls_at_once(), 1);
    assert_completes(&fx).await;
}

/// A start executor that always starts.
struct Starting;

impl AgentWorkflowStartExecutor for Starting {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _invocation: &'a AgentWorkflowInvocationRecord,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentWorkflowStartFinding> {
        Box::pin(async move { Ok(AgentWorkflowStartFinding::Started) })
    }
}

/// A cancel executor whose every request reaches the child.
struct Cancelling;

impl AgentWorkflowCancelExecutor for Cancelling {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _invocation: &'a AgentWorkflowInvocationRecord,
        _reason: &'a str,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentWorkflowCancelFinding> {
        Box::pin(async move { Ok(AgentWorkflowCancelFinding::Requested) })
    }
}

/// The model's call of the fixture workflow, under `call_id`.
fn workflow_call(call_id: &str) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(call_id).expect("the call id is valid"),
        AgentToolId::new(WORKFLOW_TOOL).expect("the tool id is valid"),
        json!({ "order": "o-1" }),
    )
    .expect("the tool call is bounded")
}

/// The fan-in tool's call, which awaits the turn's children.
fn await_children() -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new("await-1").expect("the call id is valid"),
        fan_in_tool_id(),
        json!({}),
    )
    .expect("the tool call is bounded")
}

/// A goal-bearing world limited to one call at once, whose first turn is
/// `turn` and whose second proposes. Turn one's calls are committed, and the
/// first of them is out. A started workflow can be cancelled, and is
/// awaited under `Any`.
async fn workflow_world(turn: AgentModelTurn) -> Fixture {
    let fx = Fixture::new(
        scripted(vec![turn, proposing("refunded")])
            .with_workflow_start_executor(Arc::new(Starting))
            .with_workflow_cancel_executor(Arc::new(Cancelling)),
    )
    .with_delegation(delegation_config_with_fan_in())
    .with_workflow_tools(
        rakka_agent::AgentRunWorkflowConfig::new()
            .with_descriptor(workflow_tool_descriptor().with_cancellation_support())
            .expect("the workflow configuration accepts the descriptor"),
    );
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        limited(1),
        goal_spec_draft(goal_spec_with_workflow(Some(AgentFanInPolicy::Any)), true),
    ))
    .await
    .expect("the goal task creates");
    settle(&fx).await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    answer(&fx, &model).await;
    settle(&fx).await;
    fx
}

/// The workflow whose invocation id sorts first reports that it completed,
/// which resolves the `Any` group and leaves the other a straggler.
async fn the_first_workflow_completes(fx: &Fixture) {
    let first: AgentWorkflowInvocationId = loop_state(fx)
        .await
        .workflow_invocations()
        .keys()
        .next()
        .cloned()
        .expect("the workflows are started");
    apply(
        fx,
        AgentRunEntityCommand::record_workflow_result(
            &TenantId::new(TENANT),
            first.clone(),
            child_workflow_run_id(&first),
            AgentWorkflowTerminalStatus::Completed,
            None,
            None,
            Some(rakka_agent::AgentContentDigest::sha256_of_bytes(b"result")),
        )
        .expect("the command derives"),
    )
    .await;
    settle(fx).await;
}

/// Hands both of the turn's workflow starts over, one at a time.
async fn start_both(fx: &Fixture) {
    for at in 0..2 {
        let start = of_kind(fx, AgentRunEffectKind::WorkflowStartCall).await[at].clone();
        answer(fx, &start).await;
        settle(fx).await;
        assert_within(fx, 1, &format!("after start {at} was handed over")).await;
    }
}

/// A straggler's workflow cancel goes out with the level full, and a turn
/// call waits for it.
///
/// The turn starts two workflows, calls two tools and awaits any one
/// workflow. The first workflow's result resolves the group while the first
/// tool call holds the slot, and the run chases the other with a cancel. The
/// second tool call, committed in the same turn, waits until the level is
/// below the limit. No turn call can be committed while the cancel is out,
/// as an outstanding cancel holds its turn open.
#[tokio::test]
async fn a_workflow_cancel_goes_out_with_the_level_full() {
    let turn = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Two workflows, two look-ups, and any one workflow.")
        .with_tool_call(workflow_call("invoke-1"))
        .with_tool_call(workflow_call("invoke-2"))
        .with_tool_call(call("lookup-a"))
        .with_tool_call(call("lookup-b"))
        .with_tool_call(await_children());
    let fx = Box::pin(workflow_world(turn)).await;

    assert_live(&fx, "after the turn committed its calls").await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::WorkflowStartCall).await,
        vec![AgentRunEffectStatus::Ready, AgentRunEffectStatus::Pending]
    );
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![AgentRunEffectStatus::Pending; 2]
    );
    assert_within(&fx, 1, "after the turn committed its calls").await;
    start_both(&fx).await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![AgentRunEffectStatus::Ready, AgentRunEffectStatus::Pending],
        "both workflows started, and the first look-up went out"
    );

    Box::pin(the_first_workflow_completes(&fx)).await;

    let cancel = the_one(&fx, AgentRunEffectKind::WorkflowCancelCall, 1).await;
    assert_eq!(
        cancel.status,
        AgentRunEffectStatus::Ready,
        "the straggler's cancel went out with the level full"
    );
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![AgentRunEffectStatus::Ready, AgentRunEffectStatus::Pending]
    );
    assert_eq!(loop_state(&fx).await.calls_at_once(), 2);

    let lookup_a = of_kind(&fx, AgentRunEffectKind::ToolCall).await[0].clone();
    answer(&fx, &lookup_a).await;
    settle(&fx).await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![
            AgentRunEffectStatus::Succeeded,
            AgentRunEffectStatus::Pending
        ],
        "the second look-up waits while the cancel is out"
    );
    assert_eq!(loop_state(&fx).await.calls_at_once(), 1);

    answer(&fx, &cancel).await;
    settle(&fx).await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![AgentRunEffectStatus::Succeeded, AgentRunEffectStatus::Ready],
        "the second look-up went out once the cancel came back"
    );
    assert_eq!(loop_state(&fx).await.calls_at_once(), 1);

    assert_completes(&fx).await;
}

/// A model call committed in the same pass as a straggler's cancel waits for
/// it: the send step counts the cancel it sends as holding a slot.
///
/// The turn starts two workflows and awaits any one. The first's result
/// resolves the group and ends the turn with nothing else out. The next
/// turn's model call and the straggler's cancel are both committed before the
/// send step runs, which sends the cancel and holds the model call back.
#[tokio::test]
async fn a_model_call_committed_beside_a_straggler_cancel_waits_for_it() {
    let turn = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Two workflows, and any one of them.")
        .with_tool_call(workflow_call("invoke-1"))
        .with_tool_call(workflow_call("invoke-2"))
        .with_tool_call(await_children());
    let fx = Box::pin(workflow_world(turn)).await;
    start_both(&fx).await;
    assert_eq!(loop_state(&fx).await.calls_at_once(), 0, "nothing is out");

    Box::pin(the_first_workflow_completes(&fx)).await;

    assert_live(&fx, "after the group resolved").await;
    // Committed after the next turn began, so it carries that turn.
    let cancel = the_one(&fx, AgentRunEffectKind::WorkflowCancelCall, 2).await;
    assert_eq!(cancel.status, AgentRunEffectStatus::Ready);
    assert_eq!(
        the_one(&fx, AgentRunEffectKind::ModelCall, 2).await.status,
        AgentRunEffectStatus::Pending,
        "the next turn's model call waits for the cancel sent beside it"
    );
    assert_within(&fx, 1, "with the cancel out").await;

    answer(&fx, &cancel).await;
    settle(&fx).await;

    assert_eq!(
        the_one(&fx, AgentRunEffectKind::ModelCall, 2).await.status,
        AgentRunEffectStatus::Ready,
        "the model call went out once the cancel came back"
    );
    assert_within(&fx, 1, "with the model call out").await;
    assert_completes(&fx).await;
}

// ---------------------------------------------------------------------------
// The edges
// ---------------------------------------------------------------------------

/// A limit of zero can never free a slot, so it still ends the run at its
/// first model call, with nothing sent.
#[tokio::test]
async fn a_limit_of_zero_ends_the_run_at_its_first_model_call() {
    let fx = Fixture::new(scripted(vec![proposing("resolved")]));
    fx.instantiate_agent().await;
    fx.create_task_with(limited(0)).await;
    settle(&fx).await;

    let snapshot = fx.run_snapshot().await.expect("the run exists");
    assert!(
        snapshot.status.is_terminal(),
        "the run ended: {:?}",
        snapshot.status
    );
    let exhaustion = match &snapshot.terminal_reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => *exhaustion,
        other => panic!("the run ended out of budget, not {other:?}"),
    };
    assert_eq!(
        (exhaustion.dimension, exhaustion.limit, exhaustion.consumed),
        (AgentBudgetDimension::ConcurrentEffects, 0, 0)
    );
    assert_eq!(fx.dispatched_effects(), 0, "nothing reached the sink");
    assert_within(&fx, 0, "after the end").await;
}

/// A limit above the cap of eight sends a turn of eight at once.
#[tokio::test]
async fn a_limit_above_the_cap_sends_a_turn_of_eight_at_once() {
    let tools = ["t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8"];
    let fx = Fixture::new(scripted(vec![calling(&tools), proposing("resolved")]));
    fx.instantiate_agent().await;
    fx.create_task_with(limited(20)).await;
    settle(&fx).await;
    assert_within(&fx, 20, "with the model call out").await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;

    answer(&fx, &model).await;
    settle(&fx).await;

    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![AgentRunEffectStatus::Ready; 8],
        "all eight went out together"
    );
    assert_within(&fx, 20, "after the turn of eight").await;
    assert_eq!(loop_state(&fx).await.calls_at_once(), 8);
}

/// A delegation holds its slot while it is handed over, not while its
/// child works. The second send goes out once the first is handed over,
/// with the first child's task still open.
#[tokio::test]
async fn a_delegation_frees_its_slot_once_it_is_handed_over() {
    let fx = fan_out_fixture(SkillNamedExecutor::new());
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        limited(1),
        goal_spec_draft(goal_spec_with_fan_out(None, None), true),
    ))
    .await
    .expect("the goal task creates");
    settle(&fx).await;
    assert_within(&fx, 1, "with the model call out").await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;

    answer(&fx, &model).await;
    settle(&fx).await;

    assert_live(&fx, "after the turn delegated twice").await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::A2aSendCall).await,
        vec![AgentRunEffectStatus::Ready, AgentRunEffectStatus::Pending],
        "the first send went out, and the second waits"
    );
    assert_within(&fx, 1, "after the turn delegated twice").await;

    let first = of_kind(&fx, AgentRunEffectKind::A2aSendCall).await[0].clone();
    answer(&fx, &first).await;
    settle(&fx).await;

    assert_eq!(
        statuses(&fx, AgentRunEffectKind::A2aSendCall).await,
        vec![AgentRunEffectStatus::Succeeded, AgentRunEffectStatus::Ready],
        "the second send went out once the first was handed over"
    );
    assert_within(&fx, 1, "after the first send was handed over").await;
    let children = committed_children(&fx).await;
    assert_eq!(children.len(), 1, "the first child was created");
    let state = loop_state(&fx).await;
    let cell = state
        .delegation(&children[0].0)
        .expect("the first delegation's cell is held");
    assert!(cell.result.is_none(), "the first child has not reported");
}

/// A goal evaluation behind an open human-review gate is not out, and holds
/// no slot: a turn's tool call goes out beside it.
#[tokio::test]
async fn a_gated_goal_evaluation_holds_no_slot() {
    let fx = Fixture::new(scripted(vec![calling(&["lookup"]), proposing("resolved")]));
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        limited(1),
        goal_spec_draft(goal_spec_with_evaluator(), true),
    ))
    .await
    .expect("the goal task creates");
    settle(&fx).await;
    assert_within(&fx, 1, "with the model call out").await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;

    evaluate(&fx, rakka_agent::AgentGoalEvaluationMethod::HumanReview).await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::GoalEvaluationCall).await,
        vec![AgentRunEffectStatus::Pending],
        "the review waits behind its gate"
    );
    let gates: Vec<AgentCheckpointKind> = loop_state(&fx)
        .await
        .open_checkpoints()
        .iter()
        .filter(|checkpoint| checkpoint.status.is_waiting())
        .map(|checkpoint| checkpoint.kind)
        .collect();
    assert_eq!(gates, vec![AgentCheckpointKind::Approval]);
    assert_within(&fx, 1, "with the review gated").await;

    answer(&fx, &model).await;
    settle(&fx).await;

    assert_live(&fx, "after the model called its tool").await;
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::ToolCall).await,
        vec![AgentRunEffectStatus::Ready],
        "the tool call went out beside the gated review"
    );
    assert_eq!(
        statuses(&fx, AgentRunEffectKind::GoalEvaluationCall).await,
        vec![AgentRunEffectStatus::Pending]
    );
    assert_within(&fx, 1, "with the tool call out").await;
}

// ---------------------------------------------------------------------------
// A turn of three calls, and where each stands
// ---------------------------------------------------------------------------

/// The three tools the model calls in one turn, in the order it calls them.
const ABC: [&str; 3] = ["a", "b", "c"];

fn tool(name: &str) -> AgentToolId {
    AgentToolId::new(name).expect("the tool id is valid")
}

/// Effect policies under which each of `tools` is a non-idempotent call,
/// and `gated` waits behind an approval.
fn policies(tools: &[&str], gated: Option<&str>) -> AgentEffectPolicies {
    tools
        .iter()
        .fold(AgentEffectPolicies::new(), |policies, name| {
            let spec = AgentEffectSpec::non_idempotent();
            let spec = if gated == Some(*name) {
                spec.with_checkpoint_required()
            } else {
                spec
            };
            policies
                .with_tool_spec(tool(name), spec)
                .expect("the tool spec is valid")
        })
}

/// A world limited to one call at once, whose first turn calls `a`, `b` and
/// `c` under `policies` and whose second proposes. Turn one's calls are
/// committed, and `a` is out.
async fn abc_world(policies: AgentEffectPolicies) -> Fixture {
    let fx = Fixture::with_sink(
        scripted(vec![calling(&ABC), proposing("resolved")]),
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    );
    fx.instantiate_agent().await;
    fx.create_task_with(limited(1)).await;
    settle(&fx).await;
    assert_within(&fx, 1, "with the model call out").await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    answer(&fx, &model).await;
    settle(&fx).await;
    assert_within(&fx, 1, "after the turn committed its calls").await;
    fx
}

/// The effect of turn one's call to `tool`, as the run now holds it.
async fn call_to<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
    tool: &str,
) -> AgentRunEffect {
    of_kind(fx, AgentRunEffectKind::ToolCall)
        .await
        .into_iter()
        .find(|effect| effect.turn == 1 && tool_of(effect) == tool)
        .unwrap_or_else(|| panic!("the run holds a call to {tool}"))
}

/// The statuses of turn one's calls to `tools`, in that order.
async fn statuses_of<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
    tools: &[&str],
) -> Vec<AgentRunEffectStatus> {
    let mut statuses = Vec::with_capacity(tools.len());
    for tool in tools {
        statuses.push(call_to(fx, tool).await.status);
    }
    statuses
}

/// Whether `effect`'s current generation has reached the sink.
fn sent(fx: &Fixture, effect: &AgentRunEffect) -> bool {
    let ticket = effect.dispatch_ticket_id();
    fx.effects
        .dispatched(&run_scope())
        .iter()
        .any(|held| held.effect_id.as_str() == ticket.as_str())
}

/// Whether any generation of `effect` has reached the sink: the sink holds
/// a ticket with its effect id's prefix.
fn ever_sent(fx: &Fixture, effect: &AgentRunEffect) -> bool {
    let prefix = format!("{}#", effect.effect_id.as_str());
    fx.effects
        .dispatched(&run_scope())
        .iter()
        .any(|held| held.effect_id.as_str().starts_with(&prefix))
}

/// Asserts each of `calls` reached the sink once: the sink holds one
/// ticket for it, that of its first generation.
fn assert_each_sent_once(fx: &Fixture, calls: &[AgentRunEffect], at: &str) {
    let sent = fx.effects.dispatched(&run_scope());
    for call in calls {
        let prefix = format!("{}#", call.effect_id.as_str());
        let tickets: Vec<&str> = sent
            .iter()
            .map(|held| held.effect_id.as_str())
            .filter(|ticket| ticket.starts_with(&prefix))
            .collect();
        assert_eq!(
            tickets,
            vec![call.dispatch_ticket_id().as_str()],
            "{at}: the call to {} reached the sink once",
            tool_of(call)
        );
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

/// The command that resolves `checkpoint` with `decision`, under `key`.
fn resolve(
    checkpoint: &HumanCheckpointId,
    key: &str,
    decision: AgentCheckpointDecision,
) -> AgentRunEntityCommand {
    AgentRunEntityCommand::ResolveCheckpoint {
        operation_id: decision_key(key),
        checkpoint_id: checkpoint.clone(),
        resolver: PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "operator".to_string(),
            display_name: None,
        },
        decision: Box::new(decision),
        telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
    }
}

/// An approval of one use, good through `expires_at`.
fn approval(expires_at: u64) -> AgentCheckpointDecision {
    AgentCheckpointDecision::Approval(AgentApprovalDecision::Approve {
        credential_binding: None,
        expires_at: AgentTimestampMillis::new(expires_at),
        allowed_use_count: 1,
    })
}

/// The waiting checkpoint of `kind` that gates `effect`.
fn gate_of(
    state: &AgentLoopState,
    effect: &AgentRunEffect,
    kind: AgentCheckpointKind,
) -> HumanCheckpointId {
    state
        .open_checkpoints()
        .iter()
        .find(|checkpoint| {
            checkpoint.kind == kind
                && checkpoint.bound_effect.effect_id == effect.effect_id
                && checkpoint.status.is_waiting()
        })
        .map(|checkpoint| checkpoint.checkpoint_id.clone())
        .unwrap_or_else(|| panic!("a {kind} checkpoint gates {}", effect.effect_id.as_str()))
}

// ---------------------------------------------------------------------------
// Approved calls first
// ---------------------------------------------------------------------------

/// An approved call goes out before an earlier call of its turn that needs
/// no approval.
///
/// Under a limit of one, `a` is out, `b` waits for a slot and `c` waits
/// behind its approval. `c` is approved while `a` holds the slot: it waits,
/// and holds no slot. When `a` comes back, `c` goes before `b`, because an
/// approval can run out while its call waits.
#[tokio::test]
async fn an_approved_call_goes_before_an_earlier_one_that_needs_none() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    let fx = Box::pin(abc_world(policies(&ABC, Some("c")))).await;
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Ready, Pending, Pending],
        "a went out; b waits for a slot and c for its approval"
    );
    let c = call_to(&fx, "c").await;
    let gate = gate_of(&loop_state(&fx).await, &c, AgentCheckpointKind::Approval);

    let expires_at = fx.clock.load(Ordering::SeqCst) + 1_000_000;
    apply(&fx, resolve(&gate, "approve-c", approval(expires_at))).await;

    let state = loop_state(&fx).await;
    assert!(
        state.grant_for(&call_to(&fx, "c").await).is_some(),
        "c holds its grant"
    );
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Ready, Pending, Pending],
        "approved, c waits for the slot a holds"
    );
    assert_eq!(state.calls_at_once(), 1, "c holds no slot");

    answer(&fx, &call_to(&fx, "a").await).await;
    settle(&fx).await;
    assert_within(&fx, 1, "after a's result").await;
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Succeeded, Pending, Ready],
        "c, approved, went before b"
    );

    answer(&fx, &call_to(&fx, "c").await).await;
    settle(&fx).await;
    assert_within(&fx, 1, "after c's result").await;
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Succeeded, Ready, Succeeded],
        "b went once c came back"
    );
    answer(&fx, &call_to(&fx, "b").await).await;
    settle(&fx).await;
    assert_within(&fx, 1, "after b's result").await;
    assert_completes(&fx).await;
}

/// A registry of the tools the approval world calls: `a` and `b` need no
/// approval, and `c` does.
fn approval_registry() -> AgentToolRegistry {
    let spec = AgentEffectSpec::non_idempotent();
    AgentToolRegistry::new()
        .register(tool_binding_for_spec("a", &spec))
        .expect("a registers")
        .register(tool_binding_for_spec("b", &spec))
        .expect("b registers")
        .register(tool_binding_for_spec("c", &spec).with_checkpoint_required())
        .expect("c registers")
}

/// The approval world over the real dispatch pipeline, under `limit`. The
/// model call has gone out and come back, and turn one's calls are
/// committed: `c` waits behind its approval.
async fn approval_world(limit: Option<u32>) -> AuthorityFixture {
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, calling(&ABC))
            .with_turn_for(2, proposing("resolved")),
        approval_registry(),
        None,
    );
    fx.fx
        .instantiate_agent_with_envelope(fx.envelope.clone())
        .await;
    fx.fx
        .create_task_with(task_definition().with_budgets(AgentBudgetCeilings {
            max_concurrent_effects: limit,
            ..AgentBudgetCeilings::unbounded()
        }))
        .await;
    Box::pin(fx.one_pass()).await;
    assert_eq!(fx.adapter.calls(), 1, "the model was asked once");
    fx
}

/// Approves `c` through its gate, good for a short while from now, and
/// returns when the approval runs out.
async fn approve_c_briefly(fx: &AuthorityFixture) -> u64 {
    let c = call_to(&fx.fx, "c").await;
    let gate = gate_of(&loop_state(&fx.fx).await, &c, AgentCheckpointKind::Approval);
    let expires_at = fx.fx.clock.load(Ordering::SeqCst) + 50;
    let now = fx.fx.now();
    let mut run = fx.fx.run();
    run.recover(now).await.expect("the run recovers");
    Box::pin(run.apply(
        resolve(&gate, "approve-c", approval(expires_at)),
        &fx.fx.router,
        now,
    ))
    .await
    .expect("the approval applies");
    expires_at
}

/// An approval that runs out while its call waits for a slot is refused by
/// the dispatcher once the call goes out, and that ends the run as it ends
/// a run whose approval ran out before its call was sent. The gate is not
/// opened again.
///
/// The limited run approves `c` while `a` holds the slot, and the clock
/// passes the approval before `a` comes back. The control run has no limit:
/// `c` is approved the same way and goes out at once, and the clock passes
/// the approval before the dispatcher reaches it.
#[tokio::test]
async fn an_approval_that_runs_out_while_its_call_waits_ends_the_run_as_a_late_one_does() {
    use AgentRunEffectStatus::{Pending, Ready};
    let waited = Box::pin(approval_world(Some(1))).await;
    assert_eq!(
        statuses_of(&waited.fx, &ABC).await,
        vec![Ready, Pending, Pending]
    );
    assert_within(&waited.fx, 1, "after the turn committed its calls").await;
    let expires_at = Box::pin(approve_c_briefly(&waited)).await;
    let state = loop_state(&waited.fx).await;
    let c = call_to(&waited.fx, "c").await;
    assert!(state.grant_for(&c).is_some(), "c is approved");
    assert_eq!(
        statuses_of(&waited.fx, &ABC).await,
        vec![Ready, Pending, Pending],
        "c waits for the slot a holds"
    );
    assert_within(&waited.fx, 1, "after c's approval").await;
    assert_eq!(waited.tools.invocation_count("a"), 0, "a has not run yet");
    waited.fx.clock.store(expires_at + 1_000, Ordering::SeqCst);
    Box::pin(waited.pump()).await;
    assert_within(&waited.fx, 1, "once the run that waited was pumped").await;

    let late = Box::pin(approval_world(None)).await;
    assert_eq!(
        statuses_of(&late.fx, &ABC).await,
        vec![Ready, Ready, Pending]
    );
    let expires_at = Box::pin(approve_c_briefly(&late)).await;
    late.fx.clock.store(expires_at + 1_000, Ordering::SeqCst);
    Box::pin(late.pump()).await;

    let waited_end = waited.fx.run_snapshot().await.expect("the run exists");
    let late_end = late.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(waited_end.status, AgentRunStatus::Failed);
    assert_eq!(late_end.status, AgentRunStatus::Failed);
    assert_eq!(
        waited_end.terminal_reason, late_end.terminal_reason,
        "the run that waited ends as the late one does"
    );
    match &late_end.terminal_reason {
        Some(AgentRunTerminalReason::EffectFailed {
            effect_id, code, ..
        }) => {
            assert_eq!(effect_id, &c.effect_id, "c's refusal ended the run");
            assert_eq!(code, "checkpoint-grant-expired");
        }
        other => panic!("the run ended on c's refusal, not {other:?}"),
    }
    for (fx, run) in [(&waited, "the run that waited"), (&late, "the late run")] {
        let state = loop_state(&fx.fx).await;
        assert!(
            state
                .open_checkpoints()
                .iter()
                .all(|checkpoint| !checkpoint.status.is_waiting()),
            "{run}: no gate is open again: {:?}",
            state.open_checkpoints()
        );
        assert_eq!(state.pending_checkpoint(), None, "{run}: nothing waits");
        assert_eq!(fx.tools.invocation_count("c"), 0, "{run}: c never ran");
    }
}

// ---------------------------------------------------------------------------
// A call whose outcome is unknown
// ---------------------------------------------------------------------------

/// A call whose outcome is unknown gives its slot to the next call. Sent
/// again after "never executed", it takes its old place in the order and
/// waits for a slot like any other.
#[tokio::test]
async fn an_unknown_outcome_gives_its_slot_to_the_next_call() {
    use AgentRunEffectStatus::{Indeterminate, Pending, Ready, Succeeded};
    let fx = Box::pin(abc_world(policies(&ABC, None))).await;
    let a = call_to(&fx, "a").await;

    record(
        &fx,
        &a,
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await;
    settle(&fx).await;
    assert_within(&fx, 1, "after a's outcome was lost").await;
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Indeterminate, Ready, Pending],
        "a gave its slot to b"
    );

    let park = gate_of(
        &loop_state(&fx).await,
        &a,
        AgentCheckpointKind::IndeterminateEffectReconciliation,
    );
    apply(
        &fx,
        resolve(
            &park,
            "a-not-executed",
            AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::ConfirmedNotExecuted,
            ),
        ),
    )
    .await;
    assert_within(&fx, 1, "after a was found never executed").await;
    assert_ne!(
        call_to(&fx, "a").await.generation,
        a.generation,
        "a is sent again under a new generation"
    );
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Pending, Ready, Pending],
        "a's new generation waits for the slot b holds"
    );

    answer(&fx, &call_to(&fx, "b").await).await;
    settle(&fx).await;
    assert_within(&fx, 1, "after b's result").await;
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Ready, Succeeded, Pending],
        "a went again in its old place, before c"
    );

    for tool in ["a", "c"] {
        answer(&fx, &call_to(&fx, tool).await).await;
        settle(&fx).await;
        assert_within(&fx, 1, &format!("after {tool}'s result")).await;
    }
    assert_completes(&fx).await;
}

// ---------------------------------------------------------------------------
// An end with calls waiting
// ---------------------------------------------------------------------------

/// The model's delegation of `skill`'s work, under `call_id`.
fn delegate(call_id: &str, skill: &str) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(call_id).expect("the call id is valid"),
        delegation_tool_id(),
        json!({ "skill": skill, "input": { "text": "hello" } }),
    )
    .expect("the tool call is bounded")
}

/// A goal world limited to one call at once, whose first turn calls `a`,
/// then `b`, then `last`. Turn one's calls are committed: `a` is out, and
/// the other two wait for a slot.
async fn waiting_world(last: AgentToolCallRequest) -> Fixture {
    let turn = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Two look-ups, and one more call.")
        .with_tool_call(call("a"))
        .with_tool_call(call("b"))
        .with_tool_call(last);
    let fx = Fixture::new(
        scripted(vec![turn, proposing("resolved")])
            .with_a2a_send_executor(SkillNamedExecutor::new()),
    )
    .with_delegation(delegation_config());
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        limited(1),
        goal_spec_draft(goal_spec_with_delegation(), true),
    ))
    .await
    .expect("the goal task creates");
    settle(&fx).await;
    assert_within(&fx, 1, "with the model call out").await;
    let model = the_one(&fx, AgentRunEffectKind::ModelCall, 1).await;
    answer(&fx, &model).await;
    settle(&fx).await;
    assert_within(&fx, 1, "after the turn committed its calls").await;
    fx
}

/// Turn one's call that is out, and the two that wait for a slot.
async fn out_and_waiting(fx: &Fixture) -> (AgentRunEffect, Vec<AgentRunEffect>) {
    let calls: Vec<AgentRunEffect> = loop_state(fx)
        .await
        .effects()
        .iter()
        .filter(|effect| effect.turn == 1 && effect.kind() != AgentRunEffectKind::ModelCall)
        .cloned()
        .collect();
    assert_eq!(
        calls.iter().map(|effect| effect.status).collect::<Vec<_>>(),
        vec![
            AgentRunEffectStatus::Ready,
            AgentRunEffectStatus::Pending,
            AgentRunEffectStatus::Pending
        ],
        "the first call is out, and the other two wait"
    );
    let mut calls = calls.into_iter();
    let out = calls.next().expect("a call is out");
    (out, calls.collect())
}

/// Asserts no call of `waiting` was sent: each is cancelled where it stood,
/// never reached the sink, and a delegation's cell settled failed.
async fn assert_never_sent(fx: &Fixture, waiting: &[AgentRunEffect], at: &str) {
    let state = loop_state(fx).await;
    for unsent in waiting {
        let held = state
            .effects()
            .iter()
            .find(|effect| effect.effect_id == unsent.effect_id)
            .expect("the call is held");
        assert_eq!(
            held.status,
            AgentRunEffectStatus::Cancelled,
            "{at}: the waiting {} was cancelled",
            held.kind()
        );
        assert!(
            !ever_sent(fx, unsent),
            "{at}: no generation of the waiting {} reached the sink",
            held.kind()
        );
        if held.kind() == AgentRunEffectKind::A2aSendCall {
            let cell = state
                .delegations()
                .values()
                .find(|cell| cell.record.effect == held.effect_id)
                .expect("the delegation's cell is held");
            assert!(
                matches!(cell.status, AgentDelegationStatus::Failed { .. }),
                "{at}: the waiting delegation's cell settled failed: {:?}",
                cell.status
            );
        }
    }
}

/// The attempts the run holds reserved.
async fn reserved(fx: &Fixture) -> u64 {
    loop_state(fx).await.budget().reserved_attempts()
}

fn cancel() -> AgentRunEntityCommand {
    AgentRunEntityCommand::Cancel {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Cancellation,
            [TENANT, AGENT, "cancel-1"],
        )
        .expect("the operation id derives"),
        reason: "operator stopped the work".to_string(),
    }
}

/// A cancel with calls waiting for a slot sends none of them. They are
/// cancelled where they stand, and the attempts they reserved are released:
/// only the call that is out keeps its own. A waiting delegation's cell
/// settles failed, as any unsent one's does.
#[tokio::test]
async fn a_cancel_with_calls_waiting_sends_none_of_them() {
    for last in [call("c"), delegate("delegate-1", SKILL)] {
        let fx = Box::pin(waiting_world(last)).await;
        let (out, waiting) = out_and_waiting(&fx).await;

        apply(&fx, cancel()).await;

        assert_eq!(
            standing(&fx).await.0,
            AgentRunStatus::Cancelling,
            "the run waits for the call that is out"
        );
        assert_never_sent(&fx, &waiting, "after the cancel").await;
        assert_eq!(
            reserved(&fx).await,
            u64::from(out.max_attempts),
            "only the call that is out holds attempts"
        );
        assert_within(&fx, 1, "after the cancel").await;

        answer(&fx, &out).await;
        settle(&fx).await;

        assert_eq!(standing(&fx).await.0, AgentRunStatus::Cancelled);
        assert_never_sent(&fx, &waiting, "after the run ended").await;
        assert_eq!(reserved(&fx).await, 0, "nothing holds attempts");
    }
}

/// A call that fails and ends the run, with calls waiting for a slot, sends
/// none of them, as a cancel does.
#[tokio::test]
async fn a_failed_call_with_calls_waiting_sends_none_of_them() {
    for last in [call("c"), delegate("delegate-1", SKILL)] {
        let fx = Box::pin(waiting_world(last)).await;
        let (out, waiting) = out_and_waiting(&fx).await;

        record(
            &fx,
            &out,
            AgentRunEffectOutcome::failed("tool-unavailable", "the tool is down"),
        )
        .await;
        settle(&fx).await;

        assert_eq!(
            standing(&fx).await,
            (AgentRunStatus::Failed, Some("effect-failed".to_string())),
            "the failed call ended the run"
        );
        assert_never_sent(&fx, &waiting, "after the run ended").await;
        assert_eq!(reserved(&fx).await, 0, "nothing holds attempts");
        assert_within(&fx, 1, "after the run ended").await;
    }
}

// ---------------------------------------------------------------------------
// Recovery
// ---------------------------------------------------------------------------

/// A crash in the send step that follows a stored result, before or after
/// it makes the next call `Ready`: recovery sends each call once, and never
/// more than the limit.
///
/// The result is the command's first write, and the send step's transition
/// its second. Lost before that write, the next call is still `Pending`. Lost
/// after it, the call is `Ready` and the sink has not seen it, and the next
/// settle hands it over.
#[tokio::test]
async fn a_crash_between_a_result_and_the_next_send_sends_each_call_once() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    for point in [CrashPoint::BeforeWrite, CrashPoint::AfterWrite] {
        let fx = Box::pin(abc_world(AgentEffectPolicies::default())).await;
        // Read now: once the turn is recorded, the run drops its settled
        // calls.
        let calls = vec![
            call_to(&fx, "a").await,
            call_to(&fx, "b").await,
            call_to(&fx, "c").await,
        ];
        let a = calls[0].clone();
        let outcome = fx.dispatcher.answer(&a).await;

        fx.runs.crash_at(2, point);
        let lost = apply_over(&fx, &fx.router, result_of(&a, outcome)).await;
        fx.runs.assert_crash_fired(2, point);
        fx.runs.survive();

        assert!(
            lost.is_err(),
            "{point:?}: the owner was lost in the send step"
        );
        let b_stood = if point == CrashPoint::AfterWrite {
            Ready
        } else {
            Pending
        };
        assert_eq!(
            statuses_of(&fx, &ABC).await,
            vec![Succeeded, b_stood, Pending],
            "{point:?}: a's result is stored"
        );
        assert!(
            !sent(&fx, &call_to(&fx, "b").await),
            "{point:?}: b has not reached the sink"
        );
        assert_within(&fx, 1, &format!("{point:?}: after the crash")).await;

        settle(&fx).await;
        assert_within(&fx, 1, &format!("{point:?}: after recovery")).await;
        assert_eq!(
            statuses_of(&fx, &ABC).await,
            vec![Succeeded, Ready, Pending],
            "{point:?}: b is out"
        );
        assert!(
            sent(&fx, &call_to(&fx, "b").await),
            "{point:?}: b reached the sink"
        );

        for tool in ["b", "c"] {
            answer(&fx, &call_to(&fx, tool).await).await;
            settle(&fx).await;
            assert_within(&fx, 1, &format!("{point:?}: after {tool}'s result")).await;
        }
        assert_each_sent_once(&fx, &calls, &format!("{point:?}: once the turn is over"));
        assert_completes(&fx).await;
        assert_each_sent_once(&fx, &calls, &format!("{point:?}: once the run is over"));
    }
}

/// Records `a`'s result through a facade lost as soon as the result's write
/// commits, before its own send step. The record then holds the result, the
/// slot is free, `b` and `c` wait, and no facade has the record cached.
async fn store_a_result_alone(fx: &Fixture) {
    use AgentRunEffectStatus::{Pending, Succeeded};
    let a = call_to(fx, "a").await;
    let outcome = fx.dispatcher.answer(&a).await;

    fx.runs.crash_at(1, CrashPoint::AfterWrite);
    let lost = apply_over(fx, &fx.router, result_of(&a, outcome)).await;
    fx.runs.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.runs.survive();

    assert!(lost.is_err(), "the facade was lost after its write");
    assert_eq!(
        statuses_of(fx, &ABC).await,
        vec![Succeeded, Pending, Pending],
        "a's result is stored, and nothing more was sent"
    );
    assert!(!sent(fx, &call_to(fx, "b").await));
    assert_within(fx, 1, "with a's result stored alone").await;
}

/// A run left with a free slot and calls waiting, by a facade that stopped
/// before its send step, sends the next call when a fresh facade settles it
/// with no command, as a passivated run is settled when it is next
/// activated.
///
/// A facade that records a result runs the send step in the same call, so
/// the result is recorded through one lost as soon as its write commits.
/// It starts from the same state as the `BeforeWrite` arm of
/// `a_crash_between_a_result_and_the_next_send_sends_each_call_once`,
/// reached by losing the facade after the result's write rather than at
/// the send step's.
#[tokio::test]
async fn a_passivated_run_sends_its_next_waiting_call_on_a_bare_settle() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    let fx = Box::pin(abc_world(AgentEffectPolicies::default())).await;
    Box::pin(store_a_result_alone(&fx)).await;

    let now = fx.now();
    let mut fresh = fx.run();
    fresh.recover(now).await.expect("the run recovers");
    Box::pin(fresh.settle_side_effects(&fx.router, now))
        .await
        .expect("the run settles");

    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Succeeded, Ready, Pending],
        "the bare settle sent b"
    );
    assert!(sent(&fx, &call_to(&fx, "b").await), "b reached the sink");
    assert_within(&fx, 1, "after the bare settle").await;
    assert_completes(&fx).await;
}

/// The run's stored record: its revision, and its state as JSON.
async fn stored(fx: &Fixture) -> (rakka_persistence::Revision, serde_json::Value) {
    let record = fx
        .runs
        .load(&run_scope().persistence_id())
        .await
        .expect("the run record loads")
        .expect("the run record exists");
    (
        record.revision,
        serde_json::to_value(&record.state).expect("the run state serializes"),
    )
}

/// Two facades run the send step on one record, and the one holding the
/// older record never sends past the limit.
///
/// Three facades recover the record left with `a`'s result stored and `b`
/// and `c` waiting. The first settles and sends `b`. A facade's own settle
/// reads the record again before it decides, so the others hold the older
/// record into their send step the way a replayed result does: the replay
/// is answered from the cached record, and re-drives the settle it owes
/// there. The second does this once `b` is out, and the third once `b` has
/// come back and `c` is out. Each one's write conflicts and changes nothing.
#[tokio::test]
async fn two_facades_never_send_past_the_limit() {
    use AgentRunEffectStatus::{Pending, Ready, Succeeded};
    let fx = Box::pin(abc_world(AgentEffectPolicies::default())).await;
    Box::pin(store_a_result_alone(&fx)).await;
    let a = call_to(&fx, "a").await;
    let replay = result_of(&a, fx.dispatcher.answer(&a).await);

    let now = fx.now();
    let mut first = fx.run();
    first.recover(now).await.expect("the run recovers");
    let mut second = fx.run();
    second.recover(now).await.expect("the run recovers");
    let mut third = fx.run();
    third.recover(now).await.expect("the run recovers");

    Box::pin(first.settle_side_effects(&fx.router, fx.now()))
        .await
        .expect("the first facade settles");
    assert_eq!(
        statuses_of(&fx, &ABC).await,
        vec![Succeeded, Ready, Pending],
        "the first facade sent b"
    );
    assert_within(&fx, 1, "after the first facade sent b").await;

    for (stale, b_first, at) in [
        (&mut second, false, "with b out"),
        (&mut third, true, "with c out"),
    ] {
        if b_first {
            let b = call_to(&fx, "b").await;
            let outcome = fx.dispatcher.answer(&b).await;
            Box::pin(first.apply(result_of(&b, outcome), &fx.router, fx.now()))
                .await
                .expect("b's result applies");
            assert_eq!(
                statuses_of(&fx, &ABC).await,
                vec![Succeeded, Succeeded, Ready],
                "the first facade sent c"
            );
            assert_within(&fx, 1, "after the first facade sent c").await;
        }
        let before = stored(&fx).await;
        let error = Box::pin(stale.apply(replay.clone(), &fx.router, fx.now()))
            .await
            .expect_err("the stale facade's write conflicts");
        assert_eq!(error.code(), "revision-conflict", "{at}: {error:?}");
        assert_within(&fx, 1, &format!("{at}: after the stale send step")).await;
        assert_eq!(
            stored(&fx).await,
            before,
            "{at}: the stale send step changed nothing"
        );
    }

    assert_completes(&fx).await;
}
