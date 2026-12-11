//! An ended run says how it ended (issue #254).
//!
//! The task asks its ended run over the `RunCancel` exchange, and the receipt
//! carries an optional end report: the terminal reason's code and cause, and
//! whether a new run may repeat this one. The flag is one durable fact on the
//! run's loop state, set when the run starts and cleared by a call that is not
//! safe to repeat, a definitive failure that fails the run, a checkpoint that
//! is denied or expires, an abandoned reconciliation, or a cancel. It counts
//! only for a run that a failed call ended: the report of any other end says
//! no.
//!
//! The task sends the ask, and `failed_run_ends_task.rs` covers that side. Here
//! the tests deliver it to the run themselves, through the run entity's
//! `accept`, and read the answer.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use common::*;
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    run_outcome_operation_id, AgentApprovalDecision, AgentBudgetDimension, AgentCheckpointDecision,
    AgentCheckpointSla, AgentEffectPolicies, AgentEffectSpec, AgentEntityAddress,
    AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload, AgentFailureReason,
    AgentModelTurn, AgentOperationId, AgentOperationKind, AgentReconciliationDecision,
    AgentRevisionNumber, AgentRunCancelReceipt, AgentRunCancelRequest, AgentRunEffectOutcome,
    AgentRunEntityCommand, AgentRunStatus, AgentTaskContent, AgentToolCallId, AgentToolCallRequest,
    AgentToolId, InMemoryAgentRunEffectSink, AGENT_RUN_CANCEL_PAYLOAD_TYPE,
    AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentCorrelationId, PrincipalRef};
use rakka_persistence::DurableStateStore;
use serde_json::{json, Value};

const TOOL: &str = "lookup";
const OTHER_TOOL: &str = "charge-card";

fn tool_id(name: &str) -> AgentToolId {
    AgentToolId::new(name).expect("the tool id is valid")
}

fn calling(call: &str, tool: &str) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Calling a tool.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new(call).expect("call id is valid"),
                tool_id(tool),
                json!({ "n": 1 }),
            )
            .expect("the tool call is bounded"),
        )
}

fn result() -> AgentTaskContent {
    AgentTaskContent::inline(json!({ "ok": true })).expect("the result is inline")
}

fn fixture_over(dispatcher: ScriptedDispatcher, policies: AgentEffectPolicies) -> Fixture {
    Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
}

/// One tool call that fails, under the given spec for that tool.
fn failing_tool_fixture(spec: AgentEffectSpec) -> Fixture {
    let dispatcher = ScriptedDispatcher::new()
        .with_turn(calling("call-1", TOOL))
        .with_tool_failure(TOOL, "tool-unavailable", "down");
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(tool_id(TOOL), spec)
        .expect("the tool spec is valid");
    fixture_over(dispatcher, policies)
}

async fn start(fx: &Fixture) {
    fx.instantiate_agent().await;
    fx.create_task().await;
}

fn resolver() -> PrincipalRef {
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

/// Delivers the task's ask to the run and returns the answer's payload.
async fn ask_payload(fx: &Fixture) -> AgentExchangePayload {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let generation = run
        .state()
        .expect("state reads")
        .run()
        .expect("the run accepted")
        .generation;
    let operation = run_outcome_operation_id(&task_scope(), generation).expect("derives");
    let payload = AgentExchangePayload::encode(
        AGENT_RUN_CANCEL_PAYLOAD_TYPE,
        &AgentRunCancelRequest {
            task: task_scope(),
            generation,
            reason: "run-ended".to_string(),
        },
    )
    .expect("encodes");
    let envelope = AgentExchangeEnvelope::new(
        operation.clone(),
        AgentExchangeKind::RunCancel,
        AgentEntityAddress::Task(task_scope()),
        AgentEntityAddress::Run(run_scope()),
        payload,
        AgentCorrelationId::new(operation.as_str()),
        fx.now(),
    )
    .expect("the envelope is valid");
    let reply = run
        .accept(&envelope, &fx.router, fx.now())
        .await
        .expect("the delivery succeeds");
    assert!(reply.result().status().is_accepted(), "the ask is accepted");
    reply.result().payload().clone()
}

async fn ask(fx: &Fixture) -> AgentRunCancelReceipt {
    ask_payload(fx)
        .await
        .decode(AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE)
        .expect("the receipt decodes")
}

#[tokio::test]
async fn an_ended_run_reports_how_it_ended() {
    let fx = failing_tool_fixture(AgentEffectSpec::non_idempotent());
    start(&fx).await;
    fx.pump().await.expect("the run ends");

    let before = fx.run_snapshot().await;
    let receipt = ask(&fx).await;
    let after = fx.run_snapshot().await;

    assert_eq!(receipt.status, AgentRunStatus::Failed);
    let end = receipt.end.expect("an ended run says how");
    assert_eq!(end.code, "effect-failed");
    assert_eq!(end.cause.as_deref(), Some("tool-unavailable"));
    assert!(!end.repeatable, "the default tool spec is not read-only");
    assert_eq!(after, before, "the ask changes nothing about the run");
}

#[tokio::test]
async fn a_run_that_only_read_is_repeatable() {
    let fx = failing_tool_fixture(AgentEffectSpec::read_only());
    start(&fx).await;
    fx.pump().await.expect("the run ends");

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.code, "effect-failed");
    assert!(end.repeatable, "model calls and read-only tools repeat");
}

#[tokio::test]
async fn an_unsafe_call_in_an_earlier_turn_is_remembered() {
    let dispatcher = ScriptedDispatcher::new()
        .with_turn(calling("call-1", OTHER_TOOL))
        .with_turn(calling("call-2", TOOL))
        .with_tool_result(OTHER_TOOL, result())
        .with_tool_failure(TOOL, "tool-unavailable", "down");
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(
            tool_id(OTHER_TOOL),
            AgentEffectSpec::idempotent(1).expect("the spec is valid"),
        )
        .expect("the tool spec is valid")
        .with_tool_spec(tool_id(TOOL), AgentEffectSpec::read_only())
        .expect("the tool spec is valid");
    let fx = fixture_over(dispatcher, policies);
    start(&fx).await;
    fx.pump().await.expect("the run ends");

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.cause.as_deref(), Some("tool-unavailable"));
    assert!(
        !end.repeatable,
        "an idempotent call keyed to this run would run again under a new key"
    );
}

/// The child the run delegated is work outside the run, and a new run would
/// delegate it again. Nothing else differs between the two runs: both fail on
/// the same read-only call, and without the delegation that run is repeatable.
#[tokio::test]
async fn a_run_that_delegated_is_not_repeatable() {
    for delegated in [true, false] {
        let mut dispatcher = ScriptedDispatcher::new();
        if delegated {
            dispatcher = dispatcher.with_turn(common::calling(
                DELEGATION_TOOL,
                json!({ "skill": SKILL, "input": { "text": "hello" } }),
            ));
        }
        let sends = SkillNamedExecutor::new();
        let dispatcher = dispatcher
            .with_turn(calling("call-2", TOOL))
            .with_tool_failure(TOOL, "tool-unavailable", "down")
            .with_a2a_send_executor(sends.clone());
        let policies = AgentEffectPolicies::new()
            .with_tool_spec(tool_id(TOOL), AgentEffectSpec::read_only())
            .expect("the tool spec is valid");
        let fx = fixture_over(dispatcher, policies).with_delegation(delegation_config());
        fx.instantiate_agent().await;
        fx.apply_task_command(goal_task_creation_command(
            task_definition(),
            goal_spec_draft(goal_spec_with_delegation(), true),
        ))
        .await
        .expect("the goal task creates");
        fx.pump().await.expect("the run ends");
        assert_eq!(sends.invocations(), usize::from(delegated));

        let receipt = ask(&fx).await;
        assert_eq!(receipt.status, AgentRunStatus::Failed);
        let end = receipt.end.expect("an ended run says how");
        assert_eq!(end.code, "effect-failed");
        assert_eq!(end.cause.as_deref(), Some("tool-unavailable"));
        assert_eq!(end.repeatable, !delegated, "delegated: {delegated}");
    }
}

#[tokio::test]
async fn a_definitive_failure_is_not_repeatable() {
    let fx = fixture_over(
        ScriptedDispatcher::new().with_turn(calling("call-1", TOOL)),
        AgentEffectPolicies::new()
            .with_tool_spec(tool_id(TOOL), AgentEffectSpec::read_only())
            .expect("the tool spec is valid"),
    );
    start(&fx).await;

    // Answer the model call, then fail the read-only tool definitively.
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the tool call dispatches");
    let effect = run
        .state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.request.tool_call().is_some())
        .expect("the tool effect exists")
        .clone();
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&run_scope())
                .expect("the operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(
                AgentRunEffectOutcome::failed("egress-denied", "the host refused")
                    .with_reason(Some(AgentFailureReason::definitive("egress-denied"))),
            ),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the failure records");

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.code, "effect-failed");
    assert!(
        !end.repeatable,
        "retrying cannot change a definitive answer"
    );
    assert!(end.reason.expect("the reason is carried").is_definitive());
}

fn gated_fixture(sla: Option<AgentCheckpointSla>) -> Fixture {
    let dispatcher = ScriptedDispatcher::new()
        .with_turn(calling("call-1", TOOL))
        .with_tool_result(TOOL, result());
    let mut policies = AgentEffectPolicies::new()
        .with_tool_spec(
            tool_id(TOOL),
            AgentEffectSpec::read_only().with_checkpoint_required(),
        )
        .expect("the tool spec is valid");
    if let Some(sla) = sla {
        policies = policies.with_checkpoint_sla(sla);
    }
    fixture_over(dispatcher, policies)
}

#[tokio::test]
async fn a_denied_call_is_not_repeatable() {
    let fx = gated_fixture(None);
    start(&fx).await;
    fx.pump().await.expect("the run parks on the checkpoint");
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let checkpoint_id = run
        .state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .open_checkpoints()[0]
        .checkpoint_id
        .clone();
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: decision_key("d1"),
            checkpoint_id,
            resolver: resolver(),
            decision: Box::new(AgentCheckpointDecision::Approval(
                AgentApprovalDecision::Deny {
                    reason: "no".to_string(),
                },
            )),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the denial applies");
    fx.pump().await.expect("the denied run winds down");

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.cause.as_deref(), Some("checkpoint-denied"));
    assert!(!end.repeatable, "a person said no");
}

#[tokio::test]
async fn an_expired_approval_is_not_repeatable() {
    let fx = gated_fixture(Some(AgentCheckpointSla {
        due_after_ms: None,
        expire_after_ms: Some(100),
        escalation_target: None,
    }));
    start(&fx).await;
    fx.pump().await.expect("the run parks on the checkpoint");
    fx.clock.fetch_add(1_000, Ordering::SeqCst);
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::FireCheckpointTimers {
            operation_id: decision_key("t1"),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the expiry timer fires");

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.cause.as_deref(), Some("checkpoint-expired"));
    assert!(!end.repeatable, "nobody approved it in time");
}

#[tokio::test]
async fn an_abandoned_call_is_not_repeatable() {
    // A model call is repeatable whatever its class says, so the flag can only
    // be cleared here by the abandonment itself.
    let dispatcher = ScriptedDispatcher::with_adapter(DeterministicModelAdapter::new());
    let policies = AgentEffectPolicies::new()
        .with_model_spec(AgentEffectSpec::non_idempotent())
        .expect("the model spec is valid");
    let fx = fixture_over(dispatcher, policies);
    start(&fx).await;

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the model call dispatches");
    let effect = run
        .state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()[0]
        .clone();
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&run_scope())
                .expect("the operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(AgentRunEffectOutcome::indeterminate(
                "connection-lost",
                "the worker died mid-invocation",
            )),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the ambiguity records");
    let checkpoint_id = run
        .state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .open_checkpoints()[0]
        .checkpoint_id
        .clone();
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: decision_key("d1"),
            checkpoint_id,
            resolver: resolver(),
            decision: Box::new(AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::AbandonAndFail,
            )),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the abandonment applies");

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.cause.as_deref(), Some("reconciliation-abandoned"));
    assert!(!end.repeatable, "the call may have happened");
}

#[tokio::test]
async fn a_spent_budget_names_its_dimension() {
    // Three loop iterations, and a model that never proposes.
    let dispatcher = ScriptedDispatcher::new()
        .with_turn(calling("call-1", TOOL))
        .with_turn(calling("call-2", TOOL))
        .with_turn(calling("call-3", TOOL))
        .with_turn(calling("call-4", TOOL))
        .with_tool_result(TOOL, result());
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(tool_id(TOOL), AgentEffectSpec::read_only())
        .expect("the tool spec is valid");
    let fx = fixture_over(dispatcher, policies);
    start(&fx).await;
    fx.pump().await.expect("the run ends");

    let receipt = ask(&fx).await;
    assert_eq!(receipt.status, AgentRunStatus::Failed);
    let end = receipt.end.expect("an ended run says how");
    assert_eq!(end.code, "budget-exhausted");
    assert_eq!(end.exhausted, Some(AgentBudgetDimension::LoopIterations));
    assert!(!end.repeatable, "only a failed effect is worth repeating");
}

#[tokio::test]
async fn a_run_record_without_the_flag_is_not_repeatable() {
    let fx = failing_tool_fixture(AgentEffectSpec::read_only());
    start(&fx).await;
    fx.pump().await.expect("the run ends");

    // The record an older build wrote: the same run, without the key.
    let id = run_scope().persistence_id();
    let record = fx
        .runs
        .load(&id)
        .await
        .expect("the run record loads")
        .expect("the run record exists");
    let mut encoded = serde_json::to_value(&record.state).expect("encodes");
    let loop_state = encoded
        .pointer_mut("/run/loop_state")
        .and_then(Value::as_object_mut)
        .expect("the loop state is in the record");
    assert!(
        loop_state.remove("repeatable").is_some(),
        "a new run writes the flag"
    );
    let state = serde_json::from_value(encoded).expect("the older record decodes");
    fx.runs
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the rewritten record persists");

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.code, "effect-failed");
    assert!(!end.repeatable, "a missing flag reads as not repeatable");
}

#[tokio::test]
async fn a_live_run_answers_without_an_end() {
    let fx = failing_tool_fixture(AgentEffectSpec::read_only());
    start(&fx).await;
    // Dispatch the first model call and stop: the run is live.
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");

    let payload = ask_payload(&fx).await;
    let receipt_json: Value = serde_json::from_slice(payload.bytes()).expect("the receipt is json");
    assert!(
        receipt_json.get("end").is_none(),
        "no end key while the run is live: {receipt_json}"
    );
    let receipt: AgentRunCancelReceipt = serde_json::from_value(receipt_json).expect("decodes");
    assert!(receipt.end.is_none());
}

#[test]
fn a_receipt_from_an_older_replica_decodes() {
    let older = json!({
        "run": serde_json::to_value(run_scope()).expect("encodes"),
        "status": "failed",
    });
    let receipt: AgentRunCancelReceipt = serde_json::from_value(older).expect("decodes");
    assert_eq!(receipt.status, AgentRunStatus::Failed);
    assert!(receipt.end.is_none());
}

/// Records `outcome` as the result of `effect` on the run.
async fn land(fx: &Fixture, effect: &rakka_agent::AgentRunEffect, outcome: AgentRunEffectOutcome) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&run_scope())
                .expect("the operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(outcome),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the result records");
}

/// Every effect of `kind` the run holds.
async fn effects_of(
    fx: &Fixture,
    kind: rakka_agent::AgentRunEffectKind,
) -> Vec<rakka_agent::AgentRunEffect> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .filter(|effect| effect.kind() == kind)
        .cloned()
        .collect()
}

/// A run whose one turn called two read-only tools. The first call failed, so
/// the run winds down; the second, returned here, is still in flight.
async fn failing_with_a_call_in_flight() -> (Fixture, rakka_agent::AgentRunEffect) {
    let turn = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Two lookups.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-a").expect("call id is valid"),
                tool_id(TOOL),
                json!({ "n": 1 }),
            )
            .expect("the tool call is bounded"),
        )
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-b").expect("call id is valid"),
                tool_id(OTHER_TOOL),
                json!({ "n": 2 }),
            )
            .expect("the tool call is bounded"),
        );
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(tool_id(TOOL), AgentEffectSpec::read_only())
        .expect("the tool spec is valid")
        .with_tool_spec(tool_id(OTHER_TOOL), AgentEffectSpec::read_only())
        .expect("the tool spec is valid");
    let fx = fixture_over(ScriptedDispatcher::new().with_turn(turn), policies);
    start(&fx).await;

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");
    let tools = effects_of(&fx, rakka_agent::AgentRunEffectKind::ToolCall).await;
    assert_eq!(tools.len(), 2, "the turn committed both calls");

    land(
        &fx,
        &tools[0],
        AgentRunEffectOutcome::failed("tool-unavailable", "down"),
    )
    .await;
    assert_eq!(
        fx.run_snapshot()
            .await
            .expect("the run exists")
            .outstanding_effects,
        1,
        "the second call is still in flight"
    );
    (fx, tools[1].clone())
}

#[tokio::test]
async fn a_definitive_failure_arriving_after_the_run_began_to_fail_is_not_repeatable() {
    // The first failure carried no marker, and the second is definitive. The
    // answer must not depend on which landed first.
    let (fx, in_flight) = failing_with_a_call_in_flight().await;
    land(
        &fx,
        &in_flight,
        AgentRunEffectOutcome::failed("egress-denied", "the host refused")
            .with_reason(Some(AgentFailureReason::definitive("egress-denied"))),
    )
    .await;

    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.code, "effect-failed");
    assert!(
        !end.repeatable,
        "a definitive failure clears the flag whenever it lands"
    );
}

#[tokio::test]
async fn a_run_cancelled_while_it_fails_is_not_repeatable() {
    // The cancel keeps the failure as the run's reason, so the flag is all
    // that says a person stopped it. Without the cancel the run is repeatable.
    for cancelled in [true, false] {
        let (fx, in_flight) = failing_with_a_call_in_flight().await;
        if cancelled {
            let mut run = fx.run();
            run.recover(fx.now()).await.expect("the run recovers");
            run.apply(
                AgentRunEntityCommand::Cancel {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::Cancellation,
                        [TENANT, AGENT, "1"],
                    )
                    .expect("the operation id derives"),
                    reason: "operator stopped the run".to_string(),
                },
                &fx.router,
                fx.now(),
            )
            .await
            .expect("the cancel is accepted");
        }
        land(
            &fx,
            &in_flight,
            AgentRunEffectOutcome::failed("tool-unavailable", "down"),
        )
        .await;

        let receipt = ask(&fx).await;
        assert_eq!(receipt.status, AgentRunStatus::Failed);
        let end = receipt.end.expect("an ended run says how");
        assert_eq!(end.code, "effect-failed");
        assert_eq!(end.cause.as_deref(), Some("tool-unavailable"));
        assert_eq!(end.repeatable, !cancelled, "cancelled: {cancelled}");
    }
}

#[tokio::test]
async fn a_definitive_evaluation_failure_the_run_survives_leaves_it_repeatable() {
    // A failed goal evaluation never winds the run down, so it is not a
    // failure of the run: a later, ordinary tool failure ends a run that is
    // still repeatable.
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new().with_turn_for(1, calling("call-1", TOOL)),
    )
    .with_tool_failure(TOOL, "tool-unavailable", "down");
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(tool_id(TOOL), AgentEffectSpec::read_only())
        .expect("the tool spec is valid");
    let fx = fixture_over(dispatcher, policies);
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec_with_evaluator(), true),
    ))
    .await
    .expect("the goal task creates");

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::EvaluateGoal {
            operation_id: rakka_agent::evaluation_operation_id(&run_scope(), "1")
                .expect("the operation id derives"),
            evaluation: Box::new(goal_evaluation_request(AgentRevisionNumber::INITIAL)),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the evaluation commits");
    let evaluations = effects_of(&fx, rakka_agent::AgentRunEffectKind::GoalEvaluationCall).await;
    assert_eq!(evaluations.len(), 1);
    land(
        &fx,
        &evaluations[0],
        AgentRunEffectOutcome::failed("evaluator-refused", "no")
            .with_reason(Some(AgentFailureReason::definitive("evaluator-refused"))),
    )
    .await;
    assert!(
        !fx.run_snapshot()
            .await
            .expect("the run exists")
            .status
            .is_terminal(),
        "the run survives the failed evaluation"
    );

    fx.pump().await.expect("the run ends on its tool");
    let end = ask(&fx).await.end.expect("an ended run says how");
    assert_eq!(end.cause.as_deref(), Some("tool-unavailable"));
    assert!(end.repeatable, "the evaluation did not fail the run");
}
