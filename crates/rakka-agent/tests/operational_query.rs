//! The authoritative operational snapshot and the session view.
//!
//! Specification: section 17.18; scenarios 21 and 56 of section 18, and the
//! projection clause of scenario 57. The snapshot is derived from the durable run record alone and returns the
//! durable state revision it read, so it stays correct — lifecycle, waits,
//! budget, effects, cancellation — when telemetry is sampled, delayed,
//! dropped, or entirely unavailable, and when the entity is passivated
//! (scenario 56). The session view is a projection over it: it joins the
//! decision events a sink retained and the trace segments the durable records
//! carry, and it is explicit about its own freshness rather than degrading
//! the authoritative half (scenario 21).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    agent_operational_snapshot, assemble_agent_session_view, AgentCancellationProgress,
    AgentCheckpoint, AgentCheckpointDecision, AgentCheckpointDecisionOption, AgentCheckpointKind,
    AgentCheckpointSla, AgentCheckpointStatus, AgentDecisionEventSink, AgentDecisionKind,
    AgentEffectGeneration, AgentEffectPolicies, AgentEffectSafetyClass, AgentEffectSpec,
    AgentFailureReason, AgentModelTurn, AgentModelUsage, AgentObservabilityError,
    AgentObservabilityFuture, AgentOperationId, AgentOperationKind, AgentOperationalSnapshot,
    AgentPendingEffectView, AgentReconciliationDecision, AgentRunEffectOutcome,
    AgentRunEffectStatus, AgentRunEntityCommand, AgentRunEntityReply, AgentRunStatus,
    AgentSchemaPolicy, AgentTaskContent, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    AgentUnknownOutcomeEvidence, InMemoryAgentDecisionEventSink, InMemoryAgentRunEffectSink,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentTimestampMillis, PrincipalRef};

mod common;

use common::*;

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
}

fn proposing_turn(answer: &str) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("I have an answer.")
        .with_proposal(
            AgentTaskContent::inline(serde_json::json!({ "answer": answer }))
                .expect("the proposal is inline-bounded"),
        )
        .with_usage(AgentModelUsage {
            input_tokens: 10,
            output_tokens: 5,
            cost_micros: 3,
            ..Default::default()
        })
}

/// A fixture whose tool is checkpoint-required, so the run parks on an
/// approval before the tool may dispatch.
fn checkpointed_fixture() -> Fixture {
    checkpointed_fixture_under(AgentCheckpointSla::default())
}

/// [`checkpointed_fixture`], with the run stamping `sla` onto the checkpoints
/// it opens.
fn checkpointed_fixture_under(sla: AgentCheckpointSla) -> Fixture {
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(
            AgentToolId::new("charge-card").expect("tool id"),
            AgentEffectSpec::non_idempotent().with_checkpoint_required(),
        )
        .expect("the checkpoint-required tool spec is valid")
        .with_checkpoint_sla(sla);
    Fixture::with_sink(
        ScriptedDispatcher::new()
            .with_turn(tool_calling_turn("charge-card"))
            .with_turn(proposing_turn("charged")),
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
}

/// A sink that always refuses: what an unavailable telemetry backend looks
/// like to the session view.
#[derive(Debug)]
struct UnavailableSink;

impl AgentDecisionEventSink for UnavailableSink {
    fn backend_name(&self) -> &'static str {
        "unavailable"
    }

    fn append<'a>(
        &'a self,
        _scope: &'a rakka_agent::AgentRunScope,
        _event: &'a rakka_agent::AgentDecisionEvent,
    ) -> AgentObservabilityFuture<'a, rakka_agent::AgentDecisionWriteStatus> {
        Box::pin(async {
            Err(AgentObservabilityError::Sink {
                code: "unavailable".to_string(),
                message: "the backend is down".to_string(),
            })
        })
    }

    fn read<'a>(
        &'a self,
        _scope: &'a rakka_agent::AgentRunScope,
        _after: u64,
        _limit: usize,
    ) -> AgentObservabilityFuture<'a, rakka_agent::AgentDecisionEventPage> {
        Box::pin(async {
            Err(AgentObservabilityError::Sink {
                code: "unavailable".to_string(),
                message: "the backend is down".to_string(),
            })
        })
    }
}

/// With no telemetry wired at all, the snapshot answers everything scenario 56
/// asks — lifecycle, waits, budget, effects, cancellation — from the durable
/// record, with the revision it read.
#[tokio::test]
async fn the_snapshot_answers_from_durable_state_with_telemetry_unavailable() {
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, tool_calling_turn("lookup"))
            .with_turn_for(2, proposing_turn("resolved")),
    )
    .with_tool_result(
        "lookup",
        AgentTaskContent::inline(serde_json::json!({ "found": true }))
            .expect("the tool result is inline-bounded"),
    );

    let fx = Fixture::new(dispatcher);
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx.pump().await.expect("the loop should run to completion");

    let snapshot = agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists");

    assert!(
        snapshot.revision.get() > 0,
        "an authoritative point read returns its durable revision"
    );
    assert_eq!(snapshot.observed_at, AgentTimestampMillis::new(9_999));
    let run = snapshot.run.as_ref().expect("the run accepted");
    assert_eq!(run.status, AgentRunStatus::Completed);
    assert_eq!(run.turn, 2);
    assert!(
        run.budget.tokens() > 0,
        "the budget consumption is the durable ledger's"
    );
    assert_eq!(snapshot.wait_reason, None);
    assert_eq!(snapshot.next_wake, None);
    assert!(
        snapshot.pending_effects.is_empty(),
        "a completed run holds no unresolved effect"
    );
    assert!(snapshot.open_checkpoints.is_empty());
    assert_eq!(
        snapshot.cancellation,
        AgentCancellationProgress::NotRequested
    );
    assert_eq!(
        snapshot.decision_cursor, 0,
        "an unwired run sequenced no decision events, and the snapshot says so"
    );

    // Deriving again from the same revision yields the same answer: the
    // snapshot is pure over the durable record.
    let again = agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists");
    assert_eq!(again, snapshot);

    // The additive-field compatibility posture the struct's own docs
    // promise: a snapshot serialized before `has_accepted_result` existed
    // still deserializes, loading the field unset — the same rule every
    // other additive field in the family carries.
    let mut before_field = serde_json::to_value(&snapshot).expect("the snapshot serializes");
    before_field
        .as_object_mut()
        .expect("the snapshot serializes as an object")
        .remove("has_accepted_result")
        .expect("the field is present on a current snapshot");
    let decoded: rakka_agent::AgentOperationalSnapshot =
        serde_json::from_value(before_field).expect("a pre-field snapshot still deserializes");
    assert!(
        !decoded.has_accepted_result,
        "a pre-field snapshot loads with the fact unset"
    );

    // The rule reaches the *nested* run projection too: `AgentRunSnapshot` is
    // embedded here, so an operational answer serialized by an older peer is
    // what a reader deserializes. `terminal_at` gets there by being an
    // `Option`, which serde already loads as `None` when the field is absent
    // — this pins that, so narrowing the field later fails here rather than
    // in a rolling update.
    let mut before_terminal_at = serde_json::to_value(&snapshot).expect("the snapshot serializes");
    before_terminal_at
        .get_mut("run")
        .expect("the operational answer carries a run projection")
        .as_object_mut()
        .expect("the run projection serializes as an object")
        .remove("terminal_at")
        .expect("the field is present on a current run projection");
    let decoded: rakka_agent::AgentOperationalSnapshot = serde_json::from_value(before_terminal_at)
        .expect("a pre-field operational snapshot still deserializes");
    assert!(
        decoded
            .run
            .expect("the run projection loads")
            .terminal_at
            .is_none(),
        "a pre-field run projection loads with the stamp unset"
    );
}

/// A run parked behind an approval checkpoint reports the wait, the gated
/// effect with its safety class and grant state, and the checkpoint's bounded
/// resolver requirements.
#[tokio::test]
async fn a_parked_run_reports_its_wait_effects_and_checkpoint() {
    let fx = checkpointed_fixture();
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx.pump().await.expect("the run parks on its checkpoint");

    let snapshot = agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists");

    let run = snapshot.run.as_ref().expect("the run accepted");
    assert_eq!(run.status, AgentRunStatus::WaitingForApproval);
    assert_eq!(
        snapshot.wait_reason.as_deref(),
        Some("waiting-for-approval"),
        "the wait reason is the bounded status label"
    );

    let gated = snapshot
        .pending_effects
        .iter()
        .find(|effect| effect.checkpoint_required)
        .expect("the gated tool effect is pending");
    assert_eq!(gated.status, AgentRunEffectStatus::Pending);
    assert_eq!(
        gated.attempts, 0,
        "a gated effect has never been dispatched"
    );
    assert!(!gated.granted, "no grant exists before the decision");

    assert_eq!(snapshot.open_checkpoints.len(), 1);
    let checkpoint = &snapshot.open_checkpoints[0];
    assert_eq!(checkpoint.kind, AgentCheckpointKind::Approval);
    // Issue #100 ask 2: the checkpoint names the effect it gates, the
    // decisions a resolver may choose, and its summary — so a reader never
    // has to parse the checkpoint id to find the effect.
    assert_eq!(checkpoint.bound_effect.effect_id, gated.effect_id);
    assert_eq!(checkpoint.bound_effect.generation, gated.generation);
    assert_eq!(checkpoint.bound_effect.target, "tool:charge-card");
    assert_eq!(
        checkpoint.bound_effect.safety_class,
        AgentEffectSafetyClass::NonIdempotent
    );
    assert_eq!(
        decision_values(&checkpoint.allowed_decisions),
        ["approve", "deny"]
    );
    assert_eq!(
        checkpoint.summary,
        "Approve tool call charge-card on turn 1"
    );
    assert_eq!(
        snapshot.cancellation,
        AgentCancellationProgress::NotRequested
    );
}

/// The values of a checkpoint's allowed decisions, in the order it lists them.
fn decision_values(options: &[AgentCheckpointDecisionOption]) -> Vec<&str> {
    options.iter().map(|option| option.value.as_str()).collect()
}

/// A fixture whose non-idempotent tool dispatches without a gate, so an
/// ambiguous loss parks the run for reconciliation.
fn reconcilable_fixture() -> Fixture {
    reconcilable_fixture_under(AgentCheckpointSla::default())
}

/// [`reconcilable_fixture`], with the run stamping `sla` onto the checkpoints
/// it opens.
fn reconcilable_fixture_under(sla: AgentCheckpointSla) -> Fixture {
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(
            AgentToolId::new("charge-card").expect("tool id"),
            AgentEffectSpec::non_idempotent(),
        )
        .expect("the tool spec is valid")
        .with_checkpoint_sla(sla);
    Fixture::with_sink(
        ScriptedDispatcher::new()
            .with_turn(tool_calling_turn("charge-card"))
            .with_turn(proposing_turn("charged")),
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
}

/// Drives the run until its tool effect is handed to the sink, then reports
/// the attempt ambiguous, which parks the run `WaitingForReconciliation`.
async fn park_on_reconciliation(fx: &Fixture, outcome: AgentRunEffectOutcome) {
    fx.instantiate_agent().await;
    fx.create_task().await;
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, now)
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");
    let tool_effect = run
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
            operation_id: tool_effect
                .result_operation_id(&run_scope())
                .expect("the operation id derives"),
            effect_id: tool_effect.effect_id.clone(),
            generation: tool_effect.generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(outcome),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the ambiguity records");
}

/// The snapshot a test reads after staging, at a fixed observation time.
async fn snapshot_of(fx: &Fixture) -> rakka_agent::AgentOperationalSnapshot {
    agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists")
}

/// The durable record of the run's one tool effect.
async fn stored_tool_effect(fx: &Fixture) -> rakka_agent::AgentRunEffect {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.request.tool_call().is_some())
        .expect("the tool effect exists")
        .clone()
}

/// Rewrites one field of the stored run record's effect `effect_id`, as an
/// older or newer writer could have left it.
async fn set_effect_field(
    fx: &Fixture,
    effect_id: &rakka_agent_workflow::AgentEffectId,
    field: &str,
    value: serde_json::Value,
) {
    fn rewrite(
        node: &mut serde_json::Value,
        effect_id: &str,
        field: &str,
        value: &serde_json::Value,
    ) -> usize {
        match node {
            serde_json::Value::Object(fields) => {
                // An effect record, not a checkpoint's binding: only the record
                // carries its slot.
                let hit = fields.get("effect_id").and_then(serde_json::Value::as_str)
                    == Some(effect_id)
                    && fields.contains_key("slot");
                if hit {
                    fields.insert(field.to_string(), value.clone());
                }
                usize::from(hit)
                    + fields
                        .values_mut()
                        .map(|child| rewrite(child, effect_id, field, value))
                        .sum::<usize>()
            }
            serde_json::Value::Array(items) => items
                .iter_mut()
                .map(|child| rewrite(child, effect_id, field, value))
                .sum(),
            _ => 0,
        }
    }
    use rakka_persistence::DurableStateStore;
    let id = run_scope().persistence_id();
    let record = fx
        .runs
        .load(&id)
        .await
        .expect("the store loads")
        .expect("the record exists");
    let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
    assert_eq!(
        rewrite(&mut encoded, effect_id.as_str(), field, &value),
        1,
        "exactly one effect record matches"
    );
    let state = serde_json::from_value(encoded).expect("the rewritten state decodes");
    fx.runs
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the rewrite lands");
}

/// Issue #100 ask 1: a parked effect says which tool's call is in doubt, why
/// its outcome is unknown, and when it was handed to the sink — the three
/// facts the record kept and the view used to drop.
#[tokio::test]
async fn a_parked_effect_names_its_target_its_last_error_and_its_hand_off() {
    let fx = reconcilable_fixture();
    park_on_reconciliation(
        &fx,
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await;

    let snapshot = snapshot_of(&fx).await;
    assert_eq!(
        snapshot.run.as_ref().map(|run| run.status),
        Some(AgentRunStatus::WaitingForReconciliation)
    );
    let parked = snapshot
        .pending_effects
        .iter()
        .find(|effect| effect.status == AgentRunEffectStatus::Indeterminate)
        .expect("the ambiguous effect is still reported");
    assert_eq!(parked.target, "tool:charge-card");
    assert_eq!(parked.last_error_code.as_deref(), Some("connection-lost"));
    assert_eq!(
        parked.last_error_reason, None,
        "an indeterminate outcome carries no reason today"
    );
    let handed_off = stored_tool_effect(&fx)
        .await
        .dispatched_at
        .expect("the parked effect was handed to the sink");
    assert_eq!(parked.dispatched_at, Some(handed_off));
}

/// Issue #100 ask 1: the view reports the failure reason the record carries.
/// No path writes one onto a still-pending effect yet (ask 5 will, for an
/// unknown MCP outcome), so the record is rewritten to hold one.
#[tokio::test]
async fn a_pending_effect_reports_the_failure_reason_its_record_carries() {
    let fx = reconcilable_fixture();
    park_on_reconciliation(
        &fx,
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await;
    let parked = stored_tool_effect(&fx).await;
    set_effect_field(
        &fx,
        &parked.effect_id,
        "last_error_reason",
        serde_json::json!({ "code": "mcp-deadline-awaiting-answer" }),
    )
    .await;

    let snapshot = snapshot_of(&fx).await;
    let reported = snapshot
        .pending_effects
        .iter()
        .find(|effect| effect.effect_id == parked.effect_id)
        .expect("the parked effect is reported");
    assert_eq!(
        reported
            .last_error_reason
            .as_ref()
            .map(AgentFailureReason::code),
        Some("mcp-deadline-awaiting-answer")
    );
}

/// Issue #100 ask 2: a reconciliation checkpoint names its effect, offers the
/// full specification 12.5 decision set, and carries its summary.
#[tokio::test]
async fn a_reconciliation_checkpoint_names_its_effect_decisions_and_summary() {
    let fx = reconcilable_fixture();
    park_on_reconciliation(
        &fx,
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await;
    let parked = stored_tool_effect(&fx).await;

    let snapshot = snapshot_of(&fx).await;
    assert_eq!(snapshot.open_checkpoints.len(), 1);
    let checkpoint = &snapshot.open_checkpoints[0];
    assert_eq!(
        checkpoint.kind,
        AgentCheckpointKind::IndeterminateEffectReconciliation
    );
    assert_eq!(checkpoint.bound_effect.effect_id, parked.effect_id);
    assert_eq!(checkpoint.bound_effect.generation, parked.generation);
    assert_eq!(checkpoint.bound_effect.target, "tool:charge-card");
    assert_eq!(
        checkpoint.bound_effect.safety_class,
        AgentEffectSafetyClass::NonIdempotent
    );
    assert_eq!(
        decision_values(&checkpoint.allowed_decisions),
        [
            "confirmed-completed",
            "confirmed-not-executed",
            "compensate",
            "escalate",
            "abandon-and-fail",
        ]
    );
    assert_eq!(
        checkpoint.summary,
        "Reconcile indeterminate tool call charge-card on turn 1"
    );
}

/// Issue #100 asks 1 and 2: the new fields are additive on the wire. The
/// argument digest and credential binding stay off the checkpoint view, and
/// an effect with no error and no hand-off omits those fields.
#[tokio::test]
async fn the_new_view_fields_serialize_additively() {
    let fx = checkpointed_fixture();
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx.pump().await.expect("the run parks on its checkpoint");

    let snapshot = snapshot_of(&fx).await;
    let body = serde_json::to_value(&snapshot).expect("the snapshot serializes");
    let gated = body["pending_effects"]
        .as_array()
        .expect("pending effects serialize as a list")
        .iter()
        .find(|effect| effect["checkpoint_required"] == true)
        .expect("the gated effect serializes");
    assert_eq!(gated["target"], "tool:charge-card");
    for absent in [
        "dispatched_at",
        "last_error_code",
        "last_error_reason",
        "unknown_outcome",
    ] {
        assert!(
            gated.get(absent).is_none(),
            "an effect never handed off and never failed omits {absent}"
        );
    }
    let bound = &body["open_checkpoints"][0]["bound_effect"];
    let mut keys: Vec<&str> = bound
        .as_object()
        .expect("the bound effect serializes as an object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["effect_id", "generation", "safety_class", "target"]);
}

/// Cancellation progress follows section 8.7: an ambiguous consequential
/// effect holds `WaitingForReconciliation` — terminal cancellation is never
/// inferred from acceptance of the request — and only the durably recorded
/// terminal state reports `Completed`.
#[tokio::test]
async fn cancellation_progress_follows_the_durable_record() {
    // Stage scenario 57's shape: a non-idempotent tool attempt reported
    // ambiguous, then a cancellation request.
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new().with_turn_for(1, tool_calling_turn("charge-card")),
    );
    let fx = Fixture::new(dispatcher);
    fx.instantiate_agent().await;
    fx.create_task().await;

    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, now)
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");

    let (effect_id, generation, operation_id) = {
        let state = run.state().expect("state reads");
        let loop_state = state.loop_state().expect("the loop exists");
        let effect = loop_state
            .effects()
            .iter()
            .find(|effect| effect.request.tool_call().is_some())
            .expect("the tool effect exists")
            .clone();
        let operation_id = effect
            .result_operation_id(&run_scope())
            .expect("the operation id derives");
        (effect.effect_id, effect.generation, operation_id)
    };
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id,
            effect_id,
            generation,
            attempt: 1,
            fence: 1,
            outcome: Box::new(rakka_agent::AgentRunEffectOutcome::indeterminate(
                "connection-lost",
                "the worker died mid-invocation",
            )),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the ambiguity records");
    run.apply(
        AgentRunEntityCommand::Cancel {
            operation_id: cancel_operation_id("cancel-1"),
            reason: "operator-requested".to_string(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the cancellation request is accepted");

    let snapshot = agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists");
    assert_eq!(
        snapshot.cancellation,
        AgentCancellationProgress::WaitingForReconciliation,
        "acceptance of the request is not terminal cancellation"
    );
    let ambiguous = snapshot
        .pending_effects
        .iter()
        .find(|effect| effect.status == AgentRunEffectStatus::Indeterminate)
        .expect("the ambiguous effect is reported as indeterminate work");
    assert_eq!(ambiguous.attempts, 1);
}

/// A cancelling run that has proposed a result but not yet had it accepted is
/// still `Requested`, not `Quiesced`: the proposal exchange it owes its task is
/// work the run started that is still resolving (the task may yet accept or
/// reject it), so cancellation progress must read the run's own settlement gate
/// — a pending proposal, not just its effect set (section 8.7).
#[tokio::test]
async fn a_cancelling_run_awaiting_its_proposal_is_still_requested() {
    // The model proposes on its first turn, so the run reaches a pending
    // proposal with no effect left in flight.
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new().with_turn_for(1, proposing_turn("resolved")),
    );
    let fx = Fixture::new(dispatcher);
    fx.instantiate_agent().await;
    fx.create_task().await;

    // Drive the run to the point where it owes its proposal. The proposal is
    // built through the loop and then delivered to the task as an exchange, and
    // in this harness that round-trip is synchronous — so the run is driven
    // under a router with no task route, modelling the real distributed window
    // between the run proposing and the task accepting: the assignment already
    // reached the run when the task was created, delivery of the proposal is
    // left owed, and the proposal stands (`exchange-no-route` is a delivery
    // failure, not a transition failure, so the run does not complete).
    let undelivered = rakka_agent::AgentExchangeRouter::new();
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&undelivered, fx.now())
        .await
        .expect("the model effect dispatches");
    fx.dispatcher
        .drive(&mut run, &undelivered, fx.now())
        .await
        .expect("the model call is answered and the loop settles to its proposal");

    // Precondition: a pending, undelivered proposal on a still-active run, no
    // blocking effect, and no cancellation yet.
    let before = agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        fx.now(),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists");
    assert!(
        before.has_pending_proposal,
        "the run must owe its task a result proposal before it is cancelled"
    );
    assert_eq!(
        before.run.as_ref().map(|run| run.status),
        Some(AgentRunStatus::Running),
        "the run is still active — the proposal was never accepted"
    );
    assert!(before.pending_effects.is_empty(), "no effect is in flight");
    assert_eq!(before.cancellation, AgentCancellationProgress::NotRequested);

    run.apply(
        AgentRunEntityCommand::Cancel {
            operation_id: cancel_operation_id("cancel-proposal"),
            reason: "operator-requested".to_string(),
        },
        &undelivered,
        fx.now(),
    )
    .await
    .expect("the cancellation request is accepted");

    let snapshot = agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        fx.now(),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists");
    assert!(
        snapshot.has_pending_proposal,
        "the proposal still stands after the cancellation request"
    );
    assert_eq!(
        snapshot.cancellation,
        AgentCancellationProgress::Requested,
        "an outstanding proposal is work still resolving, never a quiesced run"
    );
}

/// The session view joins the snapshot with the sink's decision events and is
/// explicit about freshness; a failing sink degrades only the projection half,
/// never the authoritative one.
#[tokio::test]
async fn the_session_view_joins_decisions_and_reports_its_own_lag() {
    let sink = Arc::new(InMemoryAgentDecisionEventSink::new());
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, tool_calling_turn("lookup"))
            .with_turn_for(2, proposing_turn("resolved")),
    )
    .with_tool_result(
        "lookup",
        AgentTaskContent::inline(serde_json::json!({ "found": true }))
            .expect("the tool result is inline-bounded"),
    );

    let fx = Fixture::new(dispatcher).with_decision_events(sink.clone());
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx.pump().await.expect("the loop should run to completion");

    let view = assemble_agent_session_view(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        Some(sink.as_ref()),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the view assembles")
    .expect("the run exists");

    assert!(view.decisions_available);
    assert_eq!(
        view.decision_lag, 0,
        "every sequenced decision is projected"
    );
    let kinds: Vec<AgentDecisionKind> = view.decisions.iter().map(|event| event.kind).collect();
    assert_eq!(
        kinds,
        vec![
            AgentDecisionKind::Continue,
            AgentDecisionKind::CallTools,
            AgentDecisionKind::Continue,
            AgentDecisionKind::SubmitResult,
            AgentDecisionKind::Complete,
        ],
        "the session's decisions are reconstructable in order (scenario 21)"
    );
    assert_eq!(
        view.snapshot.decision_cursor, 5,
        "the durable cursor backs the lag computation"
    );

    // The same view over an unavailable sink: the authoritative half is
    // untouched, and the projection half says exactly what it is missing.
    let degraded = assemble_agent_session_view(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        Some(&UnavailableSink),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the view assembles")
    .expect("the run exists");
    assert!(!degraded.decisions_available);
    assert!(degraded.decisions.is_empty());
    assert_eq!(
        degraded.decision_lag, 5,
        "all five decisions are unprojected"
    );
    assert_eq!(degraded.snapshot, view.snapshot);

    // A hole in the retained stream — the ring dropped an unflushed event —
    // is not an outage: the view shows every decision the sink still retains,
    // resuming past the declared gap, and only the missing one is absent.
    // Blanking the whole view would turn one dropped record into "the sink is
    // down" on every read for the rest of the run's life.
    let holed = Arc::new(InMemoryAgentDecisionEventSink::new());
    for event in sink
        .events(&run_scope())
        .iter()
        .filter(|event| event.sequence != 3)
    {
        holed
            .append(&run_scope(), event)
            .await
            .expect("the holed sink accepts the append");
    }
    let gapped = assemble_agent_session_view(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        Some(holed.as_ref()),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the view assembles")
    .expect("the run exists");
    assert!(
        gapped.decisions_available,
        "a retention hole is a declared loss, not a sink outage"
    );
    assert_eq!(
        gapped
            .decisions
            .iter()
            .map(|event| event.sequence)
            .collect::<Vec<_>>(),
        vec![1, 2, 4, 5],
        "every retained decision is shown; only the hole is absent"
    );
    assert_eq!(gapped.snapshot, view.snapshot);

    // An event whose schema version this binary does not read is never
    // interpreted with guessed semantics: the view treats the sink as
    // unavailable and the authoritative half is untouched, while the replay
    // entry point — the same load path — refuses it outright.
    let written = rakka_agent::AgentDecisionEventVocabulary::default()
        .schema_version()
        .get();
    let current = rakka_agent::AgentRecordKind::DecisionEvent
        .current_schema_version()
        .get();
    let ahead = Arc::new(InMemoryAgentDecisionEventSink::new());
    for (index, event) in sink.events(&run_scope()).iter().enumerate() {
        let event = if index == 1 {
            let mut value = serde_json::to_value(event).expect("the event serializes");
            assert_eq!(
                value["schema_version"],
                serde_json::json!(written),
                "the doctored path must reach the event's schema version"
            );
            value["schema_version"] = serde_json::json!(current + 1);
            serde_json::from_value(value).expect("the doctored event deserializes")
        } else {
            event.clone()
        };
        ahead
            .append(&run_scope(), &event)
            .await
            .expect("the sink accepts the append");
    }
    let refused = assemble_agent_session_view(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        Some(ahead.as_ref()),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the view assembles")
    .expect("the run exists");
    assert!(
        !refused.decisions_available,
        "an event from a newer binary makes the projection unavailable"
    );
    assert!(refused.decisions.is_empty());
    assert_eq!(refused.snapshot, view.snapshot);
    let error = rakka_agent::replay_run_coordination_events(
        Some(ahead.as_ref()),
        &rakka_agent::AgentEntityAddress::Run(run_scope()),
        None,
        16,
        0,
        &AgentSchemaPolicy::default(),
    )
    .await
    .expect_err("the replay refuses an event from a newer binary");
    assert_eq!(error.code(), "schema-version-ahead");
}

fn cancel_operation_id(label: &str) -> rakka_agent::AgentOperationId {
    rakka_agent::AgentOperationId::new(rakka_agent::AgentOperationKind::Command, ["acme", label])
        .expect("the operation id derives")
}

/// Scenarios 21 and 56 under the owner-kill sweep: kill the run's owner at
/// every durable write of the two-turn flow, on both sides of the
/// compare-and-set. However the owner died, the converged authoritative
/// snapshot answers from the durable record alone — nothing wired — and
/// reports exactly the facts the crash-free reference reported: same status,
/// same turn, same settled budget, no residual waits, effects, or
/// checkpoints. The revision is the one durable fact allowed to differ, since
/// recovery legitimately re-drives writes.
#[tokio::test]
async fn the_snapshot_reports_the_reference_facts_after_any_owner_loss() {
    let build = || {
        let dispatcher = ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn_for(1, tool_calling_turn("lookup"))
                .with_turn_for(2, proposing_turn("resolved")),
        )
        .with_tool_result(
            "lookup",
            AgentTaskContent::inline(serde_json::json!({ "found": true }))
                .expect("the tool result is inline-bounded"),
        );
        Fixture::new(dispatcher)
    };

    let reference = build();
    reference.instantiate_agent().await;
    reference.runs.reset_writes();
    reference.create_task().await;
    reference
        .pump()
        .await
        .expect("the reference flow completes");
    let writes = reference.runs.writes();
    assert!(
        writes >= 6,
        "the two-turn flow should make several durable writes, saw {writes}"
    );
    let expected = agent_operational_snapshot(
        &reference.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the point query answers")
    .expect("the run exists");
    let expected_run = expected.run.as_ref().expect("the run accepted");
    let expected_facts = (
        expected_run.status,
        expected_run.turn,
        expected_run.budget.model_calls(),
        expected_run.budget.tokens(),
        expected_run.budget.loop_iterations(),
        expected.decision_cursor,
    );

    rakka_agent::testkit::sweep_crash_points(writes, |nth, point| async move {
        let fx = build();
        fx.instantiate_agent().await;

        fx.runs.crash_at(nth, point);
        fx.create_task().await;
        let _crashed = fx.pump().await;

        // A new owner activates and finds only what was durably committed.
        fx.runs.assert_crash_fired(nth, point);
        fx.runs.survive();
        fx.pump().await.unwrap_or_else(|error| {
            panic!("crash {point:?} at write {nth} did not converge: {error}")
        });

        let snapshot = agent_operational_snapshot(
            &fx.runs,
            &run_scope(),
            &AgentSchemaPolicy::default(),
            AgentTimestampMillis::new(9_999),
        )
        .await
        .expect("the point query answers")
        .expect("the run exists");
        let run = snapshot.run.as_ref().expect("the run accepted");
        assert_eq!(
            (
                run.status,
                run.turn,
                run.budget.model_calls(),
                run.budget.tokens(),
                run.budget.loop_iterations(),
                snapshot.decision_cursor,
            ),
            expected_facts,
            "crash {point:?} at write {nth} changed an authoritative fact"
        );
        assert_eq!(
            snapshot.wait_reason, None,
            "crash {point:?} at write {nth} left a stale wait reason"
        );
        assert_eq!(
            snapshot.next_wake, None,
            "crash {point:?} at write {nth} left a stale wake"
        );
        assert!(
            snapshot.pending_effects.is_empty(),
            "crash {point:?} at write {nth} left an unresolved effect behind"
        );
        assert!(
            snapshot.open_checkpoints.is_empty(),
            "crash {point:?} at write {nth} left a checkpoint open"
        );
        assert_eq!(
            snapshot.cancellation,
            AgentCancellationProgress::NotRequested,
            "crash {point:?} at write {nth} surfaced a cancellation"
        );
    })
    .await;
}

// ---------------------------------------------------------------------------
// Task-scoped operational query (M3)

/// A legitimate epoch-result envelope for one admitted wake.
fn epoch_result_envelope(
    binding: &rakka_agent::AgentWakeBinding,
    status: rakka_agent::AgentTaskStatus,
) -> rakka_agent::AgentExchangeEnvelope {
    let epoch_task =
        rakka_agent::epoch_task_id_for_wake(binding.wake_id()).expect("the epoch derives");
    let epoch_scope =
        rakka_agent::AgentTaskScope::new(tenant(), epoch_task.clone()).expect("the scope is valid");
    let operation_id =
        rakka_agent::epoch_result_operation_id(&tenant(), &goal_id(), binding.wake_id())
            .expect("the operation id derives");
    let result = rakka_agent::AgentEpochResult {
        wake: binding.wake_id().clone(),
        task: epoch_task,
        status,
        consumed: rakka_agent::AgentBudgetConsumption::zero(),
        result_digest: None,
        verdict: None,
    };
    rakka_agent::AgentExchangeEnvelope::new(
        operation_id.clone(),
        rakka_agent::AgentExchangeKind::EpochResult,
        rakka_agent::AgentEntityAddress::Task(epoch_scope),
        rakka_agent::AgentEntityAddress::Task(task_scope()),
        rakka_agent::AgentExchangePayload::encode(
            rakka_agent::AGENT_EPOCH_RESULT_PAYLOAD_TYPE,
            &result,
        )
        .expect("the payload encodes"),
        rakka_agent_workflow::AgentCorrelationId::new(operation_id.as_str()),
        AgentTimestampMillis::new(9_000),
    )
    .expect("the envelope builds")
}

/// The M3 operational facts, answered from the durable task record alone —
/// no entity is resident when the query runs, which is exactly the
/// passivated case — and the "next wake" joined purely from the wake-timer
/// store's state.
#[tokio::test]
async fn the_task_snapshot_answers_the_continuous_checklist_while_passivated() {
    use rakka_agent::ScheduleRevision;

    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;

    // One occurrence admits and attaches its epoch; a second coalesces
    // behind it.
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    fx.apply_task_command(
        rakka_agent::wake_admission_command(first.clone()).expect("the command derives"),
    )
    .await
    .expect("the first admission applies");
    let second = scheduled_wake_binding(10, ScheduleRevision::INITIAL);
    fx.apply_task_command(
        rakka_agent::wake_admission_command(second.clone()).expect("the command derives"),
    )
    .await
    .expect("the second delivery coalesces");

    // Every entity store built by the fixture was dropped after its call:
    // the answer below is derived from the durable record alone.
    let snapshot = rakka_agent::agent_task_operational_snapshot(
        &fx.tasks,
        &task_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(9_999),
    )
    .await
    .expect("the point query answers")
    .expect("the root exists");
    assert_eq!(snapshot.observed_at, AgentTimestampMillis::new(9_999));
    assert!(!snapshot.has_accepted_result);
    let task = snapshot.task.as_ref().expect("the root is created");
    let wake = task.wake.as_ref().expect("the goal has a wake view");
    assert_eq!(wake.schedule_revision, ScheduleRevision::INITIAL);
    assert_eq!(wake.active, vec![first.wake_id().clone()]);
    assert_eq!(wake.pending, vec![second.wake_id().clone()]);
    assert_eq!(wake.counters.admitted, 1);
    assert_eq!(wake.counters.coalesced, 1);
    let (epoch_task, epoch_run) = epoch_scopes_for(first.wake_id());
    assert_eq!(
        wake.epochs,
        vec![rakka_agent::AgentEpochRef {
            task: epoch_task.task().clone(),
            run: epoch_run.run().clone(),
        }],
        "the active occurrence's epoch is the view's epoch"
    );
    let lifecycle = wake.lifecycle.as_ref().expect("the lifecycle view rides");
    assert_eq!(
        lifecycle.status(),
        rakka_agent::AgentGoalLifecycleStatus::Active
    );
    assert_eq!(lifecycle.consecutive_failures(), 0);

    // The epoch fails: the streak, the backoff, and the parked backoff
    // re-wake all surface in the same one-read answer.
    let mut root = rakka_agent::AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone());
    root.recover(fx.now()).await.expect("the root recovers");
    let reply = root
        .accept(
            &epoch_result_envelope(&first, rakka_agent::AgentTaskStatus::Failed),
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the result is answered");
    assert!(reply.result().is_accepted());
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");
    drop(root);

    let snapshot = rakka_agent::agent_task_operational_snapshot(
        &fx.tasks,
        &task_scope(),
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(10_000),
    )
    .await
    .expect("the point query answers")
    .expect("the root exists");
    assert_eq!(snapshot.owed_history, 0, "the settle pass flushed history");
    let task = snapshot.task.as_ref().expect("the root is created");
    let wake = task.wake.as_ref().expect("the goal has a wake view");
    assert!(wake.active.is_empty(), "the failed wake released");
    assert_eq!(wake.pending, vec![second.wake_id().clone()]);
    assert!(wake.epochs.is_empty());
    let lifecycle = wake.lifecycle.as_ref().expect("the lifecycle view rides");
    assert_eq!(lifecycle.consecutive_failures(), 1);
    let until = lifecycle.backoff_until().expect("the backoff is in force");
    let slot = lifecycle
        .rewakes()
        .backoff
        .expect("the backoff re-wake is owed");
    assert!(slot.parked, "the settle pass parked it durably");
    assert_eq!(slot.due_at, until);

    // "Next wake" joins from the wake-timer store: the parked backoff
    // re-wake is the earliest pending entry for this task.
    let mut scanner = fx.wake_scanner();
    let timer_state = scanner
        .timers_mut()
        .recover(AgentTimestampMillis::new(0))
        .await
        .expect("the timer store recovers")
        .clone();
    let (next_wake, next_due) =
        rakka_agent::next_pending_wake_for_task(&timer_state, &tenant(), task_scope().task())
            .expect("the parked re-wake is pending");
    assert_eq!(next_due, until);
    assert!(
        next_wake.as_str().starts_with("wake-"),
        "the joined id is a derived wake identity"
    );

    // A scope that was never created answers `None`, not an error.
    let absent = rakka_agent::AgentTaskScope::new(
        tenant(),
        rakka_agent::AgentTaskId::new("task-operational-query-absent").expect("the id is valid"),
    )
    .expect("the scope is valid");
    assert!(rakka_agent::agent_task_operational_snapshot(
        &fx.tasks,
        &absent,
        &AgentSchemaPolicy::default(),
        AgentTimestampMillis::new(10_001),
    )
    .await
    .expect("the point query answers")
    .is_none());
}

/// A blocked task whose dependency registration never settled is the documented
/// stuck-dependency struggle signal
/// ([specification 17.13](../../../docs/plans/rakka-agent/spec.md)) — but only
/// once it has stayed that way. A registration is normally outstanding for the
/// length of one settle pass, so a threshold-free derivation would report every
/// freshly blocked task as stuck the instant it committed.
#[tokio::test]
async fn a_stuck_dependency_reports_only_after_the_edge_has_actually_stalled() {
    use rakka_agent::{
        agent_task_operational_snapshot, agent_task_struggle_signals, AgentStrugglePolicy,
        AgentStruggleSignalKind, AgentTaskDependencyDeclaration, AgentTaskEntityCommand,
        AgentTaskStatus,
    };

    let fx = Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new(),
    ));
    fx.instantiate_agent().await;

    // Created *with* an upstream that does not exist, so the task is born
    // blocked and its registration exchange stays outstanding forever — which
    // is exactly the shape a never-created upstream leaves behind.
    fx.apply_task_command(AgentTaskEntityCommand::Create {
        operation_id: rakka_agent::AgentOperationId::new(
            rakka_agent::AgentOperationKind::TaskCreation,
            [tenant().as_str(), "ticket-1", "1"],
        )
        .expect("the operation id derives"),
        creation: Box::new(rakka_agent::AgentTaskCreation {
            definition: task_definition(),
            input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: Some(agent_id()),
            team: None,
            goal: None,
            goal_mode: Default::default(),
            goal_spec: None,
            parent: None,
            dependencies: vec![AgentTaskDependencyDeclaration::new(
                rakka_agent::AgentTaskId::new("never-created").expect("the task id is valid"),
            )],
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    })
    .await
    .expect("the dependent task creates");
    let _ = fx.settle_task_at(&task_scope()).await;

    let snapshot = agent_task_operational_snapshot(
        &fx.tasks,
        &task_scope(),
        &AgentSchemaPolicy::default(),
        fx.now(),
    )
    .await
    .expect("the task snapshot reads")
    .expect("the task exists");
    assert_eq!(
        snapshot.task.as_ref().expect("the task").status,
        AgentTaskStatus::Blocked,
        "the late edge demoted the task"
    );

    // Under the default threshold the edge is young, so nothing is reported —
    // the signal is not just "an unsettled registration exists".
    let quiet = agent_task_struggle_signals(&snapshot, &AgentStrugglePolicy::new());
    assert!(
        quiet.is_empty(),
        "a registration younger than the stall threshold is not a struggle: {quiet:?}"
    );

    // With the threshold at zero — an operator who wants every outstanding edge
    // — the same snapshot reports it, so the derivation reads the edge and not
    // merely the clock.
    let mut eager = AgentStrugglePolicy::new();
    eager.dependency_stall_millis = 0;
    let reported = agent_task_struggle_signals(&snapshot, &eager);
    assert_eq!(
        reported
            .iter()
            .map(|signal| signal.kind)
            .collect::<Vec<_>>(),
        vec![AgentStruggleSignalKind::StuckDependency],
        "the stalled edge is the signal: {reported:?}"
    );

    // Deriving twice from the same snapshot gives the same answer: these are
    // projections, and they observe nothing they could change.
    assert_eq!(reported, agent_task_struggle_signals(&snapshot, &eager));
}

/// A moderated conversation parked at its round ceiling names no next speaker,
/// so nothing can advance it but the moderator's early end — the moderation
/// exhaustion signal. Like every struggle signal it is a read-time projection:
/// the conversation stays `Active` and nothing about it changes.
#[tokio::test]
async fn moderation_exhaustion_reports_a_conversation_nothing_can_advance() {
    use rakka_agent::{
        agent_conversation_struggle_signals, AgentConversationCompletionRule,
        AgentConversationCreation, AgentConversationEntityCommand, AgentConversationId,
        AgentConversationMode, AgentConversationScope, AgentConversationStatus, AgentId,
        AgentModerationPolicy, AgentRevisionNumber, AgentStrugglePolicy, AgentStruggleSignalKind,
        AgentTaskId,
    };

    let fx = Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new(),
    ));
    let conversation = AgentConversationId::new("panel").expect("the conversation id is valid");
    let scope = AgentConversationScope::new(tenant(), conversation.clone()).expect("the scope");
    let agent = |name: &str| AgentId::new(name).expect("the agent id is valid");
    // The turn door reads the speaker's definition, so the roster's members
    // are instantiated with the `Moderation` capability their turns spend.
    fx.instantiate_conversation_participants(&["moderator", "p1"])
        .await;

    // One round, one turn: the ceiling is reached the moment that turn lands,
    // and `ModeratorDecides` parks rather than completing.
    let policy = AgentModerationPolicy::new(AgentRevisionNumber::INITIAL)
        .with_max_rounds(1)
        .with_max_turns_per_round(1);
    fx.apply_conversation_command_at(
        &scope,
        AgentConversationEntityCommand::Create {
            operation_id: rakka_agent::conversation_create_operation_id(&tenant(), &conversation)
                .expect("the operation id derives"),
            creation: Box::new(AgentConversationCreation {
                moderator: agent("moderator"),
                participants: vec![agent("p1")],
                mode: AgentConversationMode::RoundRobin,
                completion: AgentConversationCompletionRule::ModeratorDecides,
                policy,
                task: AgentTaskId::new("debate-task").expect("the task id is valid"),
                tokens: None,
                max_wall_clock_millis: None,
                transcript_ref: None,
            }),
        },
    )
    .await
    .expect("the conversation creates");

    let opening = fx
        .conversation_snapshot_at(&scope)
        .await
        .expect("the conversation snapshots");
    assert!(
        agent_conversation_struggle_signals(&opening, &AgentStrugglePolicy::new(), fx.now())
            .is_empty(),
        "a conversation with a live speaker is not exhausted"
    );

    fx.apply_conversation_command_at(
        &scope,
        AgentConversationEntityCommand::SubmitTurn {
            operation_id: rakka_agent::conversation_turn_operation_id(
                &tenant(),
                &conversation,
                0,
                0,
                &agent("p1"),
                &rakka_agent::conversation_turn_content_digest("a position", None),
            )
            .expect("the operation id derives"),
            submit: Box::new(rakka_agent::AgentConversationTurnSubmit {
                round: 0,
                turn: 0,
                participant: agent("p1"),
                body: "a position".to_string(),
                direction: None,
                usage: rakka_agent::AgentBudgetConsumption::zero(),
            }),
        },
    )
    .await
    .expect("the only admissible turn records");

    let parked = fx
        .conversation_snapshot_at(&scope)
        .await
        .expect("the conversation snapshots");
    assert_eq!(
        parked.status,
        AgentConversationStatus::Active,
        "the ceiling parks the cursor; it does not terminalize"
    );
    assert!(
        parked.current_speaker.is_none(),
        "a parked cursor names no next speaker"
    );

    let signals =
        agent_conversation_struggle_signals(&parked, &AgentStrugglePolicy::new(), fx.now());
    assert_eq!(
        signals.iter().map(|signal| signal.kind).collect::<Vec<_>>(),
        vec![AgentStruggleSignalKind::ModerationExhaustion],
        "a conversation nothing can advance is reported: {signals:?}"
    );

    // The projection changed nothing it observed.
    let after = fx
        .conversation_snapshot_at(&scope)
        .await
        .expect("the conversation snapshots");
    assert_eq!(parked, after, "a struggle signal mutates nothing");
}

/// Issue #100 ask 5: a park that carries a reason and evidence reports both
/// on the pending effect, and the evidence serializes additively.
#[tokio::test]
async fn a_parked_effect_reports_what_is_known_about_its_unknown_outcome() {
    let fx = reconcilable_fixture();
    park_on_reconciliation(
        &fx,
        AgentRunEffectOutcome::indeterminate("mcp-outcome-unknown", "the answer was lost")
            .with_reason(AgentFailureReason::new("mcp-deadline-awaiting-answer"))
            .with_evidence(Some(AgentUnknownOutcomeEvidence::new(
                Some(AgentTimestampMillis::new(4_242)),
                true,
            ))),
    )
    .await;

    let snapshot = snapshot_of(&fx).await;
    let parked = snapshot
        .pending_effects
        .iter()
        .find(|effect| effect.status == AgentRunEffectStatus::Indeterminate)
        .expect("the ambiguous effect is reported");
    assert_eq!(
        parked.last_error_code.as_deref(),
        Some("mcp-outcome-unknown")
    );
    assert_eq!(
        parked
            .last_error_reason
            .as_ref()
            .map(AgentFailureReason::code),
        Some("mcp-deadline-awaiting-answer")
    );
    assert_eq!(
        parked.unknown_outcome,
        Some(AgentUnknownOutcomeEvidence::new(
            Some(AgentTimestampMillis::new(4_242)),
            true
        ))
    );
    let body = serde_json::to_value(parked).expect("the view serializes");
    assert_eq!(
        body["unknown_outcome"],
        serde_json::json!({"sent_at": 4_242, "cancellation_issued": true})
    );
    assert_eq!(
        &serde_json::from_value::<AgentPendingEffectView>(body).expect("the view decodes"),
        parked,
        "the view round-trips with its evidence"
    );
}

/// Issue #100 ask 5: a `ConfirmedNotExecuted` decision mints a new
/// generation, and the new generation does not inherit the superseded
/// generation's evidence — it has not been sent.
#[tokio::test]
async fn a_redispatch_does_not_inherit_the_superseded_generations_evidence() {
    let fx = reconcilable_fixture();
    park_on_reconciliation(
        &fx,
        AgentRunEffectOutcome::indeterminate("mcp-outcome-unknown", "the answer was lost")
            .with_reason(AgentFailureReason::new("mcp-deadline-awaiting-answer"))
            .with_evidence(Some(AgentUnknownOutcomeEvidence::new(
                Some(AgentTimestampMillis::new(4_242)),
                true,
            ))),
    )
    .await;
    let checkpoint_id = snapshot_of(&fx).await.open_checkpoints[0]
        .checkpoint_id
        .clone();

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &agent_scope(),
                "not-executed",
            )
            .expect("the decision key derives"),
            checkpoint_id,
            resolver: PrincipalRef {
                principal_type: "user".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            decision: Box::new(AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::ConfirmedNotExecuted,
            )),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the reconciliation applies");

    let redispatched = stored_tool_effect(&fx).await;
    assert_eq!(redispatched.generation, AgentEffectGeneration::FIRST.next());
    assert_eq!(redispatched.unknown_outcome, None);
    assert_eq!(redispatched.last_error_reason, None);
}

// ---------------------------------------------------------------------------
// `next_wake` names only a deadline a timer will act on (issue #127).
// ---------------------------------------------------------------------------

/// An SLA that sets both deadlines: due a second after the checkpoint opens,
/// expired five seconds after, escalated to `target` when one is given.
fn both_deadlines(target: Option<&str>) -> AgentCheckpointSla {
    AgentCheckpointSla {
        due_after_ms: Some(1_000),
        expire_after_ms: Some(5_000),
        escalation_target: target.map(str::to_string),
    }
}

/// Instantiates the agent, creates the task, and pumps the run until it parks
/// on its approval.
async fn park_on_approval(fx: &Fixture) {
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx.pump().await.expect("the run parks on its checkpoint");
}

/// The snapshot, observed at the fixture's clock.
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

/// The checkpoints the stored run record holds.
async fn stored_checkpoints(fx: &Fixture) -> Vec<AgentCheckpoint> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .open_checkpoints()
        .to_vec()
}

/// Asserts every checkpoint view carries `due_at` and `expires_at` exactly as
/// the stored record holds them: only `next_wake` passes over a deadline no
/// timer acts on.
async fn assert_views_carry_the_record(fx: &Fixture, snapshot: &AgentOperationalSnapshot) {
    let stored = stored_checkpoints(fx).await;
    for view in &snapshot.open_checkpoints {
        let held = stored
            .iter()
            .find(|held| held.checkpoint_id == view.checkpoint_id)
            .expect("each view names a stored checkpoint");
        assert_eq!(
            (view.due_at, view.expires_at),
            (held.due_at, held.expires_at),
            "{}: the view carries the record's deadlines",
            view.checkpoint_id.as_str()
        );
    }
}

/// Applies the run's checkpoint timer command at exactly `at`, under `key`.
async fn fire_checkpoint_timers_at(
    fx: &Fixture,
    at: AgentTimestampMillis,
    key: &str,
) -> AgentRunEntityReply {
    fx.clock.store(at.as_millis(), Ordering::SeqCst);
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::FireCheckpointTimers {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &agent_scope(),
                key,
            )
            .expect("the timer key derives"),
        },
        &fx.router,
        now,
    )
    .await
    .expect("the timer command applies")
}

/// Escalation spends a checkpoint's due time, and `next_wake` stops reporting
/// it. After the timer escalates an approval, `next_wake` is the approval's
/// expiry, not the due time that has passed. A person's `Escalate`, which only
/// a reconciliation checkpoint takes, spends it the same way; the run writes
/// no expiry onto that kind, so `next_wake` is then `None`. Either way the
/// view keeps the due time as the record holds it.
#[tokio::test]
async fn next_wake_drops_a_due_time_after_escalation() {
    // The timer escalates an approval.
    let fx = checkpointed_fixture_under(both_deadlines(Some("ops-oncall")));
    park_on_approval(&fx).await;
    let parked = snapshot_now(&fx).await;
    assert_eq!(parked.open_checkpoints.len(), 1);
    let view = &parked.open_checkpoints[0];
    let due = view.due_at.expect("the SLA stamped a due time");
    let expires = view.expires_at.expect("the SLA stamped an expiry");
    assert_eq!(parked.next_wake, Some(due));

    let reply = fire_checkpoint_timers_at(&fx, due, "timer-due").await;
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "{reply:?}"
    );
    let escalated = snapshot_now(&fx).await;
    let view = &escalated.open_checkpoints[0];
    assert_eq!(view.status, AgentCheckpointStatus::Escalated);
    assert_eq!(
        (view.due_at, view.expires_at),
        (Some(due), Some(expires)),
        "the view keeps the spent due time"
    );
    assert_views_carry_the_record(&fx, &escalated).await;
    assert_eq!(
        escalated.next_wake,
        Some(expires),
        "the past due time is not reported once the timer escalated"
    );

    // A person escalates a reconciliation checkpoint after its due time
    // passed, before any timer fired.
    let fx = reconcilable_fixture_under(both_deadlines(Some("ops-oncall")));
    park_on_reconciliation(
        &fx,
        AgentRunEffectOutcome::indeterminate("connection-lost", "the worker died mid-invocation"),
    )
    .await;
    let parked = snapshot_now(&fx).await;
    assert_eq!(parked.open_checkpoints.len(), 1);
    let view = &parked.open_checkpoints[0];
    assert_eq!(
        view.kind,
        AgentCheckpointKind::IndeterminateEffectReconciliation
    );
    let due = view.due_at.expect("the SLA stamped a due time");
    assert_eq!(
        view.expires_at, None,
        "the run writes no expiry onto a reconciliation checkpoint"
    );
    assert_eq!(parked.next_wake, Some(due));
    let checkpoint_id = view.checkpoint_id.clone();

    fx.clock.store(due.as_millis() + 1, Ordering::SeqCst);
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &agent_scope(),
                "escalate",
            )
            .expect("the decision key derives"),
            checkpoint_id,
            resolver: PrincipalRef {
                principal_type: "user".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            decision: Box::new(AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::Escalate,
            )),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
        &fx.router,
        now,
    )
    .await
    .expect("the escalation applies");
    let escalated = snapshot_now(&fx).await;
    let view = &escalated.open_checkpoints[0];
    assert_eq!(view.status, AgentCheckpointStatus::Escalated);
    assert_eq!(view.due_at, Some(due), "the view keeps the spent due time");
    assert_views_carry_the_record(&fx, &escalated).await;
    assert_eq!(
        escalated.next_wake, None,
        "the past due time is not reported once a person escalated, and no expiry is left"
    );
}

/// The run stamps a due time whenever the SLA sets one, with or without an
/// escalation target, but the timer escalates only toward a target. With
/// none, `next_wake` is the expiry from the start: the due time is never
/// reported, before or after it passes, and a timer at it changes nothing.
#[tokio::test]
async fn next_wake_ignores_a_due_time_with_no_escalation_target() {
    let fx = checkpointed_fixture_under(both_deadlines(None));
    park_on_approval(&fx).await;
    let parked = snapshot_now(&fx).await;
    assert_eq!(parked.open_checkpoints.len(), 1);
    let view = &parked.open_checkpoints[0];
    let due = view
        .due_at
        .expect("the run stamps the due time without a target");
    let expires = view.expires_at.expect("the SLA stamped an expiry");
    assert!(due < expires);
    assert_views_carry_the_record(&fx, &parked).await;
    assert_eq!(
        parked.next_wake,
        Some(expires),
        "a due time with no target escalates nothing, so it is not reported"
    );

    let before = stored_checkpoints(&fx).await;
    let reply = fire_checkpoint_timers_at(&fx, due, "timer-due").await;
    assert!(
        matches!(reply, AgentRunEntityReply::Unchanged { .. }),
        "{reply:?}"
    );
    assert_eq!(
        stored_checkpoints(&fx).await,
        before,
        "a timer at the due time changes nothing"
    );
    let overdue = snapshot_now(&fx).await;
    assert!(overdue.observed_at > due);
    assert_eq!(
        overdue.next_wake,
        Some(expires),
        "the passed due time is still not reported"
    );
}

/// A deadline that has passed but that no timer has fired yet is still the
/// run's next wake: the next timer acts on it.
#[tokio::test]
async fn next_wake_reports_a_deadline_that_has_passed_but_not_fired() {
    let fx = checkpointed_fixture_under(both_deadlines(Some("ops-oncall")));
    park_on_approval(&fx).await;
    let view = snapshot_now(&fx).await.open_checkpoints[0].clone();
    let due = view.due_at.expect("the SLA stamped a due time");
    let expires = view.expires_at.expect("the SLA stamped an expiry");

    fx.clock.store(due.as_millis() + 100, Ordering::SeqCst);
    let overdue = snapshot_now(&fx).await;
    assert!(overdue.observed_at > due);
    assert_eq!(
        overdue.open_checkpoints[0].status,
        AgentCheckpointStatus::Open
    );
    assert_eq!(
        overdue.next_wake,
        Some(due),
        "an escalation no timer fired is still reported"
    );

    let late = AgentTimestampMillis::new(due.as_millis() + 200);
    let reply = fire_checkpoint_timers_at(&fx, late, "timer-late").await;
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "{reply:?}"
    );
    fx.clock.store(expires.as_millis() + 100, Ordering::SeqCst);
    let expired = snapshot_now(&fx).await;
    assert!(expired.observed_at > expires);
    assert_eq!(
        expired.open_checkpoints[0].status,
        AgentCheckpointStatus::Escalated
    );
    assert_eq!(
        expired.next_wake,
        Some(expires),
        "an expiry no timer fired is still reported"
    );
}

/// The run-level tie: the run's timer command at `next_wake` changes the
/// stored record, and once `next_wake` is `None`, the timer at any later time
/// changes none of the checkpoints. Walked for each shape of SLA, from the
/// park until nothing is left to wake on, with the views checked against the
/// record at every step.
#[tokio::test]
async fn the_timer_at_next_wake_changes_the_record() {
    let slas = [
        both_deadlines(Some("ops-oncall")),
        both_deadlines(None),
        AgentCheckpointSla {
            due_after_ms: Some(1_000),
            expire_after_ms: None,
            escalation_target: Some("ops-oncall".to_string()),
        },
        AgentCheckpointSla {
            due_after_ms: Some(1_000),
            expire_after_ms: None,
            escalation_target: None,
        },
        AgentCheckpointSla {
            due_after_ms: None,
            expire_after_ms: Some(5_000),
            escalation_target: None,
        },
    ];
    for sla in slas {
        let fx = checkpointed_fixture_under(sla.clone());
        park_on_approval(&fx).await;
        let mut woken = 0;
        loop {
            let snapshot = snapshot_now(&fx).await;
            assert_views_carry_the_record(&fx, &snapshot).await;
            let before = stored_checkpoints(&fx).await;
            let Some(at) = snapshot.next_wake else {
                let far = AgentTimestampMillis::new(1_000_000_000);
                let reply = fire_checkpoint_timers_at(&fx, far, "timer-far").await;
                assert!(
                    matches!(reply, AgentRunEntityReply::Unchanged { .. }),
                    "{sla:?}: {reply:?}"
                );
                assert_eq!(
                    stored_checkpoints(&fx).await,
                    before,
                    "{sla:?}: with nothing reported, no timer changes a checkpoint"
                );
                break;
            };
            woken += 1;
            assert!(woken <= 2, "{sla:?}: one checkpoint wakes at most twice");
            let reply = fire_checkpoint_timers_at(&fx, at, &format!("timer-{woken}")).await;
            assert!(
                matches!(reply, AgentRunEntityReply::Applied { .. }),
                "{sla:?}: {reply:?}"
            );
            assert_ne!(
                stored_checkpoints(&fx).await,
                before,
                "{sla:?}: the timer at next_wake acts on a checkpoint"
            );
        }
    }
}
