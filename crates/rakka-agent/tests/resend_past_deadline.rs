//! A person's "not executed" starts nothing new once the run's time is up
//! (issue #253).
//!
//! `ConfirmedNotExecuted` re-sends a call under a new generation. The call's
//! first send was committed by a turn, which checks the run's deadline
//! first. The re-send checked only the attempts budget, so an answer given
//! after the deadline sent the call again. For a tool call that was usually
//! for nothing: a run that needs another turn ends `BudgetExhausted` there.
//!
//! The re-send now takes the check its first send took. A model call, a tool
//! call, an A2A send and a workflow start are refused
//! `run-redispatch-past-deadline`, and the refusal writes nothing. The other
//! kinds are not committed by a turn, and nothing that commits them checks
//! the deadline, so their re-sends still go out.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::{
    delegation_config_with_fan_in, goal_evaluation_request, goal_spec_draft,
    goal_spec_with_workflow, goal_task_creation_command, run_scope, task_definition,
    tool_registry_for_spec, AuthorityFixture, Fixture, AGENT, DELEGATION_TOOL, FAN_IN_TOOL, SKILL,
    TENANT, WORKFLOW_TOOL,
};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    child_workflow_run_id, claim_append_operation_id, evaluation_operation_id,
    promotion_operation_id, AgentBudgetCeilings, AgentBudgetDimension, AgentCheckpointDecision,
    AgentClaimAppendRequest, AgentClaimObjectRequest, AgentDispatchFuture, AgentDispatchWindow,
    AgentEffectResolution, AgentEffectSpec, AgentExchangeRouter, AgentMemoryPromotionRequest,
    AgentModelTurn, AgentOperationId, AgentOperationKind, AgentPolicyRef, AgentPrivateMemoryKind,
    AgentReconciliationDecision, AgentRevisionNumber, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEffectSink, AgentRunEffectStatus, AgentRunEntityCommand,
    AgentRunEntityReply, AgentRunError, AgentRunMemory, AgentRunScope, AgentRunState,
    AgentRunStatus, AgentRunTerminalReason, AgentTaskContent, AgentTaskDefinition, AgentToolCallId,
    AgentToolCallRequest, AgentToolId, AgentWorkflowInvocationId, AgentWorkflowInvocationRecord,
    AgentWorkflowStartExecutor, AgentWorkflowStartFinding, AgentWorkflowTerminalStatus,
    InMemoryAgentPrivateMemoryStore, InMemoryContextSnapshotStore, InMemorySessionMemoryStore,
    KnowledgeSpaceId, MemorySequence, TenantId, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{
    AgentEphemeralCredential, AgentTimestampMillis, HumanCheckpointId, PrincipalRef,
};
use serde_json::json;

/// The non-idempotent tool the real-dispatch tests park.
const TOOL: &str = "charge-card";

/// The run's wall-clock limit. Far past anything a test does before it moves
/// the clock itself, a lapsed dispatch lease included.
const RUN_MS: u64 = 10_000_000;

/// The knowledge space the fixture goal may append claims to.
const SPACE: &str = "space-alpha";

/// The refusal's code.
const PAST_DEADLINE: &str = "run-redispatch-past-deadline";

/// The fixture's task definition, for a run that may live [`RUN_MS`] and make
/// `attempts` effect attempts.
fn deadline_definition(attempts: Option<u32>) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_wall_clock_millis: Some(RUN_MS),
        max_effect_attempts: attempts,
        ..AgentBudgetCeilings::unbounded()
    })
}

fn turn(text: &str) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text(text)
}

fn call(call_id: &str, tool: &str, arguments: serde_json::Value) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(call_id).expect("call id should be valid"),
        AgentToolId::new(tool).expect("tool id should be valid"),
        arguments,
    )
    .expect("the tool call is bounded")
}

fn proposing_turn() -> AgentModelTurn {
    turn("Done.").with_proposal(
        AgentTaskContent::inline(json!({ "answer": "charged" }))
            .expect("the proposal is inline-bounded"),
    )
}

/// How a person's answer reaches the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Door {
    /// Through the reconciliation checkpoint the park opened.
    Checkpoint,
    /// On the parked effect itself.
    Effect,
}

/// The command that answers `effect` through `door`.
fn answer(
    key: &str,
    door: Door,
    effect: &AgentRunEffect,
    checkpoint: &HumanCheckpointId,
    resolution: AgentEffectResolution,
) -> AgentRunEntityCommand {
    let operation_id = AgentOperationId::new(
        AgentOperationKind::CheckpointResolution,
        [TENANT, AGENT, key],
    )
    .expect("the operation id derives");
    match door {
        Door::Checkpoint => AgentRunEntityCommand::ResolveCheckpoint {
            operation_id,
            checkpoint_id: checkpoint.clone(),
            resolver: PrincipalRef {
                principal_type: "user".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            decision: Box::new(AgentCheckpointDecision::Reconciliation(match resolution {
                AgentEffectResolution::ConfirmedNotExecuted => {
                    AgentReconciliationDecision::ConfirmedNotExecuted
                }
                resolution => AgentReconciliationDecision::ConfirmedCompleted {
                    resolution: Box::new(resolution),
                },
            })),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
        Door::Effect => AgentRunEntityCommand::ResolveIndeterminateEffect {
            operation_id,
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            resolution: Box::new(resolution),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    }
}

/// The run's record, read from its durable store.
async fn stored<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
) -> AgentRunState {
    rakka_agent::load_agent_run_state(&fx.runs, &run_scope(), &Default::default())
        .await
        .expect("the run state loads")
        .expect("the run is stored")
}

/// The stored record as JSON, so two reads compare whole.
async fn stored_json<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
) -> serde_json::Value {
    serde_json::to_value(stored(fx).await).expect("the record serializes")
}

/// The run's effects, read from durable state.
async fn effects<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
) -> Vec<AgentRunEffect> {
    stored(fx)
        .await
        .loop_state()
        .expect("the loop is started")
        .effects()
        .to_vec()
}

/// The held record of `effect`.
async fn record_of<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
    effect: &AgentRunEffect,
) -> AgentRunEffect {
    effects(fx)
        .await
        .into_iter()
        .find(|held| held.effect_id == effect.effect_id)
        .expect("the effect is held")
}

/// The one parked effect, and the reconciliation checkpoint its park opened.
async fn parked<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
) -> (AgentRunEffect, HumanCheckpointId) {
    let effect = effects(fx)
        .await
        .into_iter()
        .find(|effect| effect.status == AgentRunEffectStatus::Indeterminate)
        .expect("a call is parked");
    let state = stored(fx).await;
    let checkpoint = state
        .loop_state()
        .expect("the loop is started")
        .open_checkpoints()
        .iter()
        .find(|checkpoint| checkpoint.bound_effect.effect_id == effect.effect_id)
        .expect("the park opened its checkpoint")
        .checkpoint_id
        .clone();
    (effect, checkpoint)
}

/// The run's deadline, which every world here gives it.
async fn deadline<S: AgentRunEffectSink>(fx: &Fixture<DeterministicModelAdapter, S>) -> u64 {
    stored(fx)
        .await
        .loop_state()
        .expect("the loop is started")
        .budget()
        .deadline()
        .expect("the run has a deadline")
        .as_millis()
}

fn cancel_command() -> AgentRunEntityCommand {
    AgentRunEntityCommand::Cancel {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Cancellation,
            [TENANT, AGENT, "cancel-1"],
        )
        .expect("the operation id derives"),
        reason: "the task's time ran out".to_string(),
    }
}

/// Applies `command` at exactly `at`, with the fixture's clock moved there.
async fn apply_at<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
    at: u64,
    command: AgentRunEntityCommand,
) -> Result<AgentRunEntityReply, AgentRunError> {
    fx.clock.store(at, Ordering::SeqCst);
    let now = AgentTimestampMillis::new(at);
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.apply(command, &fx.router, now).await
}

// ---------------------------------------------------------------------------
// A plain non-idempotent tool call, through the real dispatch pipeline.
// ---------------------------------------------------------------------------

/// A run with a deadline whose one non-idempotent tool call was invoked by a
/// worker that died before it recorded the outcome. The call is parked. The
/// run may make `attempts` effect attempts in all, and has made two.
async fn parked_tool_call(attempts: Option<u32>) -> AuthorityFixture {
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(
                1,
                turn("Charging it.").with_tool_call(call("call-1", TOOL, json!({ "amount": 42 }))),
            )
            .with_turn_for(2, proposing_turn()),
        tool_registry_for_spec(TOOL, &AgentEffectSpec::non_idempotent()),
        None,
    );
    fx.fx
        .instantiate_agent_with_envelope(fx.envelope.clone())
        .await;
    fx.fx.create_task_with(deadline_definition(attempts)).await;
    fx.pump_until_tool_ticket().await;
    fx.probe.arm(AgentDispatchWindow::AfterInvocation);
    let pass = fx
        .pipeline()
        .pump_run(&run_scope())
        .await
        .expect("the pass runs");
    assert!(pass.died, "the probe killed the worker after its call");
    fx.expire_lease();
    fx.pump().await;
    assert_eq!(
        fx.effect_status(1).await,
        Some(AgentRunEffectStatus::Indeterminate),
        "the call's outcome is unknown"
    );
    assert_eq!(fx.tools.invocation_count(TOOL), 1);
    fx
}

/// The outbox as the run's workflow record holds it.
async fn outbox(fx: &AuthorityFixture) -> String {
    fx.durable_surfaces()
        .await
        .into_iter()
        .find(|(label, _)| *label == "workflow")
        .expect("the workflow record is a surface")
        .1
}

/// At the deadline, "not executed" is refused under its own code whichever
/// way it arrives. Nothing is written: the same generation is parked behind
/// the same checkpoint, no attempt is reserved, and nothing is dispatched.
/// The same answer sent again is refused again.
#[tokio::test]
async fn not_executed_at_the_deadline_is_refused_and_writes_nothing() {
    for door in [Door::Checkpoint, Door::Effect] {
        let fx = parked_tool_call(None).await;
        let (effect, checkpoint) = parked(&fx.fx).await;
        let deadline = deadline(&fx.fx).await;
        let before = (stored_json(&fx.fx).await, outbox(&fx).await);

        for attempt in ["the answer", "the same answer again"] {
            let refusal = apply_at(
                &fx.fx,
                deadline,
                answer(
                    "not-executed",
                    door,
                    &effect,
                    &checkpoint,
                    AgentEffectResolution::ConfirmedNotExecuted,
                ),
            )
            .await
            .expect_err("a re-send past the deadline is refused");
            assert_eq!(refusal.code(), PAST_DEADLINE, "{door:?}: {attempt}");
            let AgentRunError::RedispatchPastDeadline { exhaustion } = refusal else {
                panic!("{door:?}: {attempt}: {refusal:?}");
            };
            assert_eq!(exhaustion.dimension, AgentBudgetDimension::WallClock);
            assert_eq!(
                (stored_json(&fx.fx).await, outbox(&fx).await),
                before,
                "{door:?}: {attempt} writes nothing"
            );
        }

        fx.pump().await;
        assert_eq!(
            fx.tools.invocation_count(TOOL),
            1,
            "{door:?}: the call is not made again"
        );
    }
}

/// One millisecond before the deadline the same answer re-sends the call
/// under the next generation, and the tool is called again.
#[tokio::test]
async fn not_executed_before_the_deadline_re_sends_the_call() {
    for door in [Door::Checkpoint, Door::Effect] {
        let fx = parked_tool_call(None).await;
        let (effect, checkpoint) = parked(&fx.fx).await;
        let deadline = deadline(&fx.fx).await;

        apply_at(
            &fx.fx,
            deadline - 1,
            answer(
                "not-executed",
                door,
                &effect,
                &checkpoint,
                AgentEffectResolution::ConfirmedNotExecuted,
            ),
        )
        .await
        .expect("a re-send before the deadline applies");
        assert_eq!(
            record_of(&fx.fx, &effect).await.generation,
            effect.generation.next(),
            "{door:?}"
        );

        fx.pump().await;
        assert_eq!(fx.tools.invocation_count(TOOL), 2, "{door:?}");
    }
}

/// An answer taken before the deadline stays taken. A caller that lost the
/// reply and sends the same answer again after the deadline is told it was
/// already applied, not that it is refused.
#[tokio::test]
async fn an_answer_taken_before_the_deadline_is_a_duplicate_after_it() {
    for door in [Door::Checkpoint, Door::Effect] {
        let fx = parked_tool_call(None).await;
        let (effect, checkpoint) = parked(&fx.fx).await;
        let deadline = deadline(&fx.fx).await;
        let not_executed = || {
            answer(
                "not-executed",
                door,
                &effect,
                &checkpoint,
                AgentEffectResolution::ConfirmedNotExecuted,
            )
        };
        let first = apply_at(&fx.fx, deadline - 1, not_executed())
            .await
            .expect("a re-send before the deadline applies");
        assert!(
            matches!(first, AgentRunEntityReply::Applied { .. }),
            "{door:?}: {first:?}"
        );
        let again = apply_at(&fx.fx, deadline, not_executed())
            .await
            .expect("the operation is already applied");
        assert!(
            matches!(again, AgentRunEntityReply::Duplicate { .. }),
            "{door:?}: {again:?}"
        );
        assert_eq!(
            record_of(&fx.fx, &effect).await.generation,
            effect.generation.next(),
            "{door:?}: one re-send"
        );
    }
}

/// A run that can afford no further attempt is refused on its attempts until
/// its deadline, and on the deadline from then on: the deadline is checked
/// first, as a turn's charge checks it.
#[tokio::test]
async fn the_deadline_is_checked_before_the_attempts() {
    let fx = parked_tool_call(Some(2)).await;
    let (effect, checkpoint) = parked(&fx.fx).await;
    let deadline = deadline(&fx.fx).await;
    for (at, code) in [
        (deadline - 1, "run-redispatch-unaffordable"),
        (deadline, PAST_DEADLINE),
    ] {
        let refusal = apply_at(
            &fx.fx,
            at,
            answer(
                "not-executed",
                Door::Checkpoint,
                &effect,
                &checkpoint,
                AgentEffectResolution::ConfirmedNotExecuted,
            ),
        )
        .await
        .expect_err("the run can afford no further attempt");
        assert_eq!(refusal.code(), code);
    }
}

/// The refused call still has a way out. A cancel is accepted past the
/// deadline, and "not executed" then settles the parked generation
/// `Cancelled` and ends the run, with nothing sent.
#[tokio::test]
async fn a_cancel_then_settles_the_refused_call_without_sending_it() {
    let fx = parked_tool_call(None).await;
    let (effect, checkpoint) = parked(&fx.fx).await;
    let past = deadline(&fx.fx).await + 1;
    let not_executed = |key: &str| {
        answer(
            key,
            Door::Checkpoint,
            &effect,
            &checkpoint,
            AgentEffectResolution::ConfirmedNotExecuted,
        )
    };
    let refusal = apply_at(&fx.fx, past, not_executed("first"))
        .await
        .expect_err("the re-send is refused");
    assert_eq!(refusal.code(), PAST_DEADLINE);

    apply_at(&fx.fx, past + 1, cancel_command())
        .await
        .expect("the cancel is accepted past the deadline");
    apply_at(&fx.fx, past + 2, not_executed("second"))
        .await
        .expect("a cancelled run takes the answer");

    let settled = record_of(&fx.fx, &effect).await;
    assert_eq!(settled.status, AgentRunEffectStatus::Cancelled);
    assert_eq!(settled.generation, effect.generation);
    fx.pump().await;
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(fx.tools.invocation_count(TOOL), 1);
}

/// "It did happen" is not a re-send. Past the deadline it is taken as before:
/// the outcome is recorded, and the run's next turn ends it on its deadline.
#[tokio::test]
async fn confirmed_executed_past_the_deadline_is_taken() {
    let fx = parked_tool_call(None).await;
    let (effect, checkpoint) = parked(&fx.fx).await;
    let past = deadline(&fx.fx).await + 1;
    apply_at(
        &fx.fx,
        past,
        answer(
            "executed",
            Door::Checkpoint,
            &effect,
            &checkpoint,
            AgentEffectResolution::ConfirmedExecuted {
                outcome: Box::new(AgentRunEffectOutcome::Tool {
                    call_id: AgentToolCallId::new("call-1").expect("call id should be valid"),
                    content: AgentTaskContent::inline(json!({ "charged": true }))
                        .expect("the content is inline-bounded"),
                }),
            },
        ),
    )
    .await
    .expect("the established outcome is taken");
    assert_eq!(
        record_of_kind(&fx.fx, AgentRunEffectKind::ToolCall)
            .await
            .map(|effect| effect.status),
        None,
        "the turn took the result and moved on"
    );
    fx.pump().await;
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    let Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) = run.terminal_reason else {
        panic!(
            "expected a wall-clock exhaustion, got {:?}",
            run.terminal_reason
        );
    };
    assert_eq!(exhaustion.dimension, AgentBudgetDimension::WallClock);
}

// ---------------------------------------------------------------------------
// Every kind a live run can re-send.
// ---------------------------------------------------------------------------

/// What a "not executed" does to a parked call once the deadline has passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PastDeadline {
    Refused,
    ReSent,
}

/// The kinds of call a live run can hold parked, and what the deadline does to
/// each one's re-send. The ninth kind, a compensation, is committed only as a
/// run winds down, where "not executed" never re-sends.
const KINDS: [(AgentRunEffectKind, PastDeadline); 8] = [
    (AgentRunEffectKind::ModelCall, PastDeadline::Refused),
    (AgentRunEffectKind::ToolCall, PastDeadline::Refused),
    (AgentRunEffectKind::A2aSendCall, PastDeadline::Refused),
    (AgentRunEffectKind::WorkflowStartCall, PastDeadline::Refused),
    (AgentRunEffectKind::GoalEvaluationCall, PastDeadline::ReSent),
    (AgentRunEffectKind::WorkflowCancelCall, PastDeadline::ReSent),
    (
        AgentRunEffectKind::MemoryPromotionCall,
        PastDeadline::ReSent,
    ),
    (AgentRunEffectKind::ClaimAppendCall, PastDeadline::ReSent),
];

/// A start executor that always starts.
struct StartingExecutor;

impl AgentWorkflowStartExecutor for StartingExecutor {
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

/// The held effect of `kind` that has not resolved.
async fn record_of_kind<S: AgentRunEffectSink>(
    fx: &Fixture<DeterministicModelAdapter, S>,
    kind: AgentRunEffectKind,
) -> Option<AgentRunEffect> {
    effects(fx)
        .await
        .into_iter()
        .find(|effect| effect.kind() == kind && !effect.status.is_resolved())
}

/// Records one outcome for the outstanding effect of `kind`: the fixture's
/// dispatcher's own, or `outcome` where one is given.
async fn settle_one(
    fx: &Fixture,
    kind: AgentRunEffectKind,
    outcome: Option<AgentRunEffectOutcome>,
) {
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, now)
        .await
        .expect("the run settles");
    let effect = record_of_kind(fx, kind)
        .await
        .unwrap_or_else(|| panic!("an outstanding {kind} is held"));
    let outcome = match outcome {
        Some(outcome) => outcome,
        None => fx.dispatcher.answer(&effect).await,
    };
    let command = AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect.result_operation_id(&run_scope()).expect("derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: 1,
        fence: 0,
        outcome: Box::new(outcome),
    };
    apply_next(fx, &fx.router, command).await;
}

/// The command that commits a call of `kind`, for the three kinds a command
/// commits.
fn committing_command(kind: AgentRunEffectKind) -> AgentRunEntityCommand {
    let requested_by = PrincipalRef {
        principal_type: "service".to_string(),
        principal_id: "orchestrator".to_string(),
        display_name: None,
    };
    match kind {
        AgentRunEffectKind::GoalEvaluationCall => AgentRunEntityCommand::EvaluateGoal {
            operation_id: evaluation_operation_id(&run_scope(), "1").expect("derives"),
            evaluation: Box::new(goal_evaluation_request(AgentRevisionNumber::INITIAL)),
        },
        AgentRunEffectKind::MemoryPromotionCall => AgentRunEntityCommand::PromoteMemory {
            operation_id: promotion_operation_id(&run_scope(), "1").expect("derives"),
            promotion: Box::new(AgentMemoryPromotionRequest {
                from_sequence: MemorySequence::new(1),
                to_sequence: MemorySequence::new(1),
                kind: AgentPrivateMemoryKind::Semantic,
                target: None,
                confidence_bps: 9_000,
                requested_by,
                roles: None,
            }),
        },
        AgentRunEffectKind::ClaimAppendCall => AgentRunEntityCommand::AppendClaim {
            operation_id: claim_append_operation_id(&run_scope(), "1").expect("derives"),
            append: Box::new(AgentClaimAppendRequest {
                space: KnowledgeSpaceId::new(SPACE).expect("the space id is valid"),
                subject: "ticket".to_string(),
                predicate: "was".to_string(),
                object: AgentClaimObjectRequest::Value(
                    AgentTaskContent::inline(json!({ "note": "refunded" }))
                        .expect("the object is inline-bounded"),
                ),
                confidence_bps: 5_000,
                classification: rakka_agent::MemoryClassification::Unclassified,
                evidence: Vec::new(),
                requested_by,
            }),
        },
        kind => panic!("no command commits a {kind}"),
    }
}

/// Applies `command`, which must be taken, at the fixture's next instant.
async fn apply_next(fx: &Fixture, router: &AgentExchangeRouter, command: AgentRunEntityCommand) {
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.apply(command, router, now)
        .await
        .expect("the command applies");
}

/// The run [`parked_kind`] parks a call on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum On {
    LiveRun,
    /// A run that was cancelled and has ended, inside its memory window.
    EndedRun,
}

/// A goal run whose one call of `kind` ended with an unknown outcome.
async fn parked_kind(kind: AgentRunEffectKind, on: On) -> Fixture {
    let workflow = |call_id: &str| call(call_id, WORKFLOW_TOOL, json!({ "order": "o-1" }));
    let first = match kind {
        AgentRunEffectKind::ToolCall => {
            turn("Looking it up.").with_tool_call(call("call-1", "lookup", json!({})))
        }
        AgentRunEffectKind::A2aSendCall => turn("Delegating it.").with_tool_call(call(
            "call-1",
            DELEGATION_TOOL,
            json!({ "skill": SKILL, "input": { "text": "hello" } }),
        )),
        AgentRunEffectKind::WorkflowStartCall => {
            turn("Starting one.").with_tool_call(workflow("call-1"))
        }
        AgentRunEffectKind::WorkflowCancelCall => turn("Starting two, awaiting any.")
            .with_tool_call(workflow("call-1"))
            .with_tool_call(workflow("call-2"))
            .with_tool_call(call("await-1", FAN_IN_TOOL, json!({}))),
        _ => turn("Thinking."),
    };
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn(first)
                .with_turn(proposing_turn()),
        )
        .with_workflow_start_executor(Arc::new(StartingExecutor)),
    )
    .with_delegation(delegation_config_with_fan_in())
    .with_workflow_tools(
        rakka_agent::AgentRunWorkflowConfig::new()
            .with_descriptor(common::workflow_tool_descriptor().with_cancellation_support())
            .expect("the workflow configuration accepts the descriptor"),
    )
    .with_memory(
        AgentRunMemory::new(
            Arc::new(InMemorySessionMemoryStore::new()),
            Arc::new(InMemoryContextSnapshotStore::new()),
        )
        .with_private_store(Arc::new(InMemoryAgentPrivateMemoryStore::new())),
    );
    fx.instantiate_agent().await;
    let mut goal = goal_spec_with_workflow(Some(rakka_agent::AgentFanInPolicy::Any));
    goal.evaluator =
        Some(AgentPolicyRef::new("ticket-evaluator").expect("the policy ref is valid"));
    goal.required_evidence = ["artifact".to_string()].into_iter().collect();
    goal.knowledge_spaces
        .insert(KnowledgeSpaceId::new(SPACE).expect("the space id is valid"));
    fx.apply_task_command(goal_task_creation_command(
        deadline_definition(None),
        goal_spec_draft(goal, true),
    ))
    .await
    .expect("the goal task is created");

    if on == On::EndedRun {
        apply_next(&fx, &fx.router, cancel_command()).await;
        fx.pump().await.expect("the cancelled run ends");
    }
    match kind {
        AgentRunEffectKind::ModelCall => {}
        AgentRunEffectKind::GoalEvaluationCall
        | AgentRunEffectKind::MemoryPromotionCall
        | AgentRunEffectKind::ClaimAppendCall => {
            apply_next(&fx, &fx.router, committing_command(kind)).await;
        }
        AgentRunEffectKind::WorkflowCancelCall => {
            settle_one(&fx, AgentRunEffectKind::ModelCall, None).await;
            settle_one(&fx, AgentRunEffectKind::WorkflowStartCall, None).await;
            settle_one(&fx, AgentRunEffectKind::WorkflowStartCall, None).await;
            complete_first_workflow(&fx).await;
        }
        _ => settle_one(&fx, AgentRunEffectKind::ModelCall, None).await,
    }
    settle_one(
        &fx,
        kind,
        Some(AgentRunEffectOutcome::indeterminate(
            "dispatcher-lost-after-started",
            "the recovery retry was refused",
        )),
    )
    .await;
    let status = fx.run_snapshot().await.expect("the run exists").status;
    let expected = match on {
        On::LiveRun => AgentRunStatus::WaitingForReconciliation,
        On::EndedRun => AgentRunStatus::Cancelled,
    };
    assert_eq!(status, expected, "{kind}");
    fx
}

/// The first of the run's two workflows completes, so the `Any` fan-in
/// resolves and the run chases the other with a cancel.
async fn complete_first_workflow(fx: &Fixture) {
    let invocation: AgentWorkflowInvocationId = stored(fx)
        .await
        .loop_state()
        .expect("the loop is started")
        .workflow_invocations()
        .keys()
        .next()
        .cloned()
        .expect("both workflows are held");
    let command = AgentRunEntityCommand::record_workflow_result(
        &TenantId::new(TENANT),
        invocation.clone(),
        child_workflow_run_id(&invocation),
        AgentWorkflowTerminalStatus::Completed,
        None,
        None,
        Some(rakka_agent::AgentContentDigest::sha256_of_bytes(b"result")),
    )
    .expect("the command derives");
    apply_next(fx, &AgentExchangeRouter::new(), command).await;
}

/// Past the deadline, a re-send is refused exactly where the call's first
/// send would have been. Before it, every kind re-sends.
#[tokio::test]
async fn a_re_send_takes_the_deadline_check_its_first_send_took() {
    for (kind, past) in KINDS {
        for at_the_deadline in [false, true] {
            let fx = parked_kind(kind, On::LiveRun).await;
            let (effect, checkpoint) = parked(&fx).await;
            assert_eq!(effect.kind(), kind);
            let deadline = deadline(&fx).await;
            let at = if at_the_deadline {
                deadline
            } else {
                deadline - 1
            };
            let reply = apply_at(
                &fx,
                at,
                answer(
                    "not-executed",
                    Door::Checkpoint,
                    &effect,
                    &checkpoint,
                    AgentEffectResolution::ConfirmedNotExecuted,
                ),
            )
            .await;
            let held = record_of(&fx, &effect).await;
            let label = format!("{kind}, at the deadline: {at_the_deadline}");
            if at_the_deadline && past == PastDeadline::Refused {
                let refusal = reply.expect_err("the re-send is refused");
                assert_eq!(refusal.code(), PAST_DEADLINE, "{label}");
                assert_eq!(held.generation, effect.generation, "{label}");
                assert_eq!(held.status, AgentRunEffectStatus::Indeterminate, "{label}");
            } else {
                reply.unwrap_or_else(|error| panic!("{label}: {error}"));
                assert_eq!(held.generation, effect.generation.next(), "{label}");
                assert!(held.is_outstanding(), "{label}: {:?}", held.status);
            }
        }
    }
}

/// An ended run answers only for a memory promotion or a claim append. Its
/// deadline has no say in either: the write copies what the run recorded.
#[tokio::test]
async fn an_ended_run_re_sends_its_memory_writes_past_the_deadline() {
    for kind in [
        AgentRunEffectKind::MemoryPromotionCall,
        AgentRunEffectKind::ClaimAppendCall,
    ] {
        let fx = parked_kind(kind, On::EndedRun).await;
        let (effect, checkpoint) = parked(&fx).await;
        let past = deadline(&fx).await + 1;
        apply_at(
            &fx,
            past,
            answer(
                "not-executed",
                Door::Checkpoint,
                &effect,
                &checkpoint,
                AgentEffectResolution::ConfirmedNotExecuted,
            ),
        )
        .await
        .unwrap_or_else(|error| panic!("{kind}: {error}"));
        let held = record_of(&fx, &effect).await;
        assert_eq!(held.generation, effect.generation.next(), "{kind}");
    }
}
