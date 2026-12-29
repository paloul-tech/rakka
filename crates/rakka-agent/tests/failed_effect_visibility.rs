//! A failed goal evaluation or memory promotion stays visible (issue #294).
//!
//! The run goes on after either fails, and the failed effect leaves the record
//! at the run's next turn. Until the next one of its kind is committed, the
//! run's operational snapshot and the goal view keep saying how it failed, so a
//! caller can tell "not met yet" from an evaluator that is down.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    agent_operational_snapshot, assemble_agent_goal_view, evaluation_operation_id,
    load_agent_run_state, promotion_operation_id, AgentCheckpointDecision, AgentDispatchError,
    AgentDispatchFuture, AgentFailureReason, AgentGoalEvaluationExecutor,
    AgentGoalEvaluationFinding, AgentGoalEvaluationOutcome, AgentGoalEvaluationRequest,
    AgentGoalId, AgentLoopState, AgentMemoryPromotionRequest, AgentModelTurn, AgentModelUsage,
    AgentOperationId, AgentOperationKind, AgentPrivateMemoryKind, AgentReconciliationDecision,
    AgentRevisionNumber, AgentRunCollaborationView, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEffectRequest, AgentRunEffectStatus, AgentRunEntityCommand,
    AgentRunError, AgentRunMemory, AgentRunScope, AgentRunTerminalReason, AgentSchemaPolicy,
    AgentTaskContent, InMemoryAgentPrivateMemoryStore, InMemoryContextSnapshotStore,
    InMemorySessionMemoryStore, MemorySequence, AGENT_LIFECYCLE_REFUSAL_REASON,
    AGENT_TERMINATED_CODE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentEphemeralCredential, AgentTimestampMillis, PrincipalRef};

mod common;

use common::{
    agent_scope, goal_evaluation_request, goal_spec_draft, goal_spec_with_evaluator,
    goal_task_creation_command, run_scope, task_definition, task_scope, tenant, Fixture,
};

const EVALUATION: AgentRunEffectKind = AgentRunEffectKind::GoalEvaluationCall;
const PROMOTION: AgentRunEffectKind = AgentRunEffectKind::MemoryPromotionCall;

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

/// What a scripted evaluator does with one evaluation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Judge {
    NotMetYet,
    Breaks,
    Satisfied,
}

/// Answers each evaluation with the next of its script.
struct ScriptedEvaluator(Mutex<VecDeque<Judge>>);

impl AgentGoalEvaluationExecutor for ScriptedEvaluator {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        evaluation: &'a AgentGoalEvaluationRequest,
        _credential: Option<&'a AgentEphemeralCredential>,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentGoalEvaluationFinding> {
        let judge = self.0.lock().unwrap().pop_front().expect("scripted");
        Box::pin(async move {
            match judge {
                Judge::NotMetYet => Ok(AgentGoalEvaluationFinding::Refused {
                    code: "criteria-not-met-yet".to_string(),
                    message: "keep working".to_string(),
                }),
                Judge::Breaks => Err(AgentDispatchError::collaborator(
                    "evaluator-down",
                    "the evaluator did not answer",
                )),
                Judge::Satisfied => Ok(AgentGoalEvaluationFinding::Evaluated {
                    outcome: AgentGoalEvaluationOutcome::Satisfied,
                    reason_code: "scripted".to_string(),
                    evidence: evaluation.evidence.clone(),
                    evaluated_by: None,
                }),
            }
        })
    }
}

/// A live coordinator run of a goal, resting on its first model call. It has a
/// session to promote from and no promotion executor, so a promotion fails.
/// With no `judges` it has no evaluator either.
async fn world(judges: &[Judge]) -> Fixture {
    let mut dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, text_turn("looking"))
            .with_turn_for(2, text_turn("still looking"))
            .with_turn_for(
                3,
                text_turn("done").with_proposal(
                    AgentTaskContent::inline(serde_json::json!({ "answer": "resolved" })).unwrap(),
                ),
            ),
    );
    if !judges.is_empty() {
        dispatcher = dispatcher.with_goal_evaluation_executor(Arc::new(ScriptedEvaluator(
            Mutex::new(judges.iter().copied().collect()),
        )));
    }
    let fx = Fixture::new(dispatcher).with_memory(
        AgentRunMemory::new(
            Arc::new(InMemorySessionMemoryStore::new()),
            Arc::new(InMemoryContextSnapshotStore::new()),
        )
        .with_private_store(Arc::new(InMemoryAgentPrivateMemoryStore::new())),
    );
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec_with_evaluator(), true),
    ))
    .await
    .expect("the goal is created");
    fx
}

async fn apply(fx: &Fixture, command: AgentRunEntityCommand) -> Result<(), AgentRunError> {
    let mut run = fx.run();
    run.recover(fx.now()).await?;
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .map(|_reply| ())
}

/// Commits an evaluation or a promotion under the operation `name`.
async fn commit(fx: &Fixture, kind: AgentRunEffectKind, name: &str) {
    let command = match kind {
        EVALUATION => evaluate(name, goal_evaluation_request(AgentRevisionNumber::INITIAL)),
        _ => AgentRunEntityCommand::PromoteMemory {
            operation_id: promotion_operation_id(&run_scope(), name).unwrap(),
            promotion: Box::new(AgentMemoryPromotionRequest {
                from_sequence: MemorySequence::new(1),
                to_sequence: MemorySequence::new(1),
                kind: AgentPrivateMemoryKind::Semantic,
                target: None,
                confidence_bps: 9_000,
                requested_by: curator(),
                roles: None,
            }),
        },
    };
    apply(fx, command).await.expect("the command applies");
}

fn evaluate(name: &str, request: AgentGoalEvaluationRequest) -> AgentRunEntityCommand {
    AgentRunEntityCommand::EvaluateGoal {
        operation_id: evaluation_operation_id(&run_scope(), name).unwrap(),
        evaluation: Box::new(request),
    }
}

fn curator() -> PrincipalRef {
    PrincipalRef {
        principal_type: "service".to_string(),
        principal_id: "curator".to_string(),
        display_name: None,
    }
}

async fn loop_state(fx: &Fixture) -> AgentLoopState {
    load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .unwrap()
        .expect("the run exists")
        .loop_state()
        .expect("the run started")
        .clone()
}

async fn outstanding(fx: &Fixture, kind: AgentRunEffectKind) -> AgentRunEffect {
    loop_state(fx)
        .await
        .effects()
        .iter()
        .find(|effect| effect.kind() == kind && effect.is_outstanding())
        .cloned()
        .expect("one is out")
}

/// Answers the outstanding effect of `kind` as the dispatcher would.
async fn answer(fx: &Fixture, kind: AgentRunEffectKind) {
    let effect = outstanding(fx, kind).await;
    let outcome = match &effect.request {
        AgentRunEffectRequest::Evaluation { evaluation } => {
            fx.dispatcher
                .evaluation_outcome(&run_scope(), &effect, evaluation, None, fx.now())
                .await
        }
        AgentRunEffectRequest::MemoryPromotion { promotion } => {
            fx.dispatcher
                .promotion_outcome(&run_scope(), &effect, promotion, fx.now())
                .await
        }
        other => panic!("not one of the two kinds: {other:?}"),
    };
    record(fx, &effect, outcome).await;
}

async fn record(fx: &Fixture, effect: &AgentRunEffect, outcome: AgentRunEffectOutcome) {
    apply(
        fx,
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect.result_operation_id(&run_scope()).unwrap(),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: 1,
            fence: 0,
            outcome: Box::new(outcome),
        },
    )
    .await
    .expect("the result applies");
}

/// A person settles the one parked effect as failed.
async fn abandon(fx: &Fixture) {
    let checkpoint = loop_state(fx).await.open_checkpoints()[0]
        .checkpoint_id
        .clone();
    apply(
        fx,
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &agent_scope(),
                "abandon",
            )
            .unwrap(),
            checkpoint_id: checkpoint,
            resolver: curator(),
            decision: Box::new(AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::AbandonAndFail,
            )),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
    )
    .await
    .expect("the decision applies");
}

/// Answers the run's model call, so that it records its turn and asks for the
/// next one.
async fn next_turn(fx: &Fixture) {
    let before = loop_state(fx).await.turn();
    let mut run = fx.run();
    run.recover(fx.now()).await.unwrap();
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model answers");
    let mut run = fx.run();
    run.recover(fx.now()).await.unwrap();
    Box::pin(run.settle_side_effects(&fx.router, fx.now()))
        .await
        .unwrap();
    assert_eq!(loop_state(fx).await.turn(), before + 1);
}

/// What the operational snapshot and the goal view say of the run: the same.
async fn shown(fx: &Fixture) -> AgentRunCollaborationView {
    let snapshot = agent_operational_snapshot(
        &fx.runs,
        &run_scope(),
        &AgentSchemaPolicy::default(),
        fx.now(),
    )
    .await
    .unwrap()
    .expect("the run exists");
    let goal = assemble_agent_goal_view(
        &fx.tasks,
        &fx.runs,
        &tenant(),
        &AgentGoalId::for_root_task(task_scope().task()),
        &AgentSchemaPolicy::default(),
        None,
        fx.now(),
    )
    .await
    .expect("the goal view assembles")
    .expect("the goal exists");
    let node = goal
        .runs
        .iter()
        .find(|node| node.scope == run_scope())
        .expect("the goal view has the run");
    assert_eq!(node.collaboration, snapshot.collaboration);
    snapshot.collaboration
}

/// The code each kind is shown to have failed with.
async fn codes(fx: &Fixture) -> [Option<String>; 2] {
    let shown = shown(fx).await;
    // A snapshot leaves an empty view out when it is written, so a view
    // holding only a failure must not count as empty.
    if shown.failed_evaluation.is_some() || shown.failed_promotion.is_some() {
        assert!(!shown.is_empty());
    }
    [shown.failed_evaluation, shown.failed_promotion].map(|failure| {
        failure.map(|failure| {
            assert_eq!(failure.status, AgentRunEffectStatus::Failed);
            failure.error_code
        })
    })
}

fn code(code: &str) -> Option<String> {
    Some(code.to_string())
}

#[tokio::test]
async fn a_failed_evaluation_shows_until_the_next_one_is_committed() {
    for (judges, expected) in [
        (
            &[Judge::NotMetYet, Judge::Satisfied][..],
            "criteria-not-met-yet",
        ),
        (
            &[Judge::Breaks, Judge::Satisfied],
            "evaluation-attempt-failed",
        ),
        (&[], "evaluation-executor-missing"),
    ] {
        let fx = world(judges).await;
        assert_eq!(codes(&fx).await, [None, None]);

        commit(&fx, EVALUATION, "first").await;
        assert_eq!(codes(&fx).await, [None, None], "{expected}: it is out");
        let effect = outstanding(&fx, EVALUATION).await.effect_id;
        answer(&fx, EVALUATION).await;
        assert_eq!(codes(&fx).await, [code(expected), None]);
        let failure = shown(&fx).await.failed_evaluation.unwrap();
        assert_eq!(failure.effect_id, effect);

        next_turn(&fx).await;
        next_turn(&fx).await;
        assert!(
            !loop_state(&fx)
                .await
                .effects()
                .iter()
                .any(|held| held.effect_id == effect),
            "{expected}: the effect has left the record"
        );
        assert_eq!(shown(&fx).await.failed_evaluation, Some(failure));

        commit(&fx, EVALUATION, "second").await;
        assert_eq!(
            codes(&fx).await,
            [None, None],
            "{expected}: the next is out"
        );
        answer(&fx, EVALUATION).await;
        if judges.is_empty() {
            assert_eq!(codes(&fx).await, [code(expected), None]);
        } else {
            assert_eq!(codes(&fx).await, [None, None]);
            assert!(shown(&fx).await.evaluation.is_some(), "it completed");
        }
    }
}

#[tokio::test]
async fn a_failed_promotion_shows_until_the_next_one_is_committed() {
    let missing = code("memory-promotion-executor-missing");
    let fx = world(&[]).await;
    commit(&fx, PROMOTION, "first").await;
    assert_eq!(codes(&fx).await, [None, None], "it is out");
    let effect = outstanding(&fx, PROMOTION).await.effect_id;
    answer(&fx, PROMOTION).await;
    assert_eq!(codes(&fx).await, [None, missing.clone()]);

    next_turn(&fx).await;
    assert!(!loop_state(&fx)
        .await
        .effects()
        .iter()
        .any(|held| held.effect_id == effect));
    assert_eq!(codes(&fx).await, [None, missing.clone()]);

    // The run ends, and the failure is still there to read. An ended run still
    // takes a promotion for a while, which starts afresh.
    fx.pump().await.expect("the run ends");
    assert!(fx.run_snapshot().await.unwrap().status.is_terminal());
    assert_eq!(codes(&fx).await, [None, missing.clone()]);
    commit(&fx, PROMOTION, "second").await;
    assert_eq!(codes(&fx).await, [None, None], "the next is out");
    answer(&fx, PROMOTION).await;
    assert_eq!(codes(&fx).await, [None, missing]);
}

#[tokio::test]
async fn each_kind_keeps_its_own_failure() {
    let fx = world(&[Judge::NotMetYet, Judge::NotMetYet]).await;
    let not_yet = code("criteria-not-met-yet");
    let missing = code("memory-promotion-executor-missing");

    commit(&fx, EVALUATION, "first").await;
    answer(&fx, EVALUATION).await;
    commit(&fx, PROMOTION, "first").await;
    assert_eq!(codes(&fx).await, [not_yet.clone(), None]);
    answer(&fx, PROMOTION).await;
    assert_eq!(codes(&fx).await, [not_yet, missing.clone()]);
    commit(&fx, EVALUATION, "second").await;
    assert_eq!(codes(&fx).await, [None, missing]);
}

#[tokio::test]
async fn a_command_that_commits_nothing_clears_nothing() {
    let fx = world(&[Judge::NotMetYet]).await;
    commit(&fx, EVALUATION, "first").await;
    answer(&fx, EVALUATION).await;
    let not_yet = [code("criteria-not-met-yet"), None];

    // The same command delivered again.
    commit(&fx, EVALUATION, "first").await;
    assert_eq!(codes(&fx).await, not_yet);

    // An evaluation of another goal, which the run refuses.
    let mut other = goal_evaluation_request(AgentRevisionNumber::INITIAL);
    other.goal = AgentGoalId::new("another-goal").unwrap();
    let refused = apply(&fx, evaluate("other", other)).await;
    assert_eq!(
        refused.expect_err("it is refused").code(),
        "run-goal-evaluation-unbound"
    );
    assert_eq!(codes(&fx).await, not_yet);
}

#[tokio::test]
async fn an_evaluation_whose_attempts_are_spent_shows_why() {
    let fx = world(&[]).await;
    commit(&fx, EVALUATION, "first").await;
    let effect = outstanding(&fx, EVALUATION).await;
    // What the dispatcher delivers for an evaluator that kept breaking.
    let reason = AgentFailureReason::new("evaluator-down");
    assert!(reason.is_some());
    record(
        &fx,
        &effect,
        AgentRunEffectOutcome::exhausted("dispatch-collaborator-failed", "no answer")
            .with_reason(reason.clone()),
    )
    .await;

    let failure = shown(&fx).await.failed_evaluation.expect("it is shown");
    assert_eq!(failure.effect_id, effect.effect_id);
    assert_eq!(failure.status, AgentRunEffectStatus::Exhausted);
    assert_eq!(failure.error_code, "dispatch-collaborator-failed");
    assert_eq!(failure.error_reason, reason);

    // The record and the view read back as they were written.
    let stored = loop_state(&fx).await;
    let text = serde_json::to_string(&stored).unwrap();
    let loaded: AgentLoopState = serde_json::from_str(&text).unwrap();
    assert_eq!(loaded, stored);
    let view = shown(&fx).await;
    let text = serde_json::to_string(&view).unwrap();
    let loaded: AgentRunCollaborationView = serde_json::from_str(&text).unwrap();
    assert_eq!(loaded, view);
}

#[tokio::test]
async fn a_failure_that_cancels_the_run_shows_too() {
    // The one failure of these kinds that ends a live run: its own agent is
    // terminated, so its dispatch is refused.
    for kind in [EVALUATION, PROMOTION] {
        let fx = world(&[]).await;
        commit(&fx, kind, "first").await;
        let effect = outstanding(&fx, kind).await;
        record(
            &fx,
            &effect,
            AgentRunEffectOutcome::failed(AGENT_TERMINATED_CODE, "the agent is terminated")
                .with_reason(AgentFailureReason::new(AGENT_LIFECYCLE_REFUSAL_REASON)),
        )
        .await;

        let run = fx.run_snapshot().await.unwrap();
        assert!(
            matches!(
                run.terminal_reason,
                Some(AgentRunTerminalReason::CancellationRequested { .. })
            ),
            "the run winds down as a cancel: {:?}",
            run.terminal_reason
        );
        let terminated = code(AGENT_TERMINATED_CODE);
        let expected = if kind == EVALUATION {
            [terminated, None]
        } else {
            [None, terminated]
        };
        assert_eq!(codes(&fx).await, expected);
    }
}

#[tokio::test]
async fn an_unknown_outcome_a_person_settles_as_failed_shows() {
    for kind in [EVALUATION, PROMOTION] {
        let fx = world(&[]).await;
        commit(&fx, kind, "first").await;
        let effect = outstanding(&fx, kind).await;
        record(
            &fx,
            &effect,
            AgentRunEffectOutcome::indeterminate("worker-lost", "the answer was lost"),
        )
        .await;
        assert_eq!(codes(&fx).await, [None, None], "nobody knows yet");

        abandon(&fx).await;

        let shown = shown(&fx).await;
        let failure = shown.failed_evaluation.or(shown.failed_promotion);
        let failure = failure.expect("it is shown");
        assert_eq!(failure.effect_id, effect.effect_id);
        assert_eq!(failure.error_code, "reconciliation-abandoned");
    }
}

#[tokio::test]
async fn an_older_evaluation_a_person_fails_late_is_told_apart_by_its_effect() {
    let fx = world(&[Judge::Satisfied]).await;
    commit(&fx, EVALUATION, "first").await;
    let first = outstanding(&fx, EVALUATION).await;
    let lost = AgentRunEffectOutcome::indeterminate("worker-lost", "the answer was lost");
    record(&fx, &first, lost).await;

    // An unknown outcome does not stop the run from evaluating again.
    commit(&fx, EVALUATION, "second").await;
    let second = outstanding(&fx, EVALUATION).await;
    abandon(&fx).await;
    let failure = shown(&fx).await.failed_evaluation.expect("it is shown");
    assert_eq!(failure.effect_id, first.effect_id);
    assert_ne!(failure.effect_id, second.effect_id);

    // The newer one completes, and both answers are there to read.
    answer(&fx, EVALUATION).await;
    let shown = shown(&fx).await;
    assert!(shown.evaluation.is_some());
    assert_eq!(shown.failed_evaluation, Some(failure));
}

#[tokio::test]
async fn a_run_with_no_such_failure_is_stored_and_shown_as_before() {
    let fx = world(&[Judge::Satisfied]).await;
    commit(&fx, EVALUATION, "first").await;
    answer(&fx, EVALUATION).await;
    let stored = serde_json::to_string(&loop_state(&fx).await).unwrap();
    let shown = shown(&fx).await;
    assert!(shown.evaluation.is_some());
    let shown = serde_json::to_string(&shown).unwrap();
    for text in [&stored, &shown] {
        assert!(!text.contains("failed_evaluation") && !text.contains("failed_promotion"));
    }
    // A record from before the fields has neither, and loads.
    let loaded: AgentLoopState = serde_json::from_str(&stored).unwrap();
    assert_eq!(loaded.failed_evaluation(), None);
    assert_eq!(loaded.failed_promotion(), None);
}
