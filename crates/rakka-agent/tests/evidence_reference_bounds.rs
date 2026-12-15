//! Evidence references are bounded where they arrive (issue #259).
//!
//! A claim's or an evaluation's evidence reference past its serialized byte
//! bound is refused at the door, or fails the evaluation that built it. A
//! stored record is never re-judged by the bound.

mod common;

use std::sync::{Arc, Mutex};

use common::{
    goal_evaluation_request, goal_spec, goal_spec_draft, goal_spec_with_evaluator,
    goal_task_creation_command, run_scope, task_definition, Fixture,
};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    claim_append_operation_id, evaluation_operation_id, AgentClaimAppendExecutor,
    AgentClaimAppendFinding, AgentClaimAppendProvenance, AgentClaimAppendRequest,
    AgentClaimObjectRequest, AgentCommunalClaimId, AgentDispatchFuture,
    AgentGoalEvaluationExecutor, AgentGoalEvaluationFinding, AgentGoalEvaluationOutcome,
    AgentGoalEvaluationRequest, AgentGoalEvidenceRef, AgentModelTurn, AgentModelUsage,
    AgentRevisionNumber, AgentRunEffect, AgentRunEffectKind, AgentRunEffectRequest,
    AgentRunEffectStatus, AgentRunEntityCommand, AgentRunScope, AgentTaskContent, KnowledgeSpaceId,
    AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES, AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{
    AgentAttributes, AgentEphemeralCredential, AgentTimestampMillis, ArtifactKind, ArtifactRef,
    PrincipalRef, RedactionStatus,
};
use serde_json::json;

/// An artifact reference whose serialized form is exactly `target` bytes.
fn artifact_of(target: usize) -> ArtifactRef {
    let mut artifact = ArtifactRef {
        artifact_id: "artifact-1".to_string(),
        kind: ArtifactKind::File,
        uri: String::new(),
        checksum: None,
        content_type: None,
        byte_len: None,
        retention_class: None,
        encryption: None,
        redaction: RedactionStatus::Unredacted,
        created_at: AgentTimestampMillis::new(1),
        metadata: AgentAttributes::default(),
    };
    let base = serde_json::to_vec(&artifact).expect("encodes").len();
    artifact.uri = "u".repeat(target - base);
    assert_eq!(
        serde_json::to_vec(&artifact).expect("encodes").len(),
        target
    );
    artifact
}

struct CountingClaimExecutor {
    seen: Mutex<usize>,
}

impl AgentClaimAppendExecutor for CountingClaimExecutor {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _append: &'a AgentClaimAppendRequest,
        _provenance: &'a AgentClaimAppendProvenance,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentClaimAppendFinding> {
        *self.seen.lock().expect("the counter is not poisoned") += 1;
        Box::pin(async move {
            Ok(AgentClaimAppendFinding::Appended {
                claim: AgentCommunalClaimId::new("claim-1").expect("the claim id is valid"),
            })
        })
    }
}

fn claim_request(evidence: Vec<ArtifactRef>) -> AgentClaimAppendRequest {
    AgentClaimAppendRequest {
        space: KnowledgeSpaceId::new("space-alpha").expect("the space id is valid"),
        subject: "finding".to_string(),
        predicate: "links".to_string(),
        object: AgentClaimObjectRequest::Value(
            AgentTaskContent::inline(json!({ "note": "observed" }))
                .expect("the object is inline-bounded"),
        ),
        confidence_bps: 5_000,
        classification: rakka_agent::MemoryClassification::Unclassified,
        evidence,
        requested_by: PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "researcher".to_string(),
            display_name: None,
        },
    }
}

async fn stored_revision(fx: &Fixture) -> impl PartialEq + std::fmt::Debug {
    use rakka_persistence::DurableStateStore;
    fx.runs
        .load(&run_scope().persistence_id())
        .await
        .expect("the store loads")
        .expect("the run is stored")
        .revision
}

async fn loop_effects(fx: &Fixture) -> Vec<AgentRunEffect> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    run.state()
        .expect("state")
        .loop_state()
        .map(|loop_state| loop_state.effects().to_vec())
        .unwrap_or_default()
}

#[tokio::test]
async fn append_claim_refuses_an_oversized_evidence_reference_at_the_door() {
    let executor = Arc::new(CountingClaimExecutor {
        seen: Mutex::new(0),
    });
    let fx = Fixture::new(ScriptedDispatcher::new().with_claim_append_executor(executor));
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.knowledge_spaces
        .insert(KnowledgeSpaceId::new("space-alpha").expect("the space id is valid"));
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");

    let revision_before = stored_revision(&fx).await;
    let scope = run_scope();
    let apply = |step: &'static str, request: AgentClaimAppendRequest| {
        let fx = &fx;
        let scope = scope.clone();
        async move {
            let mut run = fx.run();
            run.recover(fx.now()).await.expect("recover");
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
    };

    let error = apply(
        "append-oversized",
        claim_request(vec![artifact_of(
            AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES + 1,
        )]),
    )
    .await
    .expect_err("an oversized reference refuses");
    assert_eq!(error.code(), "run-claim-append-invalid");
    assert_eq!(
        stored_revision(&fx).await,
        revision_before,
        "the stored record is unchanged"
    );
    assert!(
        loop_effects(&fx)
            .await
            .iter()
            .all(|effect| effect.kind() != AgentRunEffectKind::ClaimAppendCall),
        "a refused append commits no effect"
    );

    apply(
        "append-at-bound",
        claim_request(vec![artifact_of(
            AGENT_COMMUNAL_CLAIM_EVIDENCE_REF_MAX_BYTES,
        )]),
    )
    .await
    .expect("a reference at the bound commits");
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

/// An evaluator whose finding carries one artifact of a fixed size.
struct ArtifactEvaluator {
    artifact_bytes: usize,
}

impl AgentGoalEvaluationExecutor for ArtifactEvaluator {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _evaluation: &'a AgentGoalEvaluationRequest,
        _credential: Option<&'a AgentEphemeralCredential>,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentGoalEvaluationFinding> {
        Box::pin(async move {
            Ok(AgentGoalEvaluationFinding::Evaluated {
                outcome: AgentGoalEvaluationOutcome::Satisfied,
                reason_code: "scripted".to_string(),
                evidence: vec![AgentGoalEvidenceRef {
                    class: "artifact".to_string(),
                    artifact: Some(artifact_of(self.artifact_bytes)),
                    digest: None,
                }],
                evaluated_by: None,
            })
        })
    }
}

fn evaluation_fixture(executor: Option<Arc<dyn AgentGoalEvaluationExecutor>>) -> Fixture {
    let dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new().with_turn_for(1, text_turn("investigating the ticket")),
    );
    let dispatcher = match executor {
        Some(executor) => dispatcher.with_goal_evaluation_executor(executor),
        None => dispatcher,
    };
    Fixture::with_sink(
        dispatcher,
        rakka_agent::InMemoryAgentRunEffectSink::new(),
        rakka_agent::AgentEffectPolicies::default(),
        Arc::new(std::sync::atomic::AtomicU64::new(1)),
    )
}

async fn create_goal_task(fx: &Fixture) {
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec_with_evaluator(), true),
    ))
    .await
    .expect("the goal-bearing creation applies");
}

async fn evaluate(
    fx: &Fixture,
    step: &str,
    request: AgentGoalEvaluationRequest,
) -> Result<rakka_agent::AgentRunEntityReply, rakka_agent::AgentRunError> {
    let mut run = fx.run();
    run.recover(fx.now()).await?;
    run.apply(
        AgentRunEntityCommand::EvaluateGoal {
            operation_id: evaluation_operation_id(&run_scope(), step)
                .expect("the operation id derives"),
            evaluation: Box::new(request),
        },
        &fx.router,
        fx.now(),
    )
    .await
}

#[tokio::test]
async fn evaluate_goal_refuses_an_oversized_evidence_artifact_at_the_door() {
    let fx = evaluation_fixture(None);
    create_goal_task(&fx).await;

    let mut request = goal_evaluation_request(AgentRevisionNumber::INITIAL);
    request.evidence[0].artifact = Some(artifact_of(AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES + 1));
    let error = evaluate(&fx, "1", request)
        .await
        .expect_err("an oversized artifact refuses");
    assert_eq!(error.code(), "run-goal-evaluation-invalid");
    assert!(
        loop_effects(&fx)
            .await
            .iter()
            .all(|effect| effect.kind() != AgentRunEffectKind::GoalEvaluationCall),
        "a refused evaluation commits no effect"
    );

    let mut at_bound = goal_evaluation_request(AgentRevisionNumber::INITIAL);
    at_bound.evidence[0].artifact = Some(artifact_of(AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES));
    evaluate(&fx, "2", at_bound)
        .await
        .expect("an artifact at the bound commits");
}

#[tokio::test]
async fn an_evaluator_returning_an_oversized_artifact_fails_the_evaluation() {
    let fx = evaluation_fixture(Some(Arc::new(ArtifactEvaluator {
        artifact_bytes: AGENT_GOAL_EVIDENCE_ARTIFACT_MAX_BYTES + 1,
    })));
    create_goal_task(&fx).await;
    evaluate(
        &fx,
        "1",
        goal_evaluation_request(AgentRevisionNumber::INITIAL),
    )
    .await
    .expect("the evaluation commits");

    let effect = loop_effects(&fx)
        .await
        .into_iter()
        .find(|effect| {
            effect.kind() == AgentRunEffectKind::GoalEvaluationCall && effect.is_outstanding()
        })
        .expect("an evaluation effect is outstanding");
    let AgentRunEffectRequest::Evaluation { evaluation } = &effect.request else {
        panic!("the effect carries an evaluation request");
    };
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let outcome = fx
        .dispatcher
        .evaluation_outcome(&run_scope(), &effect, evaluation, None, fx.now())
        .await;
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: effect
                .result_operation_id(&run_scope())
                .expect("the result operation id derives"),
            effect_id: effect.effect_id.clone(),
            generation: effect.generation,
            attempt: 1,
            fence: 0,
            outcome: Box::new(outcome),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the failed result applies");

    let failed = loop_effects(&fx)
        .await
        .into_iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::GoalEvaluationCall)
        .expect("the effect is held");
    assert_eq!(failed.status, AgentRunEffectStatus::Failed);
    assert_eq!(
        failed.last_error_code.as_deref(),
        Some("evaluation-record-invalid")
    );
    assert!(
        !fx.run_snapshot()
            .await
            .expect("the run exists")
            .status
            .is_terminal(),
        "the run stays live"
    );
}
