//! An epoch's verdict decides its continuous goal (issue #293).
//!
//! When a goal names an evaluator, only that evaluator's verdict can decide it
//! on its criteria. A continuous goal's work is its epochs, and an epoch's run
//! can run the evaluator. The epoch's task keeps the verdict its run reports
//! while it is open, and its result carries the verdict to the root, which
//! decides the goal through the same core and fences its own door uses.

mod common;

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use common::ended_run::*;
use common::*;
use rakka_agent::testkit::ScriptedDispatcher;
use rakka_agent::{
    epoch_task_id_for_wake, evaluation_operation_id, load_agent_run_state, load_agent_task_state,
    wake_admission_command, AgentBudgetConsumption, AgentDispatchFuture, AgentEntityAddress,
    AgentEpochResult, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
    AgentExchangeReply, AgentGoalEvaluationExecutor, AgentGoalEvaluationFinding,
    AgentGoalEvaluationOutcome, AgentGoalEvaluationRecord, AgentGoalEvaluationRequest,
    AgentGoalEvidenceRef, AgentGoalStatus, AgentModelTurn, AgentOperationId, AgentOperationKind,
    AgentRevisionNumber, AgentRunEffect, AgentRunEffectKind, AgentRunEffectRequest,
    AgentRunEffectStatus, AgentRunEntityCommand, AgentRunScope, AgentSchemaPolicy, AgentTask,
    AgentTaskContent, AgentTaskCreation, AgentTaskEntityCommand, AgentTaskEntityReply,
    AgentTaskEntityStore, AgentTaskScope, AgentTaskState, AgentTaskStatus, AgentWakeBinding,
    AgentWakeDisposition, AgentWakeOutcome, ScheduleRevision, AGENT_GOAL_EVALUATION_PAYLOAD_TYPE,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentCorrelationId, AgentEphemeralCredential, AgentTimestampMillis};
use rakka_persistence::DurableStateStore;
use serde_json::json;

const TOOL: &str = "lookup";

/// The encodings captured before this change, at main `1fa0f7ae`. Never edit
/// them: a difference means a record with no verdict changed shape.
const BYTES_BEFORE_ISSUE_293: &str = include_str!("epoch_verdict_bytes_before.json");

fn proposing() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "resolved" })).expect("inline-bounded"),
        )
}

/// An application-owned evaluator that answers from a queue of outcomes
/// (`Satisfied` once the queue is empty). With `items` set it returns that
/// many classed evidence items of `artifact_bytes` each, so a test can make
/// the verdict large; otherwise it echoes the request's evidence.
struct QueuedEvaluator {
    outcomes: Mutex<VecDeque<AgentGoalEvaluationOutcome>>,
    items: usize,
    artifact_bytes: usize,
}

impl QueuedEvaluator {
    fn answering(outcomes: impl IntoIterator<Item = AgentGoalEvaluationOutcome>) -> Self {
        Self {
            outcomes: Mutex::new(outcomes.into_iter().collect()),
            items: 0,
            artifact_bytes: 0,
        }
    }

    fn satisfied() -> Self {
        Self::answering([AgentGoalEvaluationOutcome::Satisfied])
    }

    fn with_evidence(mut self, items: usize, artifact_bytes: usize) -> Self {
        self.items = items;
        self.artifact_bytes = artifact_bytes;
        self
    }
}

impl AgentGoalEvaluationExecutor for QueuedEvaluator {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        evaluation: &'a AgentGoalEvaluationRequest,
        _credential: Option<&'a AgentEphemeralCredential>,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentGoalEvaluationFinding> {
        let outcome = self
            .outcomes
            .lock()
            .expect("the queue is not poisoned")
            .pop_front()
            .unwrap_or(AgentGoalEvaluationOutcome::Satisfied);
        let evidence = if self.items == 0 {
            evaluation.evidence.clone()
        } else {
            evidence_items(self.items, self.artifact_bytes)
        };
        Box::pin(async move {
            Ok(AgentGoalEvaluationFinding::Evaluated {
                outcome,
                reason_code: "scripted".to_string(),
                evidence,
                evaluated_by: None,
            })
        })
    }
}

/// An artifact reference of exactly `target` serialized bytes.
fn artifact_of(target: usize) -> rakka_agent_workflow::ArtifactRef {
    let mut artifact = rakka_agent_workflow::ArtifactRef {
        artifact_id: "artifact-1".to_string(),
        kind: rakka_agent_workflow::ArtifactKind::File,
        uri: String::new(),
        checksum: None,
        content_type: None,
        byte_len: None,
        retention_class: None,
        encryption: None,
        redaction: rakka_agent_workflow::RedactionStatus::Unredacted,
        created_at: AgentTimestampMillis::new(1),
        metadata: rakka_agent_workflow::AgentAttributes::default(),
    };
    let base = serde_json::to_vec(&artifact).expect("encodes").len();
    artifact.uri = "u".repeat(target - base);
    artifact
}

fn evidence_items(count: usize, artifact_bytes: usize) -> Vec<AgentGoalEvidenceRef> {
    (0..count)
        .map(|_| AgentGoalEvidenceRef {
            class: "artifact".to_string(),
            artifact: Some(artifact_of(artifact_bytes)),
            digest: None,
        })
        .collect()
}

/// Which continuous root the world holds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Root {
    /// Agent-owned, with an evaluator; its own run fails before it evaluates.
    AgentOwned,
    /// Human-owned, with a goal binding and no goal record: the continuous
    /// example's shape.
    NoGoalRecord,
}

/// The world: the root's own run (agent-owned only) calls a tool that is down
/// and fails; every turn after that is an epoch's, and each proposes.
fn fixture(root: Root, evaluator: QueuedEvaluator) -> Fixture {
    let mut dispatcher = ScriptedDispatcher::new();
    if root == Root::AgentOwned {
        dispatcher = dispatcher.with_turn(calling(TOOL, json!({ "n": 1 })));
    }
    for _epoch in 0..4 {
        dispatcher = dispatcher.with_turn(proposing());
    }
    Fixture::new(
        dispatcher
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down")
            .with_goal_evaluation_executor(Arc::new(evaluator)),
    )
}

/// Creates the root, and for an agent-owned one drives its own run until it
/// has failed and its budget is home.
async fn create_root(fx: &Fixture, root: Root) {
    fx.instantiate_agent().await;
    let command = match root {
        Root::AgentOwned => AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, TASK, "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(AgentTaskCreation {
                definition: unbounded_task_definition(),
                input: AgentTaskContent::inline(json!({ "ticket": 1 })).expect("inline-bounded"),
                assignee: Some(agent_id()),
                team: None,
                goal: Some(goal_id()),
                goal_mode: continuous_goal_mode(wake_policy()),
                goal_spec: Some(Box::new(goal_spec_draft(goal_spec_with_evaluator(), true))),
                parent: None,
                dependencies: Vec::new(),
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            }),
        },
        Root::NoGoalRecord => {
            continuous_control_creation_command(continuous_goal_mode(wake_policy()))
        }
    };
    let reply = fx
        .apply_task_command(command)
        .await
        .expect("the root creates");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    if root == Root::AgentOwned {
        fail_own_run(fx).await;
        for _pass in 0..2 {
            fx.settle_task_at(&task_scope())
                .await
                .expect("the root settles");
        }
    }
}

async fn settle_run(fx: &Fixture, scope: &AgentRunScope) {
    let mut run = fx.run_at(scope);
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
}

/// Drives the root's own run until it has failed and its budget is home.
async fn fail_own_run(fx: &Fixture) {
    fx.pump().await.expect("the loop stops");
    for _round in 0..8 {
        if fx.task_snapshot().await.outstanding_escrow == 0 {
            break;
        }
        settle_run(fx, &run_scope()).await;
    }
    assert_eq!(
        run_status(fx, &run_scope()).await,
        Some(rakka_agent::AgentRunStatus::Failed),
        "the root's own run failed"
    );
}

async fn deliver_wake(fx: &Fixture, binding: &AgentWakeBinding) -> AgentWakeDisposition {
    let reply = fx
        .apply_task_command(wake_admission_command(binding.clone()).expect("derives"))
        .await
        .expect("the wake is delivered");
    let outcome = match reply {
        AgentTaskEntityReply::Applied { outcome } | AgentTaskEntityReply::Duplicate { outcome } => {
            outcome
        }
        other => panic!("the wake was not recorded: {other:?}"),
    };
    match outcome.wake {
        Some(AgentWakeOutcome::Disposition(disposition)) => disposition,
        other => panic!("no disposition: {other:?}"),
    }
}

/// Admits the occurrence due at `due_at` and settles until its epoch's run
/// holds its first model call, unanswered: the epoch is open and its run live.
async fn hold_epoch(fx: &Fixture, due_at: u64) -> (AgentTaskScope, AgentRunScope) {
    let binding = scheduled_wake_binding(due_at, ScheduleRevision::INITIAL);
    let disposition = deliver_wake(fx, &binding).await;
    assert!(disposition.is_admission(), "{disposition:?}");
    let (epoch, run) = epoch_scopes_for(binding.wake_id());
    for _round in 0..16 {
        for scope in [task_scope(), epoch.clone()] {
            fx.settle_task_at(&scope).await.expect("the task settles");
        }
        let mut entity = fx.run_at(&run);
        if entity.recover(fx.now()).await.is_ok() {
            entity
                .settle_side_effects(&fx.router, fx.now())
                .await
                .expect("the run settles");
        }
        let held = load_agent_run_state(&fx.runs, &run, &AgentSchemaPolicy::default())
            .await
            .expect("the run state loads")
            .and_then(|state| state.loop_state().map(|held| held.effects().to_vec()))
            .unwrap_or_default()
            .iter()
            .any(|effect| {
                effect.kind() == AgentRunEffectKind::ModelCall
                    && effect.status == AgentRunEffectStatus::Ready
            });
        if held {
            return (epoch, run);
        }
    }
    panic!("the epoch's run never sent its model call");
}

async fn stored_state(fx: &Fixture, scope: &AgentTaskScope) -> AgentTaskState {
    fx.tasks
        .load(&scope.persistence_id())
        .await
        .expect("the task record loads")
        .expect("the task record exists")
        .state
}

async fn stored_task(fx: &Fixture, scope: &AgentTaskScope) -> AgentTask {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .expect("the task exists")
        .task()
        .cloned()
        .expect("the task is created")
}

/// An epoch result with fixed values, the shape every build has sent.
fn fixed_epoch_result() -> AgentEpochResult {
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    AgentEpochResult {
        wake: binding.wake_id().clone(),
        task: epoch_task_id_for_wake(binding.wake_id()).expect("the epoch derives"),
        status: AgentTaskStatus::Completed,
        consumed: AgentBudgetConsumption::zero(),
        result_digest: None,
        verdict: None,
    }
}

/// The three encodings: a fixed epoch result, an open epoch task, and the
/// continuous root that has it out.
async fn current_encodings() -> serde_json::Value {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, _run) = hold_epoch(&fx, 5).await;
    json!({
        "epoch_result": serde_json::to_string(&fixed_epoch_result()).expect("encodes"),
        "epoch_task": serde_json::to_string(&stored_state(&fx, &epoch).await).expect("encodes"),
        "root": serde_json::to_string(&stored_state(&fx, &task_scope()).await).expect("encodes"),
    })
}

/// Records with no verdict keep the bytes they had before this change, so an
/// earlier build reads and writes them as it always has.
#[tokio::test]
async fn records_with_no_verdict_keep_their_bytes() {
    let current = current_encodings().await;
    if std::env::var_os("RAKKA_CAPTURE_EPOCH_VERDICT_BYTES").is_some() {
        println!(
            "{}",
            serde_json::to_string_pretty(&current).expect("encodes")
        );
        return;
    }
    let before: serde_json::Value =
        serde_json::from_str(BYTES_BEFORE_ISSUE_293).expect("the captured bytes parse");
    for name in ["epoch_result", "epoch_task", "root"] {
        assert_eq!(current[name], before[name], "{name} changed shape");
    }
    let old: AgentEpochResult = serde_json::from_str(
        before["epoch_result"]
            .as_str()
            .expect("the captured result is a string"),
    )
    .expect("an old result decodes");
    assert_eq!(old, fixed_epoch_result());
}

/// What the run's evaluation cell holds once its report has been answered:
/// whether it was reported, the door's refusal code, and the record.
async fn evaluation_cell(
    fx: &Fixture,
    run: &AgentRunScope,
) -> (bool, Option<String>, AgentGoalEvaluationRecord) {
    let state = load_agent_run_state(&fx.runs, run, &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists");
    let cell = state
        .loop_state()
        .and_then(|held| held.goal_evaluation())
        .cloned()
        .expect("the run holds an evaluation");
    (cell.reported, cell.refusal.clone(), *cell.record)
}

/// The run's outstanding goal-evaluation effect.
async fn evaluation_effect(fx: &Fixture, run: &AgentRunScope) -> AgentRunEffect {
    load_agent_run_state(&fx.runs, run, &AgentSchemaPolicy::default())
        .await
        .expect("the run state loads")
        .expect("the run exists")
        .loop_state()
        .expect("the loop state exists")
        .effects()
        .iter()
        .find(|effect| {
            effect.kind() == AgentRunEffectKind::GoalEvaluationCall && effect.is_outstanding()
        })
        .cloned()
        .expect("an evaluation effect is outstanding")
}

/// Evaluates the goal on `run`, and answers the evaluation as the dispatcher
/// would. The answering transition reports the verdict to the run's task in
/// the same sweep.
async fn evaluate(
    fx: &Fixture,
    run: &AgentRunScope,
    step: &str,
) -> (bool, Option<String>, AgentGoalEvaluationRecord) {
    let mut request = goal_evaluation_request(AgentRevisionNumber::INITIAL);
    request.goal = goal_id();
    let mut entity = fx.run_at(run);
    entity.recover(fx.now()).await.expect("the run recovers");
    entity
        .apply(
            AgentRunEntityCommand::EvaluateGoal {
                operation_id: evaluation_operation_id(run, step).expect("the operation id derives"),
                evaluation: Box::new(request),
            },
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the evaluation commits");

    let effect = evaluation_effect(fx, run).await;
    let AgentRunEffectRequest::Evaluation { evaluation } = &effect.request else {
        panic!("the effect carries an evaluation request");
    };
    let mut entity = fx.run_at(run);
    entity.recover(fx.now()).await.expect("the run recovers");
    let grant = entity
        .state()
        .expect("the state reads")
        .loop_state()
        .expect("the loop state exists")
        .grant_for(&effect)
        .cloned();
    let outcome = fx
        .dispatcher
        .evaluation_outcome(run, &effect, evaluation, grant.as_ref(), fx.now())
        .await;
    entity
        .apply(
            AgentRunEntityCommand::RecordEffectResult {
                operation_id: effect
                    .result_operation_id(run)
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
        .expect("the evaluation result applies");
    evaluation_cell(fx, run).await
}

async fn goal_status(fx: &Fixture) -> Option<AgentGoalStatus> {
    fx.task_snapshot().await.goal_state.map(|goal| goal.status)
}

/// Hands `scope`'s task `envelope`, and returns its reply.
async fn hand(
    fx: &Fixture,
    scope: &AgentTaskScope,
    envelope: &AgentExchangeEnvelope,
) -> AgentExchangeReply {
    let mut task = AgentTaskEntityStore::new(
        scope.clone(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone());
    task.recover(fx.now()).await.expect("the task recovers");
    task.accept(envelope, &fx.router, fx.now())
        .await
        .expect("the exchange is answered")
}

/// Rewrites `scope`'s stored input to `pad`, so the record is as large as a
/// test needs it.
async fn write_input(fx: &Fixture, scope: &AgentTaskScope, pad: String) {
    let id = scope.persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    let mut value = serde_json::to_value(&record.state).expect("the task state serializes");
    value["task"]["input"] = json!({ "inline": pad });
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.tasks
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
}

/// Pads `scope`'s stored record to exactly `target` materialized bytes.
async fn pad_to(fx: &Fixture, scope: &AgentTaskScope, target: usize) {
    write_input(fx, scope, String::new()).await;
    let unpadded = stored_task(fx, scope).await.materialized_size_bytes();
    assert!(
        unpadded < target,
        "{unpadded} is under {target} before padding"
    );
    write_input(fx, scope, "x".repeat(target - unpadded)).await;
    assert_eq!(
        stored_task(fx, scope).await.materialized_size_bytes(),
        target
    );
}

#[tokio::test]
async fn an_epochs_run_verdict_is_kept_by_its_task() {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;

    let (reported, refusal, record) = evaluate(&fx, &run, "1").await;
    assert!(reported, "the report was answered");
    assert_eq!(refusal, None, "the epoch took the report");

    let task = stored_task(&fx, &epoch).await;
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    let kept = task.epoch_verdict.expect("the epoch keeps the verdict");
    assert_eq!(kept.outcome, AgentGoalEvaluationOutcome::Satisfied);
    assert_eq!(kept.goal, goal_id());
    assert_eq!(*kept, record);
    assert_eq!(
        goal_status(&fx).await,
        Some(AgentGoalStatus::Active),
        "nothing is decided before the epoch ends"
    );
}

#[tokio::test]
async fn a_later_verdict_from_the_same_epoch_replaces_the_earlier() {
    let fx = fixture(
        Root::AgentOwned,
        QueuedEvaluator::answering([
            AgentGoalEvaluationOutcome::NotSatisfied,
            AgentGoalEvaluationOutcome::Satisfied,
        ]),
    );
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;

    let (_, first, _) = evaluate(&fx, &run, "1").await;
    assert_eq!(first, None);
    let (_, second, record) = evaluate(&fx, &run, "2").await;
    assert_eq!(second, None);

    let kept = stored_task(&fx, &epoch)
        .await
        .epoch_verdict
        .expect("the epoch keeps a verdict");
    assert_eq!(kept.outcome, AgentGoalEvaluationOutcome::Satisfied);
    assert_eq!(*kept, record, "the later verdict replaced the earlier");
}

/// A report that reaches an epoch which has ended is refused: its result may
/// already be owed, so a verdict could no longer ride on it. Every end clears
/// the assignment, so the sender fence answers first.
#[tokio::test]
async fn a_report_to_an_ended_epoch_is_refused_as_forged() {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    let (_, _, record) = evaluate(&fx, &run, "1").await;
    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");
    assert_eq!(
        stored_task(&fx, &epoch).await.status,
        AgentTaskStatus::Completed
    );

    let operation_id = evaluation_operation_id(&run, "late").expect("the operation id derives");
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::GoalEvaluation,
        AgentEntityAddress::Run(run.clone()),
        AgentEntityAddress::Task(epoch.clone()),
        AgentExchangePayload::encode(AGENT_GOAL_EVALUATION_PAYLOAD_TYPE, &record)
            .expect("the record encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        fx.now(),
    )
    .expect("the envelope builds");
    let reply = hand(&fx, &epoch, &envelope).await;
    assert_eq!(
        reply.result().status().rejection_code(),
        Some("task-goal-evaluation-forged")
    );
    assert_eq!(
        stored_task(&fx, &epoch).await.epoch_verdict.as_deref(),
        Some(&record),
        "the kept verdict is unchanged"
    );
}

/// A verdict the epoch has no room for is refused, and keeps nothing: the
/// epoch's own lifecycle keeps the room its reserve holds.
#[tokio::test]
async fn an_epoch_with_no_room_refuses_the_verdict() {
    let fx = fixture(
        Root::AgentOwned,
        QueuedEvaluator::satisfied().with_evidence(4, 2_048),
    );
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    let padded = 20_000;
    pad_to(&fx, &epoch, padded).await;

    let (reported, refusal, record) = evaluate(&fx, &run, "1").await;
    let verdict = serde_json::to_vec(&record).expect("encodes").len();
    assert!(reported);
    assert_eq!(
        refusal.as_deref(),
        Some("task-state-too-large"),
        "an epoch of {padded} bytes has no room for a verdict of {verdict} under the reserve"
    );
    assert!(stored_task(&fx, &epoch).await.epoch_verdict.is_none());

    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");
    assert_eq!(
        stored_task(&fx, &epoch).await.status,
        AgentTaskStatus::Completed,
        "its result still fits"
    );
}

/// An epoch of a root with a goal binding and no goal record (the continuous
/// example's shape) keeps its run's verdict now, where its report was refused
/// `task-goal-not-coordinated`. The root turns it down when it arrives.
#[tokio::test]
async fn an_epoch_of_a_root_with_no_goal_record_keeps_the_verdict() {
    let fx = fixture(Root::NoGoalRecord, QueuedEvaluator::satisfied());
    create_root(&fx, Root::NoGoalRecord).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;

    let (reported, refusal, _) = evaluate(&fx, &run, "1").await;
    assert!(reported);
    assert_eq!(refusal, None);
    assert!(stored_task(&fx, &epoch).await.epoch_verdict.is_some());
}
