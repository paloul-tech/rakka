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
use rakka_agent::testkit::{CapturingSubscriber, ScriptedDispatcher};
use rakka_agent::{
    epoch_result_operation_id, epoch_task_id_for_wake, evaluation_operation_id,
    load_agent_run_state, load_agent_task_state, wake_admission_command, AgentBudgetConsumption,
    AgentDispatchFuture, AgentEntityAddress, AgentEpochResult, AgentExchangeEnvelope,
    AgentExchangeKind, AgentExchangePayload, AgentExchangeReply, AgentGoalEvaluationExecutor,
    AgentGoalEvaluationFinding, AgentGoalEvaluationOutcome, AgentGoalEvaluationRecord,
    AgentGoalEvaluationRequest, AgentGoalEvidenceRef, AgentGoalStatus, AgentGoalTerminalReason,
    AgentModelTurn, AgentOperationId, AgentOperationKind, AgentRevisionNumber, AgentRunEffect,
    AgentRunEffectKind, AgentRunEffectRequest, AgentRunEffectStatus, AgentRunEntityCommand,
    AgentRunScope, AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskCreation,
    AgentTaskEntityCommand, AgentTaskEntityReply, AgentTaskEntityStore, AgentTaskHistoryKind,
    AgentTaskScope, AgentTaskState, AgentTaskStatus, AgentTaskTerminalReason, AgentWakeBinding,
    AgentWakeDisposition, AgentWakeOutcome, ScheduleRevision, AGENT_EPOCH_RESULT_PAYLOAD_TYPE,
    AGENT_GOAL_EVALUATION_PAYLOAD_TYPE, AGENT_GOAL_REASON_MAX_LENGTH,
    AGENT_TASK_MATERIALIZED_MAX_BYTES, AGENT_TASK_STATE_GROWTH_RESERVE_BYTES,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION, METRIC_AGENT_EPOCHS,
};
use rakka_agent_workflow::{AgentCorrelationId, AgentEphemeralCredential, AgentTimestampMillis};
use rakka_core::InMemoryMetricsRecorder;
use rakka_persistence::DurableStateStore;
use serde_json::json;

const TOOL: &str = "lookup";

/// The encodings captured before issue #293, at main `1fa0f7ae`. A difference
/// means a record with no verdict changed shape. When a later change alters the
/// shape on purpose (a new field, or this file's fixture), check that nothing
/// else differs, then capture them again on that change: run
/// `records_with_no_verdict_keep_their_bytes` with
/// `RAKKA_CAPTURE_EPOCH_VERDICT_BYTES=1`, write what it prints to the file, and
/// name the change here. Never edit the file by hand, and never capture again
/// to silence a difference you cannot name.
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
    /// Human-owned, with an evaluator: it never has a run of its own.
    HumanOwned,
    /// Human-owned, with a goal binding and no goal record: the continuous
    /// example's shape.
    NoGoalRecord,
}

/// The world: the root's own run (agent-owned only) calls a tool that is down
/// and fails; every turn after that is an epoch's, and each proposes.
fn fixture(root: Root, evaluator: QueuedEvaluator) -> Fixture {
    fixture_with(root, evaluator, proposing())
}

/// [`fixture`], with every epoch's turn `epoch_turn`.
fn fixture_with(root: Root, evaluator: QueuedEvaluator, epoch_turn: AgentModelTurn) -> Fixture {
    let mut dispatcher = ScriptedDispatcher::new();
    if root == Root::AgentOwned {
        dispatcher = dispatcher.with_turn(calling(TOOL, json!({ "n": 1 })));
    }
    for _epoch in 0..4 {
        dispatcher = dispatcher.with_turn(epoch_turn.clone());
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
    create_root_with(fx, root, goal_spec_with_evaluator()).await;
}

/// [`create_root`], under the goal contract `spec`.
async fn create_root_with(fx: &Fixture, root: Root, spec: rakka_agent::AgentGoalSpec) {
    instantiate_and_create(fx, root, spec).await;
    if root == Root::AgentOwned {
        fail_own_run(fx).await;
        for _pass in 0..2 {
            fx.settle_task_at(&task_scope())
                .await
                .expect("the root settles");
        }
    }
}

/// The creation half of [`create_root_with`]: an agent-owned root's own run is
/// not driven.
async fn instantiate_and_create(fx: &Fixture, root: Root, spec: rakka_agent::AgentGoalSpec) {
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
                goal_spec: Some(Box::new(goal_spec_draft(spec, true))),
                parent: None,
                dependencies: Vec::new(),
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            }),
        },
        Root::HumanOwned => continuous_goal_control_creation_command(
            continuous_goal_mode(wake_policy()),
            goal_spec_draft(spec, true),
        ),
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
    // A capture fails, so it never passes for a check.
    assert!(
        std::env::var_os("RAKKA_CAPTURE_EPOCH_VERDICT_BYTES").is_none(),
        "captured, and nothing checked:\n{}",
        serde_json::to_string_pretty(&current).expect("encodes")
    );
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

/// A later verdict the epoch has no room for drops the earlier one too: the
/// evaluator has superseded it, so it must not decide the goal. The goal
/// stays undecided, for another verdict to decide.
#[tokio::test]
async fn a_later_verdict_with_no_room_drops_the_earlier_one() {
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
    assert_eq!(first, None, "the epoch kept the first verdict");
    // The epoch grows past its reserve line after it kept the first verdict,
    // so a replacement of the same size no longer fits.
    pad_to(
        &fx,
        &epoch,
        AGENT_TASK_MATERIALIZED_MAX_BYTES - AGENT_TASK_STATE_GROWTH_RESERVE_BYTES + 128,
    )
    .await;

    let (_, second, _) = evaluate(&fx, &run, "2").await;
    assert_eq!(second.as_deref(), Some("task-state-too-large"));
    assert!(
        stored_task(&fx, &epoch).await.epoch_verdict.is_none(),
        "the superseded verdict is not kept"
    );

    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");
    assert_eq!(
        status_at(&fx, &epoch).await,
        Some(AgentTaskStatus::Completed)
    );
    assert_eq!(
        root_goal(&fx).await,
        (AgentGoalStatus::Active, None),
        "the goal is not decided on a verdict the evaluator superseded"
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

// --- the root decides --------------------------------------------------------

/// A task's status, when it exists.
async fn status_at(fx: &Fixture, scope: &AgentTaskScope) -> Option<AgentTaskStatus> {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .and_then(|state| state.task().map(|task| task.status))
}

/// The root's goal: its status, and the reason it was decided for.
async fn root_goal(fx: &Fixture) -> (AgentGoalStatus, Option<AgentGoalTerminalReason>) {
    let root = stored_task(fx, &task_scope()).await;
    let goal = root.goal_state.as_deref().expect("the root has a goal");
    (
        goal.status(),
        goal.terminal().map(|decision| decision.reason.clone()),
    )
}

/// The wakes whose epochs the root's controller holds a place for.
async fn active_wakes(fx: &Fixture) -> Vec<rakka_agent::AgentWakeId> {
    stored_task(fx, &task_scope())
        .await
        .wake_controller
        .as_ref()
        .expect("the controller exists")
        .active()
        .iter()
        .map(|active| active.binding().wake_id().clone())
        .collect()
}

/// The detail of the root's last `epoch-settled` history row.
async fn last_settled_detail(fx: &Fixture) -> String {
    task_history(fx)
        .await
        .into_iter()
        .rev()
        .find(|entry| entry.kind == AgentTaskHistoryKind::EpochSettled)
        .map(|entry| entry.detail)
        .expect("an epoch settled")
}

async fn settle_root(fx: &Fixture, passes: usize) {
    for _pass in 0..passes {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
}

/// The root ended for its goal's decision.
#[track_caller]
fn assert_ended_for(
    task: &rakka_agent::AgentTaskSnapshot,
    reason: AgentGoalTerminalReason,
    goal: AgentGoalStatus,
) {
    assert_eq!(task.status, AgentTaskStatus::Cancelled, "the root ended");
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: format!("goal-{}", reason.code()),
        })
    );
    assert_eq!(task.goal_state.as_ref().map(|view| view.status), Some(goal));
}

/// The reply the epoch holds to the result it sent its root, as its journal
/// records it.
async fn epoch_results_reply(fx: &Fixture, epoch: &AgentTaskScope) -> Option<String> {
    let state = stored_state(fx, epoch).await;
    let journal = serde_json::to_value(&state).expect("the state serializes")["journal"].take();
    journal["settled"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["kind"] == "epoch-result")
        .map(|entry| match &entry["result"]["status"] {
            serde_json::Value::String(status) => status.clone(),
            other => other.to_string(),
        })
}

/// The epoch result of `wake`'s epoch, carrying `payload` as its JSON, as
/// the epoch would send it to the root.
fn epoch_result_envelope(
    wake: &rakka_agent::AgentWakeId,
    payload: serde_json::Value,
) -> AgentExchangeEnvelope {
    let operation_id =
        epoch_result_operation_id(&tenant(), &goal_id(), wake).expect("the operation id derives");
    let epoch = AgentTaskScope::new(
        tenant(),
        epoch_task_id_for_wake(wake).expect("the epoch derives"),
    )
    .expect("the epoch scope is valid");
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::EpochResult,
        AgentEntityAddress::Task(epoch),
        AgentEntityAddress::Task(task_scope()),
        AgentExchangePayload::encode(AGENT_EPOCH_RESULT_PAYLOAD_TYPE, &payload)
            .expect("the payload encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        AgentTimestampMillis::new(200_000),
    )
    .expect("the envelope builds")
}

/// A completed epoch's result for `wake`, carrying `verdict`, as JSON.
fn completed_result(
    wake: &rakka_agent::AgentWakeId,
    verdict: Option<serde_json::Value>,
) -> serde_json::Value {
    let mut value = serde_json::to_value(AgentEpochResult {
        wake: wake.clone(),
        task: epoch_task_id_for_wake(wake).expect("the epoch derives"),
        status: AgentTaskStatus::Completed,
        consumed: AgentBudgetConsumption::zero(),
        result_digest: None,
        verdict: None,
    })
    .expect("the result encodes");
    if let Some(verdict) = verdict {
        value["verdict"] = verdict;
    }
    value
}

/// [`completed_result`] for an epoch that was cancelled.
fn cancelled_result(
    wake: &rakka_agent::AgentWakeId,
    verdict: serde_json::Value,
) -> serde_json::Value {
    let mut value = completed_result(wake, Some(verdict));
    value["status"] = serde_json::to_value(AgentTaskStatus::Cancelled).expect("encodes");
    value
}

/// A wake policy that lets two epochs run at once. Each may loop once: an
/// unbounded dimension would take all the root has left for the first.
fn parallel_policy() -> rakka_agent::AgentWakePolicy {
    let mut budget = rakka_agent::AgentBudgetAllocation::unbounded();
    budget.set(rakka_agent::AgentBudgetDimension::ModelCalls, Some(4));
    budget.set(rakka_agent::AgentBudgetDimension::LoopIterations, Some(1));
    rakka_agent::AgentWakePolicy::new(
        [rakka_agent::AgentWakeTriggerKind::DurableTimer],
        budget,
        Some(60_000),
    )
    .expect("the wake policy is valid")
    .with_parallel_epochs(
        2,
        rakka_agent::AgentPolicyRef::new("merge-results").expect("a valid policy ref"),
    )
    .expect("the parallel policy is valid")
}

/// Settles an agent-owned root and its own run until the run holds its first
/// model call unanswered.
async fn hold_own_run(fx: &Fixture) {
    for _round in 0..16 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
        let mut entity = fx.run_at(&run_scope());
        if entity.recover(fx.now()).await.is_ok() {
            entity
                .settle_side_effects(&fx.router, fx.now())
                .await
                .expect("the run settles");
        }
        let held = load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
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
            return;
        }
    }
    panic!("the root's run never sent its model call");
}

/// Case (a) of issue #293: an agent-owned continuous root whose own run has
/// failed is decided by its epoch's verdict. The decision retires the gate,
/// so the wake parked behind the epoch starts nothing, and the root then ends
/// for its decided goal (issue #273).
#[tokio::test]
async fn an_epochs_satisfied_verdict_decides_a_root_whose_own_run_failed() {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    let parked = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    let coalesced = deliver_wake(&fx, &parked).await;
    assert!(
        matches!(
            coalesced,
            AgentWakeDisposition::Coalesced { replaced: None, .. }
        ),
        "{coalesced:?}"
    );

    evaluate(&fx, &run, "1").await;
    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(
        status_at(&fx, &epoch).await,
        Some(AgentTaskStatus::Completed)
    );
    assert_eq!(
        root_goal(&fx).await,
        (
            AgentGoalStatus::Satisfied,
            Some(AgentGoalTerminalReason::CriteriaSatisfied)
        )
    );
    let (never, _run) = epoch_scopes_for(parked.wake_id());
    assert_eq!(
        active_wakes(&fx).await,
        [],
        "the parked wake was not promoted"
    );
    assert_eq!(status_at(&fx, &never).await, None, "no epoch was started");
    settle_root(&fx, 2).await;
    let root = fx.task_snapshot().await;
    assert_ended_for(
        &root,
        AgentGoalTerminalReason::CriteriaSatisfied,
        AgentGoalStatus::Satisfied,
    );
    assert_eq!(root.outstanding_escrow, 0);
}

/// The root's own run can report the evaluation too. The verdict decides the
/// goal at once and leaves the root to its live run; when that run fails, the
/// decided goal ends the root.
#[tokio::test]
async fn the_roots_own_runs_verdict_ends_the_root_once_that_run_fails() {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    instantiate_and_create(&fx, Root::AgentOwned, goal_spec_with_evaluator()).await;
    hold_own_run(&fx).await;

    evaluate(&fx, &run_scope(), "1").await;
    settle_root(&fx, 2).await;

    let satisfied = (
        AgentGoalStatus::Satisfied,
        Some(AgentGoalTerminalReason::CriteriaSatisfied),
    );
    assert_eq!(root_goal(&fx).await, satisfied);
    let root = fx.task_snapshot().await;
    assert_eq!(root.status, AgentTaskStatus::InProgress);
    assert_eq!(root.outstanding_escrow, 1, "its own run is still live");

    fail_own_run(&fx).await;

    assert_ended_for(
        &fx.task_snapshot().await,
        AgentGoalTerminalReason::CriteriaSatisfied,
        AgentGoalStatus::Satisfied,
    );
}

/// Case (b): a human-owned continuous root never has a run, so only an
/// epoch's verdict can decide it. A person still completes the root.
#[tokio::test]
async fn an_epochs_verdict_decides_a_human_owned_continuous_root() {
    let fx = fixture(Root::HumanOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::HumanOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    evaluate(&fx, &run, "1").await;
    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Satisfied);
    let root = fx.task_snapshot().await;
    assert!(!root.status.is_terminal(), "{:?}", root.status);

    let reply = fx
        .apply_task_command(a_persons_result())
        .await
        .expect("the person's result is answered");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::Completed);
}

/// Case 2b (owner): a person completes the root while its epoch is out, and
/// the epoch's verdict still decides the goal when the result arrives.
#[tokio::test]
async fn an_epochs_verdict_decides_a_goal_whose_root_has_ended() {
    let fx = fixture(Root::HumanOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::HumanOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    // The verdict is kept first: the ended root may cancel its epoch.
    evaluate(&fx, &run, "1").await;
    let reply = fx
        .apply_task_command(a_persons_result())
        .await
        .expect("the person's result is answered");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::Completed);
    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Active);

    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Satisfied);
    let root = fx.task_snapshot().await;
    assert_eq!(root.status, AgentTaskStatus::Completed);
    assert_eq!(root.outstanding_escrow, 0);
}

#[tokio::test]
async fn an_epochs_not_satisfied_verdict_ends_the_goal_unsatisfied() {
    let fx = fixture(
        Root::AgentOwned,
        QueuedEvaluator::answering([AgentGoalEvaluationOutcome::NotSatisfied]),
    );
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    evaluate(&fx, &run, "1").await;
    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(
        root_goal(&fx).await,
        (
            AgentGoalStatus::Unsatisfied,
            Some(AgentGoalTerminalReason::CriteriaNotMet)
        )
    );
}

/// The criteria are revised after the epoch's run evaluated. The verdict
/// judged the old criteria, so the root turns it down, and the result settles
/// the epoch as it would with no verdict.
#[tokio::test]
async fn a_stale_epoch_verdict_is_refused_and_the_epoch_still_settles() {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    let parked = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    deliver_wake(&fx, &parked).await;
    evaluate(&fx, &run, "1").await;
    let revised = fx
        .apply_task_command(AgentTaskEntityCommand::ReviseGoalCriteria {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Command,
                [TENANT, TASK, "revise"],
            )
            .expect("the operation id derives"),
            expected_criteria_revision: AgentRevisionNumber::INITIAL,
            source: rakka_agent::AgentGoalCriteriaSource::Policy(
                rakka_agent::AgentPolicyRef::new("ticket-resolved-v2")
                    .expect("the policy ref is valid"),
            ),
            digest: None,
            provenance: Box::new(provenance(80)),
        })
        .await
        .expect("the revision is answered");
    assert!(
        matches!(revised, AgentTaskEntityReply::Applied { .. }),
        "{revised:?}"
    );

    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Active);
    let detail = last_settled_detail(&fx).await;
    assert!(
        detail.ends_with(" verdict-refused goal-evaluation-stale"),
        "{detail}"
    );
    assert_eq!(
        epoch_results_reply(&fx, &epoch).await.as_deref(),
        Some("accepted")
    );
    assert_eq!(
        active_wakes(&fx).await,
        [parked.wake_id().clone()],
        "the parked wake's epoch was admitted in the place the first one freed"
    );
    assert_eq!(
        fx.task_snapshot().await.outstanding_escrow,
        1,
        "the first epoch's budget is home; only the promoted epoch's is out"
    );
}

/// One result both carries a verdict and trips a stagnation that would end
/// the goal. The verdict decides first, and a decided goal takes no
/// stagnation action.
#[tokio::test]
async fn a_verdict_and_a_stagnation_trip_in_one_result_decide_satisfied() {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    let mut spec = goal_spec_with_stagnation(2, rakka_agent::AgentGoalStagnationAction::Terminate);
    let with_evaluator = goal_spec_with_evaluator();
    spec.evaluator = with_evaluator.evaluator;
    spec.required_evidence = with_evaluator.required_evidence;
    create_root_with(&fx, Root::AgentOwned, spec).await;

    let (first, first_run) = hold_epoch(&fx, 5).await;
    fx.pump_epoch(&first, &first_run)
        .await
        .expect("the first epoch runs to its end");
    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Active);

    let (second, second_run) = hold_epoch(&fx, 65_000).await;
    evaluate(&fx, &second_run, "1").await;
    fx.pump_epoch(&second, &second_run)
        .await
        .expect("the second epoch runs to its end");

    assert_eq!(
        root_goal(&fx).await,
        (
            AgentGoalStatus::Satisfied,
            Some(AgentGoalTerminalReason::CriteriaSatisfied)
        )
    );
}

#[tokio::test]
async fn the_last_verdict_of_an_epoch_decides() {
    let fx = fixture(
        Root::AgentOwned,
        QueuedEvaluator::answering([
            AgentGoalEvaluationOutcome::NotSatisfied,
            AgentGoalEvaluationOutcome::Satisfied,
        ]),
    );
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    evaluate(&fx, &run, "1").await;
    evaluate(&fx, &run, "2").await;
    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Satisfied);
}

/// The room the crowding test leaves an epoch that holds its verdict. It is
/// less than the reserve, so the epoch sits past the reserve line, where only
/// a full-bound write such as its result's still applies; and less than the
/// ~7.8 KiB result its run proposes, so that result cannot fit. It used to be
/// written as the old 6 KiB reserve; it is named for what it does, and is
/// not derived from the reserve, which at 9 KiB would leave the result room
/// (issue #314).
const ROOM_LEFT_FOR_THE_RESULT: usize = 6 * 1024 + 64;
const _: () = assert!(ROOM_LEFT_FOR_THE_RESULT < AGENT_TASK_STATE_GROWTH_RESERVE_BYTES);

/// The kept verdict leaves the epoch no room for its result. The epoch
/// fails, and its verdict still decides the goal.
#[tokio::test]
async fn a_verdict_that_crowds_out_the_result_still_decides() {
    let large_proposal = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "r".repeat(7_800) }))
                .expect("inline-bounded"),
        );
    let fx = fixture_with(
        Root::AgentOwned,
        QueuedEvaluator::satisfied().with_evidence(4, 2_048),
        large_proposal,
    );
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    let (_, refusal, _) = evaluate(&fx, &run, "1").await;
    assert_eq!(refusal, None, "the epoch kept the verdict");
    // Past the reserve line: the verdict is held, a result of ~7.8 KiB does
    // not fit.
    pad_to(
        &fx,
        &epoch,
        AGENT_TASK_MATERIALIZED_MAX_BYTES - ROOM_LEFT_FOR_THE_RESULT,
    )
    .await;

    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(status_at(&fx, &epoch).await, Some(AgentTaskStatus::Failed));
    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Satisfied);
    // The decided goal can no longer act on a streak, but the epoch still
    // failed, and the controller's record says so.
    assert_eq!(
        stored_task(&fx, &task_scope())
            .await
            .wake_controller
            .as_ref()
            .expect("the controller exists")
            .lifecycle()
            .consecutive_failures(),
        1
    );
}

/// The root has no room for the decision the verdict makes. It turns the
/// verdict down and settles the epoch, which only shrinks the record.
#[tokio::test]
async fn a_verdict_the_full_root_cannot_hold_is_refused_and_the_epoch_settles() {
    let fx = fixture(
        Root::AgentOwned,
        QueuedEvaluator::satisfied().with_evidence(4, 2_048),
    );
    create_root(&fx, Root::AgentOwned).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    evaluate(&fx, &run, "1").await;
    pad_to(&fx, &task_scope(), AGENT_TASK_MATERIALIZED_MAX_BYTES - 256).await;

    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Active);
    let detail = last_settled_detail(&fx).await;
    assert!(
        detail.ends_with(" verdict-refused task-state-too-large"),
        "{detail}"
    );
    assert_eq!(
        epoch_results_reply(&fx, &epoch).await.as_deref(),
        Some("accepted")
    );
    assert_eq!(fx.task_snapshot().await.outstanding_escrow, 0);
    assert!(
        stored_task(&fx, &task_scope())
            .await
            .materialized_size_bytes()
            <= AGENT_TASK_MATERIALIZED_MAX_BYTES
    );
}

/// A verdict that fails its own validation as it is read is turned down.
/// The result it rode on still settles the epoch.
#[tokio::test]
async fn a_verdict_that_fails_to_decode_is_refused_and_the_epoch_settles() {
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::AgentOwned).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let (_epoch, run) = hold_epoch(&fx, 5).await;
    let (_, _, record) = evaluate(&fx, &run, "1").await;
    let mut verdict = serde_json::to_value(&record).expect("the record encodes");
    verdict["reason_code"] = json!("x".repeat(AGENT_GOAL_REASON_MAX_LENGTH + 1));

    let envelope = epoch_result_envelope(
        binding.wake_id(),
        completed_result(binding.wake_id(), Some(verdict)),
    );
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let mut root = AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone())
    .with_metrics(metrics.clone());
    root.recover(fx.now()).await.expect("the root recovers");
    let reply = root
        .accept(&envelope, &fx.router, fx.now())
        .await
        .expect("the result is answered");

    assert!(reply.result().is_accepted(), "{reply:?}");
    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Active);
    assert_eq!(fx.task_snapshot().await.outstanding_escrow, 0);
    let detail = last_settled_detail(&fx).await;
    assert!(
        detail.ends_with(" verdict-refused exchange-payload-decoding"),
        "{detail}"
    );
    // The settled epoch is counted as any other: the observers read the
    // result as the root does.
    let outcomes: Vec<String> = metrics
        .snapshot()
        .observations_named(METRIC_AGENT_EPOCHS)
        .iter()
        .flat_map(|observation| {
            observation
                .attributes()
                .iter()
                .filter(|attribute| attribute.key() == "outcome")
                .map(|attribute| attribute.value().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(outcomes, vec!["completed".to_string()]);
}

/// A root with a goal binding and no goal record (the continuous example's
/// shape) has nothing a verdict can decide, so it turns the verdict down.
#[tokio::test]
async fn the_root_of_an_epoch_with_no_goal_record_refuses_the_verdict() {
    let fx = fixture(Root::NoGoalRecord, QueuedEvaluator::satisfied());
    create_root(&fx, Root::NoGoalRecord).await;
    let (epoch, run) = hold_epoch(&fx, 5).await;
    evaluate(&fx, &run, "1").await;
    fx.pump_epoch(&epoch, &run)
        .await
        .expect("the epoch runs to its end");

    let detail = last_settled_detail(&fx).await;
    assert!(
        detail.ends_with(" verdict-refused task-goal-not-coordinated"),
        "{detail}"
    );
    assert_eq!(
        epoch_results_reply(&fx, &epoch).await.as_deref(),
        Some("accepted")
    );
}

/// Found alongside issue #293: the root's own door decides on a copy. A
/// decision the record cannot hold leaves the goal undecided and the record
/// within its bound, and the run is told why.
#[tokio::test]
async fn a_root_door_decision_that_does_not_fit_leaves_the_goal_undecided() {
    let fx = Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(proposing())
            .with_goal_evaluation_executor(Arc::new(
                QueuedEvaluator::satisfied().with_evidence(4, 2_048),
            )),
    );
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(AgentTaskEntityCommand::Create {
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
                goal_mode: Default::default(),
                goal_spec: Some(Box::new(goal_spec_draft(goal_spec_with_evaluator(), true))),
                parent: None,
                dependencies: Vec::new(),
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            }),
        })
        .await
        .expect("the root creates");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    hold_own_run(&fx).await;
    pad_to(
        &fx,
        &task_scope(),
        AGENT_TASK_MATERIALIZED_MAX_BYTES - 1_024,
    )
    .await;
    let before = stored_task(&fx, &task_scope()).await;

    let (reported, refusal, _) = evaluate(&fx, &run_scope(), "1").await;

    assert!(reported);
    assert_eq!(refusal.as_deref(), Some("task-state-too-large"));
    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Active);
    assert_eq!(
        stored_task(&fx, &task_scope()).await,
        before,
        "the refused decision leaves nothing behind"
    );
}

/// The same refusal on a continuous root: the decision that did not fit has
/// not retired the wake gate either.
#[tokio::test]
async fn a_root_door_decision_that_does_not_fit_leaves_the_gate_open() {
    let fx = fixture(
        Root::AgentOwned,
        QueuedEvaluator::satisfied().with_evidence(4, 2_048),
    );
    instantiate_and_create(&fx, Root::AgentOwned, goal_spec_with_evaluator()).await;
    hold_own_run(&fx).await;
    pad_to(
        &fx,
        &task_scope(),
        AGENT_TASK_MATERIALIZED_MAX_BYTES - 1_024,
    )
    .await;
    let before = stored_task(&fx, &task_scope()).await;

    let (_, refusal, _) = evaluate(&fx, &run_scope(), "1").await;

    assert_eq!(refusal.as_deref(), Some("task-state-too-large"));
    let after = stored_task(&fx, &task_scope()).await;
    assert_eq!(after, before, "the refused decision leaves nothing behind");
    let gate = after
        .wake_controller
        .as_ref()
        .expect("the controller exists");
    assert!(!gate.lifecycle().status().is_terminal(), "the gate is open");
}

/// A cancelled epoch's verdict decides the goal as a completed one's does:
/// the evaluation it carries was made before the cancel.
#[tokio::test]
async fn a_cancelled_epochs_verdict_decides_the_goal() {
    let fx = fixture(Root::HumanOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::HumanOwned).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let (_epoch, run) = hold_epoch(&fx, 5).await;
    let (_, _, record) = evaluate(&fx, &run, "1").await;

    let reply = hand(
        &fx,
        &task_scope(),
        &epoch_result_envelope(
            binding.wake_id(),
            cancelled_result(
                binding.wake_id(),
                serde_json::to_value(&record).expect("the record encodes"),
            ),
        ),
    )
    .await;

    assert!(reply.result().is_accepted(), "{reply:?}");
    assert_eq!(
        root_goal(&fx).await,
        (
            AgentGoalStatus::Satisfied,
            Some(AgentGoalTerminalReason::CriteriaSatisfied)
        )
    );
    assert_eq!(fx.task_snapshot().await.outstanding_escrow, 0);
}

/// A cancelled epoch's result shows its root that the epoch agent is
/// terminated, and the root then cancels itself. A verdict that cannot be
/// read does not hide that: the result is read without it.
#[tokio::test]
async fn a_cancelled_result_with_an_unreadable_verdict_still_shows_a_terminated_agent() {
    let fx = fixture(Root::HumanOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::HumanOwned).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let (_epoch, run) = hold_epoch(&fx, 5).await;
    let (_, _, record) = evaluate(&fx, &run, "1").await;
    let mut verdict = serde_json::to_value(&record).expect("the record encodes");
    verdict["reason_code"] = json!("x".repeat(AGENT_GOAL_REASON_MAX_LENGTH + 1));
    fx.terminate_agent().await;

    let reply = hand(
        &fx,
        &task_scope(),
        &epoch_result_envelope(
            binding.wake_id(),
            cancelled_result(binding.wake_id(), verdict),
        ),
    )
    .await;

    assert!(reply.result().is_accepted(), "{reply:?}");
    assert_eq!(
        root_goal(&fx).await.1,
        Some(AgentGoalTerminalReason::RootTaskCancelled),
        "the goal ended with its root, not by the verdict"
    );
    let root = stored_task(&fx, &task_scope()).await;
    assert_eq!(
        root.cancellation
            .as_ref()
            .map(|cancellation| cancellation.reason.clone()),
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: "agent-terminated".to_string(),
        })
    );
}

/// Two epochs run at once and both judge the goal. The first result decides
/// it; the second's verdict is turned down and its result still settles. That
/// is the normal course for overlapping epochs, so it is no warning.
#[tokio::test]
async fn a_second_epochs_verdict_on_a_decided_goal_is_turned_down() {
    let logs = CapturingSubscriber::install_global();
    let fx = fixture(Root::HumanOwned, QueuedEvaluator::satisfied());
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(continuous_goal_control_creation_command(
            continuous_goal_mode(parallel_policy()),
            goal_spec_draft(goal_spec_with_evaluator(), true),
        ))
        .await
        .expect("the root creates");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    let (first, first_run) = hold_epoch(&fx, 5).await;
    let (second, second_run) = hold_epoch(&fx, 65_000).await;
    evaluate(&fx, &first_run, "1").await;
    evaluate(&fx, &second_run, "1").await;

    fx.pump_epoch(&first, &first_run)
        .await
        .expect("the first epoch runs to its end");
    let decided = root_goal(&fx).await;
    assert_eq!(decided.0, AgentGoalStatus::Satisfied);
    fx.pump_epoch(&second, &second_run)
        .await
        .expect("the second epoch runs to its end");

    assert_eq!(root_goal(&fx).await, decided, "the first decision stands");
    let detail = last_settled_detail(&fx).await;
    assert!(
        detail.ends_with(" verdict-refused goal-terminal"),
        "{detail}"
    );
    assert_eq!(
        epoch_results_reply(&fx, &second).await.as_deref(),
        Some("accepted")
    );
    assert_eq!(fx.task_snapshot().await.outstanding_escrow, 0);
    // The capture is shared by every test of this binary, so each line that
    // names this code is checked, whichever test wrote it.
    let lines = turned_down(&logs, "goal-terminal");
    assert!(!lines.is_empty(), "the refusal is logged");
    for line in &lines {
        assert!(line.contains("DEBUG"), "{line}");
    }
}

/// The captured lines that say a root turned down a verdict under `code`.
/// None of them may name anything of the application's.
fn turned_down(logs: &CapturingSubscriber, code: &str) -> Vec<String> {
    let lines: Vec<String> = logs
        .events()
        .into_iter()
        .filter(|event| event.contains("turned down an epoch's verdict") && event.contains(code))
        .collect();
    let (wake, epoch) = {
        let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
        let (epoch, _run) = epoch_scopes_for(binding.wake_id());
        (binding.wake_id().clone(), epoch)
    };
    for line in &lines {
        for id in [
            TENANT,
            TASK,
            goal_id().as_str(),
            wake.as_str(),
            epoch.task().as_str(),
            // Every derived wake and epoch id starts with one of these.
            "wake-",
            "epoch-",
        ] {
            assert!(!line.contains(id), "{id}: {line}");
        }
    }
    lines
}

/// A result for an epoch the root never admitted holds no budget out on its
/// ledger, so its verdict is turned down, whatever it says.
#[tokio::test]
async fn a_verdict_from_an_epoch_the_root_never_admitted_is_refused() {
    let logs = CapturingSubscriber::install_global();
    let fx = fixture(Root::AgentOwned, QueuedEvaluator::satisfied());
    create_root(&fx, Root::AgentOwned).await;
    let (_epoch, run) = hold_epoch(&fx, 5).await;
    let (_, _, record) = evaluate(&fx, &run, "1").await;

    let stranger = scheduled_wake_binding(999_000, ScheduleRevision::INITIAL);
    let envelope = epoch_result_envelope(
        stranger.wake_id(),
        completed_result(
            stranger.wake_id(),
            Some(serde_json::to_value(&record).expect("the record encodes")),
        ),
    );
    let reply = hand(&fx, &task_scope(), &envelope).await;

    assert!(reply.result().is_accepted(), "{reply:?}");
    assert_eq!(root_goal(&fx).await.0, AgentGoalStatus::Active);
    let detail = last_settled_detail(&fx).await;
    assert!(
        detail.ends_with(" verdict-refused escrow-child-unknown"),
        "{detail}"
    );
    // The goal still waits for a verdict, so this one is a warning.
    let lines = turned_down(&logs, "escrow-child-unknown");
    assert!(!lines.is_empty(), "the refusal is logged");
    for line in &lines {
        assert!(line.contains("WARN"), "{line}");
    }
}
