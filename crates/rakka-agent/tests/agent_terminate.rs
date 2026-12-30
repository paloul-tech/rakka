//! Terminating an agent ends its work (issue #231): a task whose agent is
//! terminated cancels itself on its settle pass, and the existing run-cancel
//! winds its run down.
//!
//! The task reads its agent's lifecycle from durable state on every settle
//! pass, the way an unclaimed task observes its own expiry, and requests its
//! own cancellation with the reason `agent-terminated`. The request rides
//! the cancellation machinery whole: the run is cancelled, approvals close,
//! a reconciliation stays for a person, delegated children are chased, and
//! the task ends `Cancelled` once its escrow closes. A task another agent's
//! live run delegated to the terminated agent ends the same way, and its
//! report reaches that run, which goes on. A suspended agent
//! changes nothing, a pending handoff is left to its own decision, and a
//! failed read of the agent skips the step rather than failing the pass.
//!
//! A task that awaits assignment is cancelled by its assignment decision
//! instead, which reads the same agent, so a pass reads it once. A creation
//! for a terminated agent is refused, and commits nothing.
//!
//! A run whose own dispatch is refused because its own agent is terminated,
//! before its task's settle pass reaches it, winds down as a cancel under the
//! same reason. The refusal is told apart by the dispatch authority's
//! lifecycle marker beside its code, not by the code alone: a delegation
//! whose child's creation is refused `agent-terminated` reaches the
//! delegating run under that code with no marker, and stays a failed
//! delegation.
//!
//! The wind-down's own sends pass the lifecycle check. A workflow cancel
//! passes for a suspended or a terminated agent, so a cancelled run's child
//! is told to stop. A compensation passes for a terminated agent; a
//! suspended agent's waits, deferred, and the terminate releases it. The
//! task ends whatever the compensation does. That every other kind is still
//! refused, for a suspended and for a terminated agent, is held over every
//! request kind by the unit test
//! `tools::tests::the_lifecycle_check_passes_only_a_wind_downs_sends`; the
//! test here checks a model call and a tool call through the production
//! gate.
//!
//! A continuous goal ends through its cancelled epoch, or, when no epoch
//! runs, on its root's next settle pass (issue #236). Wakes stay read-free
//! while an epoch runs: an admission reads no agent, and a control root's
//! settle pass reads its epoch agent only while its controller lists no
//! active occurrence. So every wake before the root's first idle settle, or
//! its acceptance of the first cancelled result, admits an epoch, including
//! an occurrence coalesced behind the active epoch, which that result's own
//! release promotes. Each epoch's assignment decision cancels it. A
//! terminated epoch agent cancels the root, which retires its wake gate, so
//! from then on no wake admits an epoch. An agent-owned root's own agent is
//! read on its settle pass, as any task's, and a distinct epoch agent of its
//! is read while it is idle.

mod common;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use common::{
    agent_id, agent_scope, child_task_for, committed_children,
    continuous_goal_control_creation_command, continuous_goal_mode,
    continuous_goal_mode_with_epoch, create_fan_out_task, create_real_child, delegation_config,
    delegation_config_with_fan_in, delegation_tool_id, envelope_for_registry, epoch_scopes_for,
    fan_in_tool_id, fan_out_fixture, goal_id, goal_spec, goal_spec_draft,
    goal_spec_with_delegation, goal_spec_with_handoff, goal_task_creation_command, handoff_config,
    handoff_target_id, handoff_target_run_scope, handoff_target_scope, handoff_tool_id, run_scope,
    scheduled_wake_binding, task_definition, task_scope, tenant, terminate_agent_in,
    tool_binding_for_spec, tool_intent, tool_registry_for_spec, wake_policy, workflow_config,
    workflow_tool_descriptor, workflow_tool_id, AgentStore, ApplyingHandoffExecutor,
    AuthorityFixture, FailingLoadStore, Fixture, RecordingCompensations, SkillNamedExecutor,
    TaskStore, AGENT, HANDOFF_SKILL, SKILL, SKILL_2, SPECIALIST, SPECIALIST_2, TASK, TENANT,
    WORKFLOW_TOOL,
};
use rakka_agent::testkit::{
    CapturingSubscriber, DeterministicModelAdapter, InProcessTaskEntityTransport,
    RecordingToolExecutor, ScriptedDispatcher,
};
use rakka_agent::{
    child_workflow_run_id, claim_append_operation_id, epoch_result_operation_id,
    epoch_task_id_for_wake, wake_admission_command, AgentA2aHandoffFinding,
    AgentA2aHandoffSendExecutor, AgentA2aSendExecutor, AgentA2aSendFinding, AgentAssignmentStatus,
    AgentAuthorityRefusal, AgentBudgetConsumption, AgentCheckpoint, AgentCheckpointDecision,
    AgentCheckpointKind, AgentCheckpointStatus, AgentCompensationRef, AgentDelegationRecord,
    AgentDelegationStatus, AgentDependencyFailurePolicy, AgentDispatchAuthority,
    AgentDispatchDecision, AgentDispatchError, AgentDispatchFuture, AgentDispatchToolExecutor,
    AgentEffectPolicies, AgentEffectResolution, AgentEffectSpec, AgentEntityAddress,
    AgentEntityAuthority, AgentEntityClass, AgentEntityCommand, AgentEntityState, AgentEntityStore,
    AgentEpochResult, AgentEpochSpec, AgentExchangeEnvelope, AgentExchangeKind,
    AgentExchangePayload, AgentExchangeRouter, AgentFailureReason, AgentGoalLifecycleStatus,
    AgentHandoffRecord, AgentLifecycleStatus, AgentLoopPhase, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentReconciliationDecision, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEffectStatus, AgentRunEntityCommand, AgentRunScope,
    AgentRunStatus, AgentRunTerminalReason, AgentTask, AgentTaskContent, AgentTaskCreation,
    AgentTaskDependencyDeclaration, AgentTaskEntityCommand, AgentTaskEntityReply,
    AgentTaskEntityStore, AgentTaskError, AgentTaskHandoffStatus, AgentTaskHistoryCursor,
    AgentTaskHistoryKind, AgentTaskId, AgentTaskOwnership, AgentTaskScope, AgentTaskStatus,
    AgentTaskTerminalReason, AgentToolCallId, AgentToolCallRequest, AgentToolId, AgentToolRegistry,
    AgentWakeBinding, AgentWakeDisposition, AgentWakeLifecyclePolicy, AgentWakeOutcome,
    AgentWakeRetirementPolicy, AgentWorkflowCancelExecutor, AgentWorkflowCancelFinding,
    AgentWorkflowInvocationRecord, AgentWorkflowInvocationStatus, AgentWorkflowStartExecutor,
    AgentWorkflowStartFinding, AgentWorkflowTerminalStatus, InMemoryAgentRunEffectSink,
    InMemoryAgentTaskHistoryStore, ScheduleRevision, AGENT_EPOCH_RESULT_PAYLOAD_TYPE,
    AGENT_LIFECYCLE_REFUSAL_REASON, AGENT_TERMINATED_CODE, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
    METRIC_AGENT_GOAL_LIFECYCLE,
};
use rakka_agent_workflow::{
    AgentCorrelationId, AgentEphemeralCredential, AgentTimestampMillis, HumanCheckpointId,
    PrincipalRef,
};
use rakka_core::InMemoryMetricsRecorder;
use rakka_persistence::DurableStateStore;
use serde_json::json;

const TOOL: &str = "charge-card";

fn tool_id() -> AgentToolId {
    AgentToolId::new(TOOL).expect("the tool id is valid")
}

fn tool_calling_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Let me charge that.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id is valid"),
                tool_id(),
                json!({ "amount": 42 }),
            )
            .expect("the tool call is bounded"),
        )
}

fn proposing_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "resolved" }))
                .expect("the proposal is inline-bounded"),
        )
}

/// The reason every task and run of a terminated agent ends under.
fn terminated() -> AgentTaskTerminalReason {
    AgentTaskTerminalReason::CancellationRequested {
        reason: "agent-terminated".to_string(),
    }
}

fn run_terminated() -> AgentRunTerminalReason {
    AgentRunTerminalReason::CancellationRequested {
        reason: "agent-terminated".to_string(),
    }
}

/// A fixture whose only model turn proposes, so nothing is dispatched that
/// the test does not ask for.
fn proposing_fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::new().with_turn(proposing_turn()))
}

/// Settles the task, then the fixture run, then dispatches what the run owes,
/// for a fixed number of rounds — the recovery sweep of this world. A run
/// that does not exist yet is skipped.
async fn settle_world(fx: &Fixture) {
    for _round in 0..8 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        let now = fx.now();
        let mut run = fx.run();
        if run.recover(now).await.is_err() {
            continue;
        }
        run.settle_side_effects(&fx.router, fx.now())
            .await
            .expect("the run settles");
        fx.dispatcher
            .drive(&mut run, &fx.router, fx.now())
            .await
            .expect("the dispatcher drives");
    }
}

/// Creates the task and cranks its run to the model call it owes, without
/// dispatching it: the run waits on an effect that has not been answered.
async fn in_progress_world(fx: &Fixture) {
    fx.instantiate_agent().await;
    fx.create_task().await;
    let now = fx.now();
    let mut run = fx.run();
    run.recover(now).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, now)
        .await
        .expect("the run cranks to its model call");
    let snapshot = run.snapshot().expect("snapshot").expect("the run exists");
    assert!(!snapshot.status.is_terminal());
    assert_eq!(
        snapshot.outstanding_effects, 1,
        "the run waits on its model call"
    );
    assert_eq!(fx.dispatcher.model_calls(), 0, "nothing answered it");
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::InProgress);
}

async fn history_count(fx: &Fixture, kind: AgentTaskHistoryKind) -> usize {
    let mut count = 0;
    let mut cursor = Some(AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = rakka_agent::AgentTaskHistoryStore::read(&fx.history, &task_scope(), position)
            .await
            .expect("the history reads");
        count += page
            .entries
            .iter()
            .filter(|entry| entry.kind == kind)
            .count();
        cursor = page.next;
    }
    count
}

async fn open_checkpoints(fx: &Fixture) -> Vec<AgentCheckpoint> {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.state()
        .expect("state reads")
        .loop_state()
        .expect("the loop exists")
        .open_checkpoints()
        .to_vec()
}

async fn suspend_agent(fx: &Fixture) {
    apply_lifecycle(fx, "suspend").await;
}

async fn resume_agent(fx: &Fixture) {
    apply_lifecycle(fx, "resume").await;
}

/// Suspends or resumes the fixture agent through its lifecycle protocol.
async fn apply_lifecycle(fx: &Fixture, kind: &str) {
    let mut agent = AgentEntityStore::new(agent_scope(), fx.agents.clone());
    agent.recover().await.expect("the agent recovers");
    let expected_lifecycle_revision = agent
        .state()
        .expect("the state reads")
        .expect("the agent exists")
        .lifecycle_revision();
    let operation_id =
        AgentOperationId::for_agent(AgentOperationKind::LifecycleCommand, &agent_scope(), kind)
            .expect("operation id should be derivable");
    let provenance = Box::new(common::provenance(91));
    let command = match kind {
        "suspend" => AgentEntityCommand::Suspend {
            operation_id,
            expected_lifecycle_revision,
            provenance,
        },
        "resume" => AgentEntityCommand::Resume {
            operation_id,
            expected_lifecycle_revision,
            provenance,
        },
        other => panic!("no lifecycle command {other}"),
    };
    agent
        .apply(command)
        .await
        .expect("the lifecycle command applies");
}

fn user_cancel() -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Cancel {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Cancellation,
            [TENANT, TASK, "user-cancel"],
        )
        .expect("the operation id derives"),
        reason: "user".to_string(),
    }
}

// --- the checkpoint worlds ---------------------------------------------------

fn resolver() -> PrincipalRef {
    PrincipalRef {
        principal_type: "user".to_string(),
        principal_id: "operator".to_string(),
        display_name: None,
    }
}

/// A run whose checkpoint-required tool parks it on an approval.
fn approval_fixture() -> Fixture {
    let dispatcher = ScriptedDispatcher::new()
        .with_turn(tool_calling_turn())
        .with_turn(proposing_turn())
        .with_tool_result(
            TOOL,
            AgentTaskContent::inline(json!({ "charged": true }))
                .expect("the tool result is inline-bounded"),
        );
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(
            tool_id(),
            AgentEffectSpec::non_idempotent().with_checkpoint_required(),
        )
        .expect("the checkpoint-required tool spec is valid");
    Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
}

/// A run whose non-idempotent tool call can be reported ambiguous.
fn reconciliation_fixture() -> Fixture {
    let dispatcher = ScriptedDispatcher::new()
        .with_turn(tool_calling_turn())
        .with_turn(proposing_turn())
        .with_tool_result(
            TOOL,
            AgentTaskContent::inline(json!({ "charged": true }))
                .expect("the tool result is inline-bounded"),
        );
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(tool_id(), AgentEffectSpec::non_idempotent())
        .expect("the tool spec is valid");
    Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    )
}

/// Drives the run to its approval wait.
async fn park_on_approval(fx: &Fixture) {
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx.pump().await.expect("the loop parks on the checkpoint");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::WaitingForApproval);
    let open = open_checkpoints(fx).await;
    assert_eq!(open.len(), 1, "exactly one checkpoint gates the tool");
    assert_eq!(open[0].kind, AgentCheckpointKind::Approval);
}

/// Drives the run until its tool call is reported ambiguous, and returns the
/// reconciliation checkpoint it parks behind.
async fn park_on_reconciliation(fx: &Fixture) -> HumanCheckpointId {
    fx.instantiate_agent().await;
    fx.create_task().await;

    // Answer only the model call, so the tool effect is dispatched and still
    // outstanding when the ambiguous loss is reported.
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
        let effect = state
            .loop_state()
            .expect("the loop exists")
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

    let snapshot = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(snapshot.status, AgentRunStatus::WaitingForReconciliation);
    let open = open_checkpoints(fx).await;
    assert_eq!(open.len(), 1);
    assert_eq!(
        open[0].kind,
        AgentCheckpointKind::IndeterminateEffectReconciliation
    );
    open[0].checkpoint_id.clone()
}

fn confirmed_completed(checkpoint_id: HumanCheckpointId) -> AgentRunEntityCommand {
    AgentRunEntityCommand::ResolveCheckpoint {
        operation_id: AgentOperationId::for_agent(
            AgentOperationKind::CheckpointResolution,
            &agent_scope(),
            "confirm",
        )
        .expect("the decision key derives"),
        checkpoint_id,
        resolver: resolver(),
        decision: Box::new(AgentCheckpointDecision::Reconciliation(
            AgentReconciliationDecision::ConfirmedCompleted {
                resolution: Box::new(AgentEffectResolution::ConfirmedExecuted {
                    outcome: Box::new(AgentRunEffectOutcome::Tool {
                        call_id: AgentToolCallId::new("call-1").expect("call id is valid"),
                        content: AgentTaskContent::inline(json!({ "receipt": "r-9" }))
                            .expect("the content is inline-bounded"),
                    }),
                }),
            },
        )),
        telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
    }
}

// --- the handoff worlds ------------------------------------------------------

fn handoff_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Transferring the ticket to billing.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id should be valid"),
                handoff_tool_id(),
                json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
            )
            .expect("the tool call is bounded"),
        )
}

/// A world whose source hands the task off on turn one, and whose next turn
/// — the target's after an accepted transfer, the source's after a refused
/// one — proposes.
fn handoff_fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn(handoff_turn())
            .with_turn(proposing_turn()),
    ))
    .with_delegation(handoff_config())
}

/// The fixture definition with a bounded per-run allocation, so the task can
/// afford the target's generation beside the source's open escrow child.
fn handoff_task_definition() -> rakka_agent::AgentTaskDefinition {
    let mut per_run = rakka_agent::AgentBudgetAllocation::unbounded();
    per_run.set(rakka_agent::AgentBudgetDimension::LoopIterations, Some(3));
    task_definition()
        .with_budgets(rakka_agent::AgentBudgetCeilings {
            max_loop_iterations: Some(12),
            ..rakka_agent::AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(per_run)
}

async fn create_handoff_task(fx: &Fixture) {
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        handoff_task_definition(),
        goal_spec_draft(goal_spec_with_handoff(), true),
    ))
    .await
    .expect("the goal task should create");
}

/// The applying handoff executor, which terminates the source agent once the
/// transfer is recorded on the task: the source is terminated while the
/// handoff is still unsettled.
struct TerminatingSourceExecutor {
    inner: Arc<ApplyingHandoffExecutor>,
    agents: AgentStore,
    terminated: AtomicBool,
}

impl AgentA2aHandoffSendExecutor for TerminatingSourceExecutor {
    fn execute<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        handoff: &'a AgentHandoffRecord,
        credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aHandoffFinding> {
        Box::pin(async move {
            let finding = self
                .inner
                .execute(scope, intent, handoff, credential)
                .await?;
            if !self.terminated.swap(true, Ordering::SeqCst) {
                terminate_agent_in(&self.agents, agent_scope()).await;
            }
            Ok(finding)
        })
    }
}

/// Settles the task and drives the handoff target's run, until the target's
/// run is terminal.
async fn drive_target(fx: &Fixture) {
    for _round in 0..16 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task should settle");
        let now = fx.now();
        let mut target = fx.run_at(&handoff_target_run_scope());
        target.recover(now).await.expect("the target run recovers");
        target
            .settle_side_effects(&fx.router, fx.now())
            .await
            .expect("the target run settles");
        let answered = fx
            .dispatcher
            .drive(&mut target, &fx.router, fx.now())
            .await
            .expect("the dispatcher drives the target");
        let terminal = target
            .state()
            .ok()
            .and_then(|state| state.status())
            .is_some_and(AgentRunStatus::is_terminal);
        if terminal && answered == 0 {
            break;
        }
    }
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task should settle");
}

fn scope_for(task: &str) -> AgentTaskScope {
    AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(task).expect("the task id is valid"),
    )
    .expect("the scope is valid")
}

const UPSTREAM: &str = "upstream-1";

/// Creates a human-owned upstream task the fixture task can depend on.
async fn create_upstream(fx: &Fixture) {
    fx.apply_task_command_at(
        &scope_for(UPSTREAM),
        AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, UPSTREAM, "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(AgentTaskCreation {
                definition: task_definition().with_ownership(AgentTaskOwnership::Human),
                input: AgentTaskContent::inline(json!({ "ticket": 0 }))
                    .expect("the input is inline-bounded"),
                assignee: None,
                team: None,
                goal: None,
                goal_mode: Default::default(),
                goal_spec: None,
                parent: None,
                dependencies: Vec::new(),
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            }),
        },
    )
    .await
    .expect("the upstream creates");
}

// --- the unassigned worlds ---------------------------------------------------

/// The fixture task's creation — the operation id the fixture's own
/// `create_task` uses — for the fixture agent, depending on `dependencies`.
fn create_command(dependencies: Vec<AgentTaskDependencyDeclaration>) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("the operation id derives"),
        creation: Box::new(AgentTaskCreation {
            definition: task_definition(),
            input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: Some(agent_id()),
            team: None,
            goal: None,
            goal_mode: Default::default(),
            goal_spec: None,
            parent: None,
            dependencies,
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    }
}

/// A dependency on the upstream that lets the dependent go on whatever the
/// upstream's end.
fn upstream_dependency() -> AgentTaskDependencyDeclaration {
    AgentTaskDependencyDeclaration::new(scope_for(UPSTREAM).task().clone())
        .with_policy(AgentDependencyFailurePolicy::ContinueWithEvidence)
}

/// Ends the upstream, so a task that depends on it is no longer blocked.
async fn end_upstream(fx: &Fixture) {
    fx.apply_task_command_at(
        &scope_for(UPSTREAM),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, UPSTREAM, "operator"],
            )
            .expect("the operation id derives"),
            reason: "abandoned".to_string(),
        },
    )
    .await
    .expect("the upstream cancels");
    for _round in 0..2 {
        fx.settle_task_at(&scope_for(UPSTREAM))
            .await
            .expect("the upstream settles");
    }
}

/// Creates the fixture task while its agent is suspended: the creation
/// commits, and its assignment is refused `agent-not-active`, so the task
/// stays `Created` and assignable.
async fn refused_while_suspended(fx: &Fixture) {
    fx.instantiate_agent().await;
    suspend_agent(fx).await;
    fx.apply_task_command(create_command(Vec::new()))
        .await
        .expect("a suspended agent's task creates");
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert!(task.assignment.is_none());
    let refusal = task
        .last_refusal
        .as_ref()
        .expect("the assignment is refused");
    assert_eq!(refusal.reason.code(), "agent-not-active");
    assert_eq!(refusal.detail, format!("agent {AGENT} is suspended"));
}

/// Rewrites the stored task's refusal into the one an earlier build recorded
/// once the agent was terminated: `agent-not-active`, "agent … is
/// terminated". This build cancels such a task instead, so it can no longer
/// write that refusal itself.
async fn record_an_earlier_builds_terminated_refusal(fx: &Fixture) {
    let id = task_scope().persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    let mut value = serde_json::to_value(&record.state).expect("the task state serializes");
    let refusal = value["task"]["last_refusal"]
        .as_object_mut()
        .expect("the task holds a refusal");
    assert_eq!(refusal["reason"], json!("agent-not-active"));
    refusal.insert(
        "detail".to_string(),
        json!(format!("agent {AGENT} is terminated")),
    );
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.tasks
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
}

// --- the tests ---------------------------------------------------------------

#[tokio::test]
async fn an_in_progress_tasks_run_winds_down_and_the_task_ends_cancelled() {
    let fx = proposing_fixture();
    in_progress_world(&fx).await;

    fx.terminate_agent().await;
    // The task settles first, so its cancellation reaches the run before the
    // dispatcher does.
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let marked = fx.task_snapshot().await;
    assert_eq!(
        marked
            .cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated()),
        "the settle pass requested the task's own cancellation"
    );
    settle_world(&fx).await;

    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert_eq!(task.outstanding_escrow, 0, "the ledger closed");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(run.terminal_reason, Some(run_terminated()));
}

#[tokio::test]
async fn a_run_parked_on_an_approval_is_closed_and_the_task_ends() {
    let fx = approval_fixture();
    park_on_approval(&fx).await;

    fx.terminate_agent().await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    settle_world(&fx).await;

    let open = open_checkpoints(&fx).await;
    assert_eq!(open.len(), 1);
    assert_eq!(
        open[0].status,
        AgentCheckpointStatus::Cancelled,
        "the approval no longer waits for a person"
    );
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(run.terminal_reason, Some(run_terminated()));
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert_eq!(fx.dispatcher.tool_calls(), 0, "the gated tool never ran");
}

#[tokio::test]
async fn a_run_parked_on_a_reconciliation_keeps_it_for_a_person() {
    let fx = reconciliation_fixture();
    let checkpoint_id = park_on_reconciliation(&fx).await;

    fx.terminate_agent().await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    settle_world(&fx).await;

    // The cancellation does not make an unknown outcome known: the
    // reconciliation stays open, the run waits on it, and so does the task.
    let open = open_checkpoints(&fx).await;
    assert_eq!(open.len(), 1);
    assert!(
        open[0].status.is_waiting(),
        "the reconciliation still waits for a person"
    );
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::WaitingForReconciliation);
    let task = fx.task_snapshot().await;
    assert!(!task.status.is_terminal(), "the task waits for the person");
    assert_eq!(
        task.cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated())
    );

    // The person decides; the run ends, and the task with it.
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(confirmed_completed(checkpoint_id), &fx.router, fx.now())
        .await
        .expect("the decision applies");
    settle_world(&fx).await;

    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(run.terminal_reason, Some(run_terminated()));
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
}

#[tokio::test]
async fn a_delegated_child_of_a_terminated_agents_run_is_cancelled_and_reports_upward() {
    let executor = SkillNamedExecutor::new();
    let fx = fan_out_fixture(executor.clone());
    create_fan_out_task(&fx, None).await;
    fx.pump().await.expect("the fan-out parks");
    let children = committed_children(&fx).await;
    assert_eq!(children.len(), 2);
    for (index, (delegation, child_task)) in children.iter().enumerate() {
        create_real_child(
            &fx,
            delegation,
            child_task,
            if index == 0 { SKILL } else { SKILL_2 },
        )
        .await;
    }
    let child_scopes: Vec<AgentTaskScope> = children
        .iter()
        .map(|(_, child)| scope_for(child.as_str()))
        .collect();

    fx.terminate_agent().await;
    for _round in 0..8 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
        for scope in &child_scopes {
            fx.settle_task_at(scope).await.expect("the child settles");
        }
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("recover");
        run.settle_side_effects(&fx.router, fx.now())
            .await
            .expect("the run settles");
        fx.dispatcher
            .drive(&mut run, &fx.router, fx.now())
            .await
            .expect("the dispatcher drives");
    }

    // Each child was chased with the coordinator's reason and reported its
    // end upward.
    for scope in &child_scopes {
        let state = rakka_agent::load_agent_task_state(&fx.tasks, scope, &Default::default())
            .await
            .expect("the child state loads")
            .expect("the child exists");
        let child = state.snapshot().expect("the child snapshot derives");
        assert_eq!(child.status, AgentTaskStatus::Cancelled);
        assert_eq!(child.terminal_reason, Some(terminated()));
    }
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let state = run.state().expect("state");
    assert_eq!(state.status(), Some(AgentRunStatus::Cancelled));
    let loop_state = state.loop_state().expect("loop state");
    for (delegation, _) in &children {
        let cell = loop_state.delegation(delegation).expect("the cell exists");
        let result = cell.result.clone().expect("the child's report recorded");
        assert_eq!(result.status, AgentTaskStatus::Cancelled);
    }
    drop(run);
    let root = fx.task_snapshot().await;
    assert_eq!(root.status, AgentTaskStatus::Cancelled);
    assert_eq!(root.terminal_reason, Some(terminated()));
    assert_eq!(
        executor.invocations(),
        2,
        "no wind-down leg re-sent a child"
    );
}

#[tokio::test]
async fn a_handoff_from_a_terminated_source_to_a_live_target_goes_on() {
    let fx = handoff_fixture();
    let executor = Arc::new(TerminatingSourceExecutor {
        inner: ApplyingHandoffExecutor::over(&fx),
        agents: fx.agents.clone(),
        terminated: AtomicBool::new(false),
    });
    let _ = fx.dispatcher.clone().with_a2a_handoff_executor(executor);
    create_handoff_task(&fx).await;
    fx.instantiate_agent_at(handoff_target_scope()).await;

    // The source hands the task off and is terminated while the transfer is
    // still unsettled; the courier then settles it.
    fx.pump().await.expect("the loop should converge");
    for _round in 0..4 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task should settle");
    }

    let task = fx.task_snapshot().await;
    assert!(
        task.cancellation.is_none(),
        "a transfer to a live target is not cancelled: {:?}",
        task.cancellation
    );
    let assignment = task.assignment.as_ref().expect("the target owns the task");
    assert_eq!(assignment.agent, handoff_target_id());
    assert_eq!(assignment.status, AgentAssignmentStatus::Accepted);
    assert_eq!(
        task.handoff
            .as_deref()
            .map(|handoff| handoff.status.clone()),
        Some(AgentTaskHandoffStatus::Accepted)
    );
    let source = fx.run_snapshot().await.expect("the source run exists");
    assert_eq!(source.status, AgentRunStatus::HandedOff);

    // The target goes on, and completes the task.
    drive_target(&fx).await;
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
}

/// A handoff whose target's generation is not yet decided — the task is
/// blocked on a dependency — and whose target is terminated meanwhile: the
/// settle pass reads no agent while the transfer is unsettled, and the
/// decision, once the dependency resolves, refuses the target and gives the
/// task back to its live source.
#[tokio::test]
async fn a_handoff_to_a_target_terminated_before_its_decision_goes_back_to_its_source() {
    let fx = handoff_fixture();
    let executor = ApplyingHandoffExecutor::over(&fx);
    let _ = fx.dispatcher.clone().with_a2a_handoff_executor(executor);
    fx.instantiate_agent_at(handoff_target_scope()).await;
    create_upstream(&fx).await;
    create_handoff_task(&fx).await;
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::InProgress);

    // A late edge: the source's run goes on, but a transfer cannot be
    // assigned until the upstream resolves.
    fx.apply_task_command(AgentTaskEntityCommand::DeclareDependency {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Command,
            [TENANT, TASK, "declare-upstream"],
        )
        .expect("the operation id derives"),
        declaration: Box::new(
            AgentTaskDependencyDeclaration::new(scope_for(UPSTREAM).task().clone())
                .with_policy(AgentDependencyFailurePolicy::ContinueWithEvidence),
        ),
    })
    .await
    .expect("the dependency declares");
    for _round in 0..4 {
        fx.settle_task_at(&scope_for(UPSTREAM))
            .await
            .expect("the upstream settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }

    fx.pump().await.expect("the source parks on its handoff");
    let task = fx.task_snapshot().await;
    let handoff = task.handoff.as_deref().expect("the transfer is recorded");
    assert_eq!(handoff.status, AgentTaskHandoffStatus::Initiated);
    assert_eq!(handoff.target_generation, None, "no generation is decided");
    assert!(task.assignment.is_none());
    assert_eq!(task.status, AgentTaskStatus::Blocked);

    fx.terminate_agent_at(handoff_target_scope()).await;
    for _round in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    let task = fx.task_snapshot().await;
    assert!(
        task.cancellation.is_none(),
        "the settle pass reads no agent while the transfer is unsettled: {:?}",
        task.cancellation
    );
    assert_eq!(
        task.handoff
            .as_deref()
            .map(|handoff| handoff.status.clone()),
        Some(AgentTaskHandoffStatus::Initiated)
    );

    // The upstream ends; the decision refuses the terminated target, and the
    // source takes the task back.
    fx.apply_task_command_at(
        &scope_for(UPSTREAM),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, UPSTREAM, "operator"],
            )
            .expect("the operation id derives"),
            reason: "abandoned".to_string(),
        },
    )
    .await
    .expect("the upstream cancels");
    for _round in 0..4 {
        fx.settle_task_at(&scope_for(UPSTREAM))
            .await
            .expect("the upstream settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    let task = fx.task_snapshot().await;
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);
    assert!(
        matches!(
            task.handoff.as_deref().map(|handoff| &handoff.status),
            Some(AgentTaskHandoffStatus::Refused { .. })
        ),
        "the transfer resolved refused: {:?}",
        task.handoff
    );
    let assignment = task.assignment.as_ref().expect("the source owns the task");
    assert_eq!(assignment.agent.as_str(), AGENT);

    // The source resumes past the refusal and completes the task itself.
    fx.pump().await.expect("the source completes");
    for _round in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Completed);
}

#[tokio::test]
async fn a_suspended_agents_in_progress_task_stays_open() {
    let fx = proposing_fixture();
    in_progress_world(&fx).await;

    suspend_agent(&fx).await;
    for _round in 0..3 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }

    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);
    let run = fx.run_snapshot().await.expect("the run exists");
    assert!(!run.status.is_terminal());
}

/// Asserts that the skip was warned, and that every warning with `message`
/// carries the error's code and no tenant, task or agent id. A host exports
/// these logs and keeps application ids out of its observability (PR #235,
/// the host's review).
///
/// The capture is global to this test binary, so a warning another test's
/// failed read logged is checked too: no such warning may carry an id either.
fn assert_skip_warnings_carry_no_ids(logs: &CapturingSubscriber, message: &str) {
    let warnings: Vec<String> = logs
        .events()
        .into_iter()
        .filter(|event| event.contains(message))
        .collect();
    assert!(!warnings.is_empty(), "the skipped read was warned");
    for warning in &warnings {
        assert!(warning.contains("|WARN|"), "a warning: {warning}");
        assert!(
            warning.contains("code="),
            "the warning carries the error's code: {warning}"
        );
        for field in ["tenant=", "task=", "agent="] {
            assert!(
                !warning.contains(field),
                "the warning carries no {field} field: {warning}"
            );
        }
        for id in [TENANT, TASK, AGENT] {
            assert!(
                !warning.contains(&format!("{id:?}")),
                "the warning carries no id {id:?}: {warning}"
            );
        }
    }
}

#[tokio::test]
async fn a_failed_agent_read_skips_the_step_and_the_pass_completes() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    // The run accepts its assignment and the reply is lost, so the task still
    // owes the exchange. Settling its reply is a step after the skipped read:
    // that settlement, and the row it publishes, are the proof the pass ran on
    // past the skip.
    fx.run_transport
        .inject(rakka_agent::testkit::ExchangeFault::LoseReply);
    fx.create_task().await;
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::Assigned);
    fx.terminate_agent().await;

    let logs = CapturingSubscriber::install_global();
    let agents = FailingLoadStore::over(fx.agents.clone());
    agents.fail_loads(true);
    let mut task = AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone());
    task.recover(fx.now()).await.expect("the task recovers");
    let progress = task
        .settle_side_effects(&fx.router, fx.now())
        .await
        .expect("a failed agent read does not fail the settle pass");
    assert_skip_warnings_carry_no_ids(&logs, "the settle pass could not read the task's agent");
    assert_eq!(progress.settled, 1, "the pass's drive still ran");
    assert_eq!(
        progress.history_flushed, 1,
        "the pass published the acceptance its drive settled"
    );
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::AssignmentAccepted).await,
        1
    );
    let snapshot = task.snapshot().expect("snapshot").expect("the task exists");
    assert!(
        snapshot.cancellation.is_none(),
        "an unread agent cancels nothing"
    );
    assert_eq!(snapshot.status, AgentTaskStatus::InProgress);

    // The skip lasts one pass: once the store answers, the next pass reads
    // the terminated agent.
    agents.fail_loads(false);
    let mut task =
        AgentTaskEntityStore::new(task_scope(), fx.tasks.clone(), agents, fx.history.clone())
            .with_wake_timers(fx.rewake_parker.clone());
    task.recover(fx.now()).await.expect("the task recovers");
    task.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the task settles");
    let snapshot = task.snapshot().expect("snapshot").expect("the task exists");
    assert_eq!(
        snapshot
            .cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated())
    );
}

#[tokio::test]
async fn a_task_cancelled_first_keeps_its_reason() {
    let fx = proposing_fixture();
    in_progress_world(&fx).await;

    fx.apply_task_command(user_cancel())
        .await
        .expect("the user's cancel applies");
    fx.terminate_agent().await;
    settle_world(&fx).await;

    let user = AgentTaskTerminalReason::CancellationRequested {
        reason: "user".to_string(),
    };
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(user));
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        run.terminal_reason,
        Some(AgentRunTerminalReason::CancellationRequested {
            reason: "user".to_string(),
        })
    );
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );
}

#[tokio::test]
async fn a_second_settle_adds_nothing() {
    // The reconciliation world, so the task rests with its marker set and
    // its run still owed a person's decision.
    let fx = reconciliation_fixture();
    park_on_reconciliation(&fx).await;
    fx.terminate_agent().await;

    let deliveries = fx.run_transport.deliveries();
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert_eq!(
        fx.run_transport.deliveries(),
        deliveries + 1,
        "the run-cancel was delivered once"
    );
    // Flush whatever the run's side of the wind-down owes the task.
    settle_world(&fx).await;
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );

    // Another sweep, and another, from fresh entities: nothing is written,
    // recorded, or sent.
    let deliveries = fx.run_transport.deliveries();
    fx.tasks.reset_writes();
    for _round in 0..3 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    assert_eq!(fx.tasks.writes(), 0, "a further settle writes nothing");
    assert_eq!(
        fx.run_transport.deliveries(),
        deliveries,
        "no second run-cancel"
    );
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );
    let task = fx.task_snapshot().await;
    assert_eq!(
        task.cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated())
    );
}

/// The run failed before the terminate, and its escrow is still open: the
/// settlement it owes its task was lost in flight, so the ledger has not
/// closed when the agent is terminated. The cancellation is requested at
/// once, finalization waits for the escrow, and the run's re-driven
/// settlement closes it.
#[tokio::test]
async fn a_task_whose_run_already_failed_ends_cancelled() {
    let fx = Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(tool_calling_turn())
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
    );
    fx.instantiate_agent().await;
    fx.create_task().await;
    // The first exchange the run delivers to its task is the settlement its
    // failure owes; it is lost.
    fx.task_transport
        .inject(rakka_agent::testkit::ExchangeFault::LoseEnvelope);
    fx.pump().await.expect("the loop stops");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed);
    let Some(AgentRunTerminalReason::EffectFailed { code, .. }) = run.terminal_reason.clone()
    else {
        panic!("expected a failed effect, got {:?}", run.terminal_reason);
    };
    assert_eq!(code, "tool-unavailable");
    assert_eq!(
        run.settlement,
        rakka_agent::AgentRunSettlementStatus::Owed,
        "the run still owes its settlement"
    );
    let task = fx.task_snapshot().await;
    assert_eq!(
        task.status,
        AgentTaskStatus::InProgress,
        "the task waits for its ledger"
    );
    assert_eq!(task.outstanding_escrow, 1, "the escrow is still open");

    // The terminate lands while the escrow is open: the task requests its
    // cancellation, and finalization waits for the ledger.
    fx.terminate_agent().await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let task = fx.task_snapshot().await;
    assert_eq!(
        task.cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated())
    );
    assert!(!task.status.is_terminal(), "the escrow is not closed yet");
    assert_eq!(task.outstanding_escrow, 1);

    // The run re-drives its settlement; the ledger closes and the task ends.
    settle_world(&fx).await;
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert_eq!(task.outstanding_escrow, 0, "the ledger closed");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed, "the run's end stands");
}

/// A goal decision recorded before the terminate is observed keeps its
/// reason: the passed deadline is decided and marked first, so the task ends
/// under the goal's reason, not `agent-terminated`.
#[tokio::test]
async fn a_goal_decision_recorded_first_keeps_its_reason() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.deadline = Some(rakka_agent_workflow::AgentTimestampMillis::new(5_000));
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task creates");
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert!(task.cancellation.is_none());

    // The deadline passes and the agent is terminated before the next
    // settle; that one pass sees both.
    fx.clock.store(6_000, Ordering::SeqCst);
    fx.terminate_agent().await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    let expired = AgentTaskTerminalReason::CancellationRequested {
        reason: "goal-deadline-expired".to_string(),
    };
    let task = fx.task_snapshot().await;
    assert_eq!(
        task.cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(expired.clone()),
        "the goal's decision is marked before the terminated agent is read"
    );
    settle_world(&fx).await;
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(expired));
}

// --- an unassigned task, and the creation door ---------------------------------

/// An unassigned task's assignment decision reads its agent, and a
/// terminated one cancels the task rather than refusing it again: no later
/// decision could succeed for it.
#[tokio::test]
async fn an_unassigned_task_of_a_terminated_agent_ends_cancelled() {
    let fx = proposing_fixture();
    refused_while_suspended(&fx).await;

    fx.terminate_agent().await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert!(task.assignment.is_none(), "no run was ever assigned");
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::AssignmentRefused).await,
        1,
        "the terminated agent is not refused again: only the suspension's refusal is on record"
    );
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );
    assert_eq!(fx.dispatcher.model_calls(), 0);
}

/// A task an earlier build refused once its agent was terminated — the
/// refusal `agent-not-active … is terminated` on record — is cancelled on the
/// next settle: the pass's skip of a refusal already on record does not hold
/// it back.
#[tokio::test]
async fn a_task_refused_before_the_terminate_is_not_skipped() {
    let fx = proposing_fixture();
    refused_while_suspended(&fx).await;
    fx.terminate_agent().await;
    record_an_earlier_builds_terminated_refusal(&fx).await;
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert_eq!(
        task.last_refusal.map(|refusal| refusal.detail),
        Some(format!("agent {AGENT} is terminated"))
    );

    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
}

/// A task blocked on a dependency awaits no assignment, so no decision reads
/// its agent; the settle pass's terminated-agent step does, and cancels it.
#[tokio::test]
async fn a_blocked_task_of_a_terminated_agent_ends_cancelled() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    create_upstream(&fx).await;
    fx.apply_task_command(create_command(vec![upstream_dependency()]))
        .await
        .expect("the blocked task creates");
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Blocked);
    assert!(task.assignment.is_none());

    fx.terminate_agent().await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert!(task.assignment.is_none(), "no run was ever assigned");
}

/// A handoff whose target is already terminated is refused by the
/// transfer's own decision: the target is not the task's agent, so the task
/// is not cancelled, and its source takes it back and completes it.
#[tokio::test]
async fn a_handoff_to_a_terminated_target_is_refused_and_the_task_goes_on_with_its_source() {
    let fx = handoff_fixture();
    let executor = ApplyingHandoffExecutor::over(&fx);
    let _ = fx.dispatcher.clone().with_a2a_handoff_executor(executor);
    fx.instantiate_agent_at(handoff_target_scope()).await;
    fx.terminate_agent_at(handoff_target_scope()).await;
    create_handoff_task(&fx).await;

    fx.pump().await.expect("the loop converges");
    for _round in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }

    let task = fx.task_snapshot().await;
    let handoff = task.handoff.as_deref().expect("the transfer is recorded");
    assert!(
        matches!(&handoff.status, AgentTaskHandoffStatus::Refused { code } if code == "agent-not-active"),
        "the transfer resolved refused: {:?}",
        handoff.status
    );
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);
    assert_eq!(task.status, AgentTaskStatus::Completed);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::ResultAccepted)
    );
    let source = fx.run_snapshot().await.expect("the source run exists");
    assert_eq!(
        source.status,
        AgentRunStatus::Completed,
        "the source completed the task itself"
    );
}

/// A creation for a terminated agent is refused, and nothing is written: no
/// task, no history.
#[tokio::test]
async fn create_refuses_a_terminated_assignee() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.terminate_agent().await;
    fx.tasks.reset_writes();

    let error = fx
        .apply_task_command(create_command(Vec::new()))
        .await
        .expect_err("the creation is refused");
    assert_eq!(error.code(), "agent-terminated");
    assert!(
        matches!(&error, AgentTaskError::AgentTerminated { agent } if agent.as_str() == AGENT),
        "{error:?}"
    );

    assert_eq!(fx.tasks.writes(), 0, "the refusal committed nothing");
    let state = rakka_agent::load_agent_task_state(&fx.tasks, &task_scope(), &Default::default())
        .await
        .expect("the state loads");
    assert!(
        state.is_none_or(|state| state.task().is_none()),
        "a refused creation persists no task"
    );
    let page = rakka_agent::AgentTaskHistoryStore::read(
        &fx.history,
        &task_scope(),
        AgentTaskHistoryCursor::start(),
    )
    .await
    .expect("the history reads");
    assert!(page.entries.is_empty(), "no history: {:?}", page.entries);
}

/// A creation committed before the terminate, replayed after it, answers
/// its original outcome: the replay is answered before the agent is read.
/// Its settle pass runs before it answers (issue #277), and that pass reads
/// the terminated agent and requests the task's own cancellation.
#[tokio::test]
async fn a_create_replayed_after_the_terminate_answers_duplicate() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_task().await;
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::InProgress);
    fx.terminate_agent().await;

    let reply = fx
        .apply_task_command(create_command(Vec::new()))
        .await
        .expect("the replay converges");
    assert!(
        matches!(reply, AgentTaskEntityReply::Duplicate { .. }),
        "{reply:?}"
    );
    assert_eq!(
        fx.task_snapshot()
            .await
            .cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated()),
        "the replay's settle pass requested the task's own cancellation"
    );
}

/// A creation of a task that already exists, under a fresh operation id,
/// still answers `task-already-created` after the terminate: the
/// terminated-agent refusal comes after that check.
#[tokio::test]
async fn a_create_of_an_existing_task_after_the_terminate_answers_already_created() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx.terminate_agent().await;

    let AgentTaskEntityCommand::Create { creation, .. } = create_command(Vec::new()) else {
        unreachable!("the command is a creation");
    };
    let error = fx
        .apply_task_command(AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, TASK, "2"],
            )
            .expect("the operation id derives"),
            creation,
        })
        .await
        .expect_err("the second creation is refused");
    assert_eq!(error.code(), "task-already-created");
}

/// An agent that was never instantiated has no lifecycle, so it is not
/// terminated: its task is neither refused at creation nor cancelled —
/// blocked, where the settle pass's step reads the agent, or unblocked,
/// where the assignment decision does. It stays assignable, and the agent's
/// instantiation assigns it.
#[tokio::test]
async fn an_agent_never_instantiated_ends_nothing() {
    let fx = proposing_fixture();
    create_upstream(&fx).await;
    fx.apply_task_command(create_command(vec![upstream_dependency()]))
        .await
        .expect("a task for an agent with no state creates");
    for _round in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Blocked);
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);

    end_upstream(&fx).await;
    for _round in 0..2 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert!(task.dependencies_satisfied);
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);
    assert_eq!(
        task.last_refusal.map(|refusal| refusal.reason.code()),
        Some("agent-not-instantiated")
    );

    fx.instantiate_agent().await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let task = fx.task_snapshot().await;
    assert!(task.assignment.is_some(), "the task is assigned");
    assert!(task.cancellation.is_none());
}

/// A suspended agent is not terminated: its unassigned task stays
/// assignable, refused once however often it settles, and the resume
/// assigns it.
#[tokio::test]
async fn a_suspended_agents_unassigned_task_stays_assignable() {
    let fx = proposing_fixture();
    refused_while_suspended(&fx).await;
    for _round in 0..3 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
    }
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert!(task.cancellation.is_none(), "{:?}", task.cancellation);
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::AssignmentRefused).await,
        1
    );

    resume_agent(&fx).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let task = fx.task_snapshot().await;
    assert!(task.assignment.is_some(), "the resume lets it be assigned");
    assert!(task.cancellation.is_none());
}

/// A settle pass reads an unassigned task's agent once: the assignment
/// decision reads it, and the terminated-agent step leaves a task that
/// awaits assignment to that decision rather than reading the agent too.
#[tokio::test]
async fn a_settle_pass_reads_an_unassigned_tasks_agent_once() {
    for terminated in [false, true] {
        let fx = proposing_fixture();
        refused_while_suspended(&fx).await;
        if terminated {
            fx.terminate_agent().await;
        }

        fx.agents.reset_loads();
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        assert_eq!(
            fx.agents.loads(),
            1,
            "the pass read the agent once; terminated: {terminated}"
        );
        assert_eq!(
            fx.task_snapshot().await.status == AgentTaskStatus::Cancelled,
            terminated,
            "a terminated agent's task ends on that one read"
        );
    }
}

/// The request to cancel a terminated agent's task is recorded under one
/// operation id derived from the task, whichever step reached the task: the
/// settle pass of an assigned task, or the assignment decision of one that
/// was never assigned. A retry of either is then the same request.
#[tokio::test]
async fn a_terminated_agents_cancellation_is_recorded_under_one_derived_operation_id() {
    let expected = AgentOperationId::new(
        AgentOperationKind::Command,
        [TENANT, TASK, "agent-terminated"],
    )
    .expect("the operation id derives");
    for assigned in [true, false] {
        let fx = proposing_fixture();
        if assigned {
            in_progress_world(&fx).await;
        } else {
            refused_while_suspended(&fx).await;
        }
        fx.terminate_agent().await;
        settle_world(&fx).await;

        let page = rakka_agent::AgentTaskHistoryStore::read(
            &fx.history,
            &task_scope(),
            AgentTaskHistoryCursor::start(),
        )
        .await
        .expect("the history reads");
        let requested: Vec<_> = page
            .entries
            .iter()
            .filter(|entry| entry.kind == AgentTaskHistoryKind::CancellationRequested)
            .map(|entry| entry.operation_id.clone())
            .collect();
        assert_eq!(
            requested,
            std::slice::from_ref(&expected),
            "assigned: {assigned}"
        );
    }
}

// --- the run's own lifecycle refusal -----------------------------------------

/// The tool the two-call turn gates behind an approval.
const GATED: &str = "wire-funds";

/// A turn that calls the gated tool and the ungated one.
fn gated_and_ungated_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Let me wire the funds and charge the card.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id is valid"),
                AgentToolId::new(GATED).expect("the tool id is valid"),
                json!({ "amount": 7 }),
            )
            .expect("the tool call is bounded"),
        )
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-2").expect("call id is valid"),
                tool_id(),
                json!({ "amount": 42 }),
            )
            .expect("the tool call is bounded"),
        )
}

/// A world over the production dispatcher and its real dispatch authority,
/// whose first turn calls [`GATED`] and [`TOOL`]: the gated call waits
/// behind its approval while the other is sent.
fn gated_and_ungated_world() -> AuthorityFixture {
    let registry = AgentToolRegistry::new()
        .register(
            tool_binding_for_spec(GATED, &AgentEffectSpec::non_idempotent())
                .with_checkpoint_required(),
        )
        .expect("the gated tool registers")
        .register(tool_binding_for_spec(
            TOOL,
            &AgentEffectSpec::non_idempotent(),
        ))
        .expect("the tool registers");
    AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, gated_and_ungated_turn())
            .with_turn_for(2, proposing_turn()),
        registry,
        None,
    )
}

/// The run's durable state, read exactly as recovery reads it.
async fn pipeline_run_state(fx: &AuthorityFixture) -> rakka_agent::AgentRunState {
    rakka_agent::load_agent_run_state(
        &fx.fx.runs,
        &run_scope(),
        &rakka_agent::AgentSchemaPolicy::default(),
    )
    .await
    .expect("the run state loads")
    .expect("the run exists")
}

/// The run's call to `tool`.
async fn call_to(fx: &AuthorityFixture, tool: &str) -> AgentRunEffect {
    pipeline_run_state(fx)
        .await
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| {
            effect
                .request
                .tool_call()
                .is_some_and(|call| call.tool.as_str() == tool)
        })
        .cloned()
        .unwrap_or_else(|| panic!("the run holds a call to {tool}"))
}

/// Every checkpoint the run holds, open or closed.
async fn pipeline_checkpoints(fx: &AuthorityFixture) -> Vec<AgentCheckpoint> {
    pipeline_run_state(fx)
        .await
        .loop_state()
        .expect("the loop exists")
        .open_checkpoints()
        .to_vec()
}

/// Settles the task and the run, then dispatches, until the ungated call's
/// ticket is ready to claim; the gated call waits on its approval.
async fn ungated_call_ready(fx: &AuthorityFixture) {
    fx.start().await;
    for _round in 0..8 {
        fx.settle().await;
        let held = pipeline_run_state(fx)
            .await
            .loop_state()
            .is_some_and(|loop_state| {
                loop_state.effects().iter().any(|effect| {
                    effect
                        .request
                        .tool_call()
                        .is_some_and(|call| call.tool.as_str() == TOOL)
                        && effect.status == AgentRunEffectStatus::Ready
                })
            });
        if held {
            // Flush the ticket once more (idempotent), so a pass can claim it.
            fx.settle().await;
            return;
        }
        let _pass = fx
            .pipeline()
            .pump_run(&run_scope())
            .await
            .expect("the pass runs");
    }
    panic!("the ungated call never became ready");
}

/// A run whose own dispatch is refused because its agent is terminated, before
/// its task's settle pass reaches it, winds down as a cancel does: it ends
/// `Cancelled` under `agent-terminated`, its open approval closes, and the
/// refused call's record still says what refused it. The task's settle that
/// follows cancels the task, whose `RunCancel` the ended run answers from its
/// record, and the task ends `Cancelled`. The run used to end `Failed` with
/// `effect-failed`.
#[tokio::test]
async fn a_run_whose_dispatch_is_refused_first_winds_down_as_a_cancel() {
    let fx = gated_and_ungated_world();
    ungated_call_ready(&fx).await;
    let waiting = pipeline_checkpoints(&fx).await;
    assert_eq!(waiting.len(), 1, "the gated call waits on its approval");
    assert_eq!(waiting[0].kind, AgentCheckpointKind::Approval);
    assert!(waiting[0].status.is_waiting());

    fx.fx.terminate_agent().await;
    // The dispatcher reaches the run first: no task settles before it.
    let _pass = fx
        .pipeline()
        .pump_run(&run_scope())
        .await
        .expect("the pass runs");

    assert!(
        fx.fx.task_snapshot().await.cancellation.is_none(),
        "the task has not settled since the terminate"
    );
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason.clone()),
        (AgentRunStatus::Cancelled, Some(run_terminated())),
        "the run winds down as a cancel, not as a failed effect"
    );
    let closed = pipeline_checkpoints(&fx).await;
    assert_eq!(closed.len(), 1);
    assert_eq!(
        closed[0].status,
        AgentCheckpointStatus::Cancelled,
        "the approval no longer waits for a person"
    );
    let refused = call_to(&fx, TOOL).await;
    assert_eq!(refused.status, AgentRunEffectStatus::Failed);
    assert_eq!(
        refused.last_error_code.as_deref(),
        Some(AGENT_TERMINATED_CODE),
        "the call's record says what refused it"
    );
    assert_eq!(
        refused.last_error_reason,
        Some(AgentFailureReason::definitive(
            AGENT_LIFECYCLE_REFUSAL_REASON
        ))
    );
    assert_eq!(
        call_to(&fx, GATED).await.status,
        AgentRunEffectStatus::Cancelled,
        "the gated call was never sent"
    );
    assert_eq!(fx.tools.invocation_count(TOOL), 0);
    assert_eq!(fx.tools.invocation_count(GATED), 0);

    // The task's settle reaches the ended run, which keeps its reason.
    for _round in 0..4 {
        fx.settle().await;
    }
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert_eq!(task.outstanding_escrow, 0, "the ledger closed");
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(run.terminal_reason, Some(run_terminated()));
}

/// A run already ending for a reason of its own keeps it when its task's
/// cancel, which carries another, reaches it. Two checks hold this, and
/// either would do: a run-cancel leaves a run that is winding down as it is,
/// and a wind-down never replaces a reason already recorded.
#[tokio::test]
async fn a_run_already_ending_keeps_its_own_reason_over_its_tasks_cancel() {
    let fx = proposing_fixture();
    in_progress_world(&fx).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, AGENT, "by-hand"],
            )
            .expect("the operation id derives"),
            reason: "operator stopped the work".to_string(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the cancel applies");
    let by_hand = AgentRunTerminalReason::CancellationRequested {
        reason: "operator stopped the work".to_string(),
    };
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelling, Some(by_hand.clone())),
        "the run is winding down, and has not ended"
    );
    assert_eq!(
        fx.task_snapshot().await.status,
        AgentTaskStatus::InProgress,
        "the task has not heard"
    );

    fx.terminate_agent().await;
    settle_world(&fx).await;

    let task = fx.task_snapshot().await;
    assert_eq!(
        (task.status, task.terminal_reason),
        (AgentTaskStatus::Cancelled, Some(terminated())),
        "the task ends for its agent"
    );
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelled, Some(by_hand)),
        "the run was cancelled by the operator, and still says so"
    );
}

/// A retry refused because the run's agent is terminated, after an earlier
/// attempt of the generation started, still parks `Indeterminate` behind a
/// reconciliation checkpoint: that attempt may have reached the target, so
/// the refusal cannot say nothing ran. The run is not wound down by it. The
/// task's cancel that follows keeps the reconciliation for a person.
#[tokio::test]
async fn a_possibly_started_generation_still_parks_for_reconciliation() {
    let mut fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, tool_calling_turn())
            .with_turn_for(2, proposing_turn()),
        tool_registry_for_spec(
            TOOL,
            &AgentEffectSpec::idempotent(3).expect("the spec is valid"),
        ),
        None,
    );
    fx.tools = RecordingToolExecutor::new().with_failure(TOOL, "upstream-unavailable", "later");
    fx.start().await;
    fx.pump_until_tool_ticket().await;
    fx.expire_lease();
    let first = fx.one_pass().await;
    assert_eq!(
        (first.invoked, first.failed_attempts),
        (1, 1),
        "the first attempt ran and failed"
    );

    fx.fx.terminate_agent().await;
    fx.expire_lease();
    let _pass = fx
        .pipeline()
        .pump_run(&run_scope())
        .await
        .expect("the pass runs");

    assert_eq!(fx.tools.invocation_count(TOOL), 1, "the retry was refused");
    let parked = call_to(&fx, TOOL).await;
    assert_eq!(parked.status, AgentRunEffectStatus::Indeterminate);
    assert_eq!(
        parked.last_error_code.as_deref(),
        Some(AGENT_TERMINATED_CODE)
    );
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::WaitingForReconciliation);
    assert_eq!(run.terminal_reason, None, "the park is not a wind-down");
    let open = pipeline_checkpoints(&fx).await;
    assert_eq!(open.len(), 1);
    assert_eq!(
        open[0].kind,
        AgentCheckpointKind::IndeterminateEffectReconciliation
    );
    assert!(open[0].status.is_waiting());

    for _round in 0..4 {
        fx.settle().await;
    }
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::WaitingForReconciliation);
    assert_eq!(run.terminal_reason, Some(run_terminated()));
    assert!(
        pipeline_checkpoints(&fx).await[0].status.is_waiting(),
        "the reconciliation still waits for a person"
    );
    let task = fx.fx.task_snapshot().await;
    assert!(!task.status.is_terminal(), "the task waits for the person");
    assert_eq!(
        task.cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated())
    );
}

/// Creates each delegated child through the task entity, as the in-process
/// A2A send executor does, and maps a refusal onto its finding exactly as
/// that executor does (`rakka-a2a`'s `agents/delegation.rs`): the task
/// error's own code, and no reason. A child whose agent is terminated is
/// refused `agent-terminated` at its creation.
struct CreatingChildExecutor {
    tasks: TaskStore,
    agents: AgentStore,
    history: rakka_agent::InMemoryAgentTaskHistoryStore,
    router: rakka_agent::AgentExchangeRouter,
    clock: Arc<AtomicU64>,
}

impl CreatingChildExecutor {
    fn over(fx: &Fixture) -> Arc<Self> {
        Arc::new(Self {
            tasks: fx.tasks.clone(),
            agents: fx.agents.clone(),
            history: fx.history.clone(),
            router: fx.router.clone(),
            clock: fx.clock.clone(),
        })
    }
}

impl AgentA2aSendExecutor for CreatingChildExecutor {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        delegation: &'a AgentDelegationRecord,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aSendFinding> {
        Box::pin(async move {
            let child = child_task_for(delegation.requested_skill.as_str());
            let scope = AgentTaskScope::new(tenant(), child.clone()).expect("the scope is valid");
            let now = rakka_agent_workflow::AgentTimestampMillis::new(
                self.clock.fetch_add(1, Ordering::SeqCst),
            );
            let mut task = AgentTaskEntityStore::new(
                scope,
                self.tasks.clone(),
                self.agents.clone(),
                self.history.clone(),
            );
            task.recover(now).await.expect("the child entity recovers");
            let created = task
                .apply(
                    AgentTaskEntityCommand::Create {
                        operation_id: AgentOperationId::new(
                            AgentOperationKind::TaskCreation,
                            [TENANT, child.as_str(), "1"],
                        )
                        .expect("the operation id derives"),
                        creation: Box::new(AgentTaskCreation {
                            definition: task_definition(),
                            input: delegation.input.clone(),
                            assignee: Some(delegation.resolved.agent.clone()),
                            team: None,
                            goal: None,
                            goal_mode: Default::default(),
                            goal_spec: None,
                            parent: None,
                            dependencies: Vec::new(),
                            escrow: None,
                            wake: None,
                            delegation: None,
                            telemetry: Default::default(),
                        }),
                    },
                    &self.router,
                    now,
                )
                .await;
            Ok(match created {
                Ok(_) => AgentA2aSendFinding::Sent {
                    child_task: child,
                    child_run: None,
                    peer_status: "submitted".to_string(),
                },
                Err(error) => AgentA2aSendFinding::Refused {
                    code: error.code().to_string(),
                    message: error.to_string(),
                    reason: None,
                },
            })
        })
    }
}

/// The turn that delegates one translation.
fn delegating_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Delegating the translation.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("call id is valid"),
                delegation_tool_id(),
                json!({ "skill": SKILL, "input": { "text": "hello" } }),
            )
            .expect("the tool call is bounded"),
        )
}

fn specialist_scope(agent: &str) -> rakka_agent::AgentScope {
    rakka_agent::AgentScope::new(
        tenant(),
        rakka_agent::AgentId::new(agent).expect("the agent id is valid"),
    )
    .expect("the agent scope is valid")
}

/// The one delegation cell for `skill`'s child.
async fn delegation_cell_status(fx: &Fixture, skill: &str) -> AgentDelegationStatus {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let state = run.state().expect("state reads");
    state
        .loop_state()
        .expect("the loop exists")
        .delegations()
        .values()
        .find(|cell| cell.record.requested_skill.as_str() == skill)
        .map(|cell| cell.status.clone())
        .unwrap_or_else(|| panic!("the run holds a delegation of {skill}"))
}

/// An active agent's run that delegates to a terminated agent is not wound
/// down: the child's creation is refused `agent-terminated`, which reaches
/// the delegating run under that code with no lifecycle marker, so the send
/// stays a failed delegation. A single send's failure is the call's failed
/// tool result and the run goes on to its own result; a fan-out member's is
/// a failed tool result its coordinator survives, waiting on the child it
/// has.
#[tokio::test]
async fn a_delegation_to_a_terminated_agent_stays_a_failed_delegation() {
    let refused = AgentDelegationStatus::Failed {
        code: AGENT_TERMINATED_CODE.to_string(),
        reason: None,
    };

    // A single send.
    let fx = Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, delegating_turn())
            .with_turn_for(2, proposing_turn()),
    ))
    .with_delegation(delegation_config());
    let _ = fx
        .dispatcher
        .clone()
        .with_a2a_send_executor(CreatingChildExecutor::over(&fx));
    fx.instantiate_agent().await;
    fx.instantiate_agent_at(specialist_scope(SPECIALIST)).await;
    fx.terminate_agent_at(specialist_scope(SPECIALIST)).await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec_with_delegation(), true),
    ))
    .await
    .expect("the goal task creates");
    fx.pump().await.expect("the loop converges");

    assert_eq!(delegation_cell_status(&fx, SKILL).await, refused);
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (
            AgentRunStatus::Completed,
            Some(AgentRunTerminalReason::ResultAccepted)
        ),
        "the delegating run is not wound down by its child's refusal"
    );

    // A fan-out member's send: the summarizer is terminated, the translator
    // never instantiated, so its child is created and waits for an agent.
    let fx = fan_out_fixture(SkillNamedExecutor::new());
    let _ = fx
        .dispatcher
        .clone()
        .with_a2a_send_executor(CreatingChildExecutor::over(&fx));
    fx.instantiate_agent_at(specialist_scope(SPECIALIST_2))
        .await;
    fx.terminate_agent_at(specialist_scope(SPECIALIST_2)).await;
    create_fan_out_task(&fx, None).await;
    fx.pump().await.expect("the fan-out parks");

    assert_eq!(delegation_cell_status(&fx, SKILL_2).await, refused);
    assert!(matches!(
        delegation_cell_status(&fx, SKILL).await,
        AgentDelegationStatus::ChildCreated { .. }
    ));
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let state = run.state().expect("state reads");
    assert_eq!(
        state.status(),
        Some(AgentRunStatus::Running),
        "the coordinator survives its member's refusal"
    );
    assert_eq!(state.run().expect("the run exists").terminal_reason, None);
    let loop_state = state.loop_state().expect("the loop exists");
    assert_eq!(loop_state.phase(), AgentLoopPhase::AwaitingChildren);
    let failed = loop_state
        .tool_results()
        .iter()
        .find(|result| result.call_id.as_str() == "delegate-2")
        .expect("the refused send is the call's tool result");
    let AgentTaskContent::Inline(content) = &failed.content else {
        panic!("the failed send's result is inline: {:?}", failed.content);
    };
    assert_eq!(content["error"], json!(AGENT_TERMINATED_CODE));
}

/// The turn that delegates one translation and awaits it.
fn delegating_and_awaiting_turn() -> AgentModelTurn {
    delegating_turn().with_tool_call(
        AgentToolCallRequest::new(
            AgentToolCallId::new("await-1").expect("call id is valid"),
            fan_in_tool_id(),
            json!({}),
        )
        .expect("the tool call is bounded"),
    )
}

/// Creates the delegated child `child_task` for `delegation`, owned by and
/// assigned to `agent`, under the provenance its creation validated: the
/// fixture task's run is its parent, so the child reports there.
async fn create_delegated_child(
    fx: &Fixture,
    delegation: &rakka_agent::AgentDelegationId,
    child_task: &AgentTaskId,
    agent: &str,
) {
    let provenance = rakka_agent::AgentTaskDelegationProvenance {
        environments: Default::default(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        delegation: delegation.clone(),
        parent_task: task_scope().task().clone(),
        parent_run: run_scope(),
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        requested_skill: rakka_agent::AgentCapabilityId::new(SKILL)
            .expect("capability id is valid"),
        capability_scopes: Default::default(),
        credential_bindings: Vec::new(),
        result_schema: None,
        budget: None,
        deadline: None,
    };
    fx.apply_task_command_at(
        &scope_for(child_task.as_str()),
        AgentTaskEntityCommand::Create {
            operation_id: AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                [TENANT, child_task.as_str(), "1"],
            )
            .expect("the operation id derives"),
            creation: Box::new(AgentTaskCreation {
                definition: task_definition(),
                input: AgentTaskContent::inline(json!({ "text": "hello" }))
                    .expect("the input is inline-bounded"),
                assignee: Some(rakka_agent::AgentId::new(agent).expect("the agent id is valid")),
                team: None,
                goal: None,
                goal_mode: Default::default(),
                goal_spec: None,
                parent: Some(task_scope().task().clone()),
                dependencies: Vec::new(),
                escrow: None,
                wake: None,
                delegation: Some(Box::new(provenance)),
                telemetry: Default::default(),
            }),
        },
    )
    .await
    .expect("the delegated child creates");
}

/// The brief's main gap: a task another agent's live run delegated to the
/// terminated agent, which no index of the terminated agent names. Agent A's
/// run delegates a translation to agent B and awaits it, and B's task is in
/// progress, its run holding its model call. B is terminated. B's task's
/// settle pass cancels it, B's run winds down and ends `Cancelled`, and B's
/// task ends `Cancelled` / `agent-terminated`. Its report reaches A's run,
/// which is still live: the fan-in resolves on the cancelled child, and A's
/// run goes on to its own result, as it does for a child cancelled for any
/// other reason.
///
/// The test stands in for the peer surface: A's send names the child
/// (`SkillNamedExecutor`), and the test creates it under the provenance the
/// peer would, assigned to B.
#[tokio::test]
async fn a_task_delegated_to_a_terminated_agent_ends_and_its_live_parent_goes_on() {
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn_for(1, delegating_and_awaiting_turn())
                .with_turn_for(2, proposing_turn()),
        )
        .with_a2a_send_executor(SkillNamedExecutor::new()),
    )
    .with_delegation(delegation_config_with_fan_in());
    fx.instantiate_agent().await;
    fx.instantiate_agent_at(specialist_scope(SPECIALIST)).await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec_with_delegation(), true),
    ))
    .await
    .expect("the parent task creates");
    fx.pump().await.expect("the parent parks on its child");

    let children = committed_children(&fx).await;
    assert_eq!(children.len(), 1, "the parent sent one delegation");
    let (delegation, child_task) = children[0].clone();
    let child = scope_for(child_task.as_str());
    create_delegated_child(&fx, &delegation, &child_task, SPECIALIST).await;
    let child_run = AgentRunScope::new(
        tenant(),
        rakka_agent::AgentId::new(SPECIALIST).expect("the agent id is valid"),
        rakka_agent::run_id_for_assignment(
            &child_task,
            rakka_agent::AgentAssignmentGeneration::new(1),
        )
        .expect("the run id derives"),
    )
    .expect("the run scope is valid");

    // B's run is cranked to the model call it owes, and no further.
    for _round in 0..4 {
        fx.settle_task_at(&child).await.expect("the child settles");
        let mut run = fx.run_at(&child_run);
        if run.recover(fx.now()).await.is_ok() {
            run.settle_side_effects(&fx.router, fx.now())
                .await
                .expect("the child's run settles");
        }
    }
    let mut run = fx.run_at(&child_run);
    run.recover(fx.now()).await.expect("the child's run exists");
    let snapshot = run.snapshot().expect("snapshot").expect("the run exists");
    assert!(!snapshot.status.is_terminal());
    assert_eq!(
        snapshot.outstanding_effects, 1,
        "B's run waits on its model call"
    );
    drop(run);
    assert_eq!(
        task_at(&fx, &child).await.status,
        AgentTaskStatus::InProgress
    );
    let parent = fx.run_snapshot().await.expect("the parent run exists");
    assert!(!parent.status.is_terminal(), "A's run is live");
    assert_eq!(fx.dispatcher.model_calls(), 1, "only A's first turn ran");

    fx.terminate_agent_at(specialist_scope(SPECIALIST)).await;
    fx.settle_task_at(&child).await.expect("the child settles");
    assert_eq!(
        task_at(&fx, &child)
            .await
            .cancellation
            .map(|marker| marker.reason),
        Some(terminated()),
        "B's task's settle pass requested its own cancellation"
    );

    // B's world converges: its run is cancelled, answered by a dispatcher of
    // its own, so A's script is not spent on it.
    let child_dispatcher = ScriptedDispatcher::new();
    for _round in 0..8 {
        fx.settle_task_at(&child).await.expect("the child settles");
        let mut run = fx.run_at(&child_run);
        run.recover(fx.now())
            .await
            .expect("the child's run recovers");
        run.settle_side_effects(&fx.router, fx.now())
            .await
            .expect("the child's run settles");
        child_dispatcher
            .drive(&mut run, &fx.router, fx.now())
            .await
            .expect("the child's dispatcher drives");
    }

    let mut run = fx.run_at(&child_run);
    run.recover(fx.now())
        .await
        .expect("the child's run recovers");
    let snapshot = run.snapshot().expect("snapshot").expect("the run exists");
    assert_eq!(
        (snapshot.status, snapshot.terminal_reason),
        (AgentRunStatus::Cancelled, Some(run_terminated())),
        "B's run wound down as a cancel"
    );
    drop(run);
    let child_snapshot = task_at(&fx, &child).await;
    assert_eq!(
        (child_snapshot.status, child_snapshot.terminal_reason),
        (AgentTaskStatus::Cancelled, Some(terminated())),
        "B's task ended for its agent's terminate"
    );

    // The report reached A's run while it was still live.
    let mut run = fx.run();
    run.recover(fx.now())
        .await
        .expect("the parent run recovers");
    let state = run.state().expect("state reads");
    assert!(
        !state.status().expect("the run exists").is_terminal(),
        "A's run is still live when the report lands"
    );
    let report = state
        .loop_state()
        .expect("the loop exists")
        .delegation(&delegation)
        .expect("the cell exists")
        .result
        .clone()
        .expect("B's report reached A's run");
    assert_eq!(report.status, AgentTaskStatus::Cancelled);
    drop(run);

    // A's run goes on to its own result.
    fx.pump().await.expect("the parent converges");
    let parent = fx.run_snapshot().await.expect("the parent run exists");
    assert_eq!(
        (parent.status, parent.terminal_reason),
        (
            AgentRunStatus::Completed,
            Some(AgentRunTerminalReason::ResultAccepted)
        ),
        "A's run went on past its cancelled child"
    );
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::Completed);
    assert_eq!(fx.dispatcher.model_calls(), 2, "A ran its second turn");
}

/// A run's own delegation send refused because the run's own agent is
/// terminated settles its delegation cell failed as it winds down, so the
/// cancelled run ends rather than waiting `Cancelling` on a child that was
/// never sent. The cell keeps the code and the marker that refused it.
#[tokio::test]
async fn a_runs_own_send_refused_for_its_lifecycle_settles_its_cell_and_the_run_ends() {
    let executor = SkillNamedExecutor::new();
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, delegating_turn())
            .with_turn_for(2, proposing_turn()),
        AgentToolRegistry::new(),
        None,
    )
    .with_delegation(delegation_config())
    .with_a2a_send_executor(executor.clone());
    fx.fx
        .instantiate_agent_with_envelope(fx.envelope.clone())
        .await;
    fx.fx
        .apply_task_command(goal_task_creation_command(
            task_definition(),
            goal_spec_draft(goal_spec_with_delegation(), true),
        ))
        .await
        .expect("the goal task creates");
    effect_of_kind_ready(&fx, AgentRunEffectKind::A2aSendCall).await;

    fx.fx.terminate_agent().await;
    let _pass = fx
        .pipeline()
        .pump_run(&run_scope())
        .await
        .expect("the pass runs");

    // The sweeps that follow settle the task and the run; none of them can
    // settle a cell its effect left behind.
    for _round in 0..4 {
        fx.settle().await;
    }

    assert_eq!(executor.invocations(), 0, "the send never left the run");
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelled, Some(run_terminated())),
        "the run ends; no child holds it open"
    );
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    let state = pipeline_run_state(&fx).await;
    let cell = state
        .loop_state()
        .expect("the loop exists")
        .delegations()
        .values()
        .next()
        .expect("the cell exists");
    assert_eq!(
        cell.status,
        AgentDelegationStatus::Failed {
            code: AGENT_TERMINATED_CODE.to_string(),
            reason: Some(AgentFailureReason::definitive(
                AGENT_LIFECYCLE_REFUSAL_REASON
            )),
        }
    );
}

/// Settles the task and the run, then dispatches, until the run holds an
/// effect of `kind` whose ticket is ready to claim, and flushes it once more.
async fn effect_of_kind_ready(fx: &AuthorityFixture, kind: AgentRunEffectKind) {
    for _round in 0..8 {
        fx.settle().await;
        let ready = pipeline_run_state(fx)
            .await
            .loop_state()
            .is_some_and(|loop_state| {
                loop_state.effects().iter().any(|effect| {
                    effect.kind() == kind && effect.status == AgentRunEffectStatus::Ready
                })
            });
        if ready {
            fx.settle().await;
            return;
        }
        let _pass = fx
            .pipeline()
            .pump_run(&run_scope())
            .await
            .expect("the pass runs");
    }
    panic!("no {kind:?} ticket became ready");
}

/// Terminates the agent, lets the dispatcher reach the run first, then runs
/// the task's and the run's sweeps; asserts the run and the task both end
/// `Cancelled` under `agent-terminated`.
async fn terminate_and_assert_the_run_ends(fx: &AuthorityFixture) {
    fx.fx.terminate_agent().await;
    let _pass = fx
        .pipeline()
        .pump_run(&run_scope())
        .await
        .expect("the pass runs");
    for _round in 0..4 {
        fx.settle().await;
    }
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelled, Some(run_terminated())),
        "the run ends; no cell holds it open"
    );
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
}

/// The lifecycle marker the run's own refusal carries.
fn lifecycle_marker() -> Option<AgentFailureReason> {
    Some(AgentFailureReason::definitive(
        AGENT_LIFECYCLE_REFUSAL_REASON,
    ))
}

/// A run's own handoff send refused because the run's own agent is
/// terminated settles its handoff cell failed as it winds down, so the
/// cancelled run ends rather than waiting `Cancelling` on a target the send
/// never reached. The cell keeps the code and the marker that refused it.
#[tokio::test]
async fn an_own_refusal_of_a_handoff_settles_its_cell_and_the_run_ends() {
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, handoff_turn())
            .with_turn_for(2, proposing_turn()),
        AgentToolRegistry::new(),
        None,
    )
    .with_delegation(handoff_config());
    fx.fx
        .instantiate_agent_with_envelope(fx.envelope.clone())
        .await;
    fx.fx
        .apply_task_command(goal_task_creation_command(
            handoff_task_definition(),
            goal_spec_draft(goal_spec_with_handoff(), true),
        ))
        .await
        .expect("the goal task creates");
    effect_of_kind_ready(&fx, AgentRunEffectKind::A2aSendCall).await;
    assert!(
        pipeline_run_state(&fx)
            .await
            .loop_state()
            .and_then(|loop_state| loop_state.handoff())
            .is_some_and(|cell| cell.status.awaits_target()),
        "the handoff waits on its send"
    );

    terminate_and_assert_the_run_ends(&fx).await;

    let state = pipeline_run_state(&fx).await;
    let cell = state
        .loop_state()
        .expect("the loop exists")
        .handoff()
        .expect("the handoff cell exists");
    assert_eq!(
        cell.status,
        rakka_agent::AgentHandoffStatus::Failed {
            code: AGENT_TERMINATED_CODE.to_string(),
            reason: lifecycle_marker(),
        }
    );
}

/// A run's own workflow start refused because the run's own agent is
/// terminated settles its invocation cell failed as it winds down, so the
/// cancelled run ends rather than waiting `Cancelling` on a child run the
/// start never reached. The cell keeps the code; it records no reason.
#[tokio::test]
async fn an_own_refusal_of_a_workflow_start_settles_its_cell_and_the_run_ends() {
    let mut envelope = envelope_for_registry(&AgentToolRegistry::new());
    envelope.workflow_tools.insert(workflow_tool_id());
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(
                1,
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                    .with_text("Invoking the refund workflow.")
                    .with_tool_call(
                        AgentToolCallRequest::new(
                            AgentToolCallId::new("invoke-1").expect("call id is valid"),
                            AgentToolId::new(WORKFLOW_TOOL).expect("the tool id is valid"),
                            json!({ "order": "o-1" }),
                        )
                        .expect("the tool call is bounded"),
                    ),
            )
            .with_turn_for(2, proposing_turn()),
        AgentToolRegistry::new(),
        None,
    )
    .with_envelope(envelope)
    .with_workflow_tools(workflow_config());
    fx.start().await;
    effect_of_kind_ready(&fx, AgentRunEffectKind::WorkflowStartCall).await;

    terminate_and_assert_the_run_ends(&fx).await;

    assert_eq!(
        fx.workflow_cell_failure_code().await.as_deref(),
        Some(AGENT_TERMINATED_CODE)
    );
}

/// An own refusal on a live run that holds a gated, ungranted claim append
/// winds the run down through `cancel`, which settles that append
/// `Cancelled` in the same transition: the deepest re-entry of the outcome
/// path, one settle inside another, met through the production dispatcher on
/// an ordinary test thread. The append's gate closes, and the run ends.
#[tokio::test]
async fn an_own_refusal_settles_a_gated_append_through_the_nested_cancel() {
    let mut fx = AuthorityFixture::over(
        DeterministicModelAdapter::new().with_turn_for(1, proposing_turn()),
        AgentToolRegistry::new(),
        None,
    );
    fx.fx.policies = fx
        .fx
        .policies
        .clone()
        .with_claim_append_spec(
            AgentEffectSpec::idempotent(3)
                .expect("the spec is valid")
                .with_checkpoint_required(),
        )
        .expect("the policies are valid");
    fx.fx
        .instantiate_agent_with_envelope(fx.envelope.clone())
        .await;
    let space = rakka_agent::KnowledgeSpaceId::new("space-alpha").expect("the space id is valid");
    let mut spec = goal_spec();
    spec.knowledge_spaces.insert(space.clone());
    fx.fx
        .apply_task_command(goal_task_creation_command(
            task_definition(),
            goal_spec_draft(spec, true),
        ))
        .await
        .expect("the goal task creates");
    effect_of_kind_ready(&fx, AgentRunEffectKind::ModelCall).await;

    let mut run = fx.fx.run();
    run.recover(fx.fx.now()).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::AppendClaim {
            operation_id: claim_append_operation_id(&run_scope(), "gated")
                .expect("the operation id derives"),
            append: Box::new(rakka_agent::AgentClaimAppendRequest {
                space,
                subject: "finding".to_string(),
                predicate: "links".to_string(),
                object: rakka_agent::AgentClaimObjectRequest::Value(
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
        },
        &fx.fx.router,
        fx.fx.now(),
    )
    .await
    .expect("the append applies");
    drop(run);
    let append = |state: &rakka_agent::AgentRunState| {
        state
            .loop_state()
            .expect("the loop exists")
            .effects()
            .iter()
            .find(|effect| effect.kind() == AgentRunEffectKind::ClaimAppendCall)
            .cloned()
            .expect("the run holds the append")
    };
    let held = append(&pipeline_run_state(&fx).await);
    assert_eq!(held.status, AgentRunEffectStatus::Pending);
    let gate = pipeline_checkpoints(&fx).await;
    assert_eq!(gate.len(), 1, "the append opened its gate");
    assert_eq!(gate[0].kind, AgentCheckpointKind::Approval);
    assert!(gate[0].status.is_waiting());

    fx.fx.terminate_agent().await;
    let _pass = fx
        .pipeline()
        .pump_run(&run_scope())
        .await
        .expect("the pass runs");

    let state = pipeline_run_state(&fx).await;
    assert_eq!(
        (
            state.status(),
            state.run().expect("the run exists").terminal_reason.clone()
        ),
        (Some(AgentRunStatus::Cancelled), Some(run_terminated())),
        "the refusal wound the run down and it ended"
    );
    assert_eq!(
        append(&state).status,
        AgentRunEffectStatus::Cancelled,
        "the ungranted append settled with its gate"
    );
    let model = state
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::ModelCall)
        .cloned()
        .expect("the run holds the model call");
    assert_eq!(model.status, AgentRunEffectStatus::Failed);
    assert_eq!(
        model.last_error_code.as_deref(),
        Some(AGENT_TERMINATED_CODE)
    );
    let closed = pipeline_checkpoints(&fx).await;
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].status, AgentCheckpointStatus::Cancelled);
}

// --- the wind-down's sends pass the lifecycle check --------------------------

/// A workflow start executor whose every child starts.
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

/// A workflow cancel executor that counts the cancels it delivers, each of
/// which the child's inbox accepts.
#[derive(Clone, Default)]
struct RecordingWorkflowCancels {
    delivered: Arc<AtomicU64>,
}

impl RecordingWorkflowCancels {
    /// How many cancels reached the child.
    fn delivered(&self) -> u64 {
        self.delivered.load(Ordering::SeqCst)
    }
}

impl AgentWorkflowCancelExecutor for RecordingWorkflowCancels {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _invocation: &'a AgentWorkflowInvocationRecord,
        _reason: &'a str,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentWorkflowCancelFinding> {
        self.delivered.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(AgentWorkflowCancelFinding::Requested) })
    }
}

/// The turn that starts the refund workflow and awaits it.
fn workflow_await_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Invoking the refund workflow and awaiting it.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("invoke-1").expect("call id is valid"),
                AgentToolId::new(WORKFLOW_TOOL).expect("the tool id is valid"),
                json!({ "order": "o-1" }),
            )
            .expect("the tool call is bounded"),
        )
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("await-1").expect("call id is valid"),
                fan_in_tool_id(),
                json!({}),
            )
            .expect("the tool call is bounded"),
        )
}

/// A world over the production dispatcher and its real dispatch authority
/// whose run started a workflow child that can be cancelled, and rests on
/// it with nothing outstanding: a cancel of the run owes the child one
/// `WorkflowCancelCall`. Cancels go to `cancels`.
async fn resting_on_a_workflow_child(cancels: &RecordingWorkflowCancels) -> AuthorityFixture {
    let mut envelope = envelope_for_registry(&AgentToolRegistry::new());
    envelope.workflow_tools.insert(workflow_tool_id());
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, workflow_await_turn())
            .with_turn_for(2, proposing_turn()),
        AgentToolRegistry::new(),
        None,
    )
    .with_envelope(envelope)
    .with_delegation(delegation_config_with_fan_in())
    .with_workflow_tools(
        rakka_agent::AgentRunWorkflowConfig::new()
            .with_descriptor(workflow_tool_descriptor().with_cancellation_support())
            .expect("the workflow configuration accepts the descriptor"),
    )
    .with_workflow_start_executor(Arc::new(StartingWorkflows))
    .with_workflow_cancel_executor(Arc::new(cancels.clone()));
    fx.start().await;
    fx.pump().await;
    let state = pipeline_run_state(&fx).await;
    let loop_state = state.loop_state().expect("the loop exists");
    assert_eq!(loop_state.phase(), AgentLoopPhase::AwaitingChildren);
    assert_eq!(state.status(), Some(AgentRunStatus::Running));
    assert!(
        loop_state
            .workflow_invocations()
            .values()
            .all(|cell| matches!(cell.status, AgentWorkflowInvocationStatus::Started { .. })),
        "the child is started"
    );
    assert_eq!(cancels.delivered(), 0);
    fx
}

/// The run's cancel of its workflow child, read from durable state.
async fn workflow_cancel_of(fx: &AuthorityFixture) -> AgentRunEffect {
    pipeline_run_state(fx)
        .await
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::WorkflowCancelCall)
        .cloned()
        .expect("the run owes its child a cancel")
}

/// The workflow child's terminal result, relayed to the run as the host's
/// result relay does.
async fn the_child_reports(fx: &AuthorityFixture) {
    let invocation = pipeline_run_state(fx)
        .await
        .loop_state()
        .expect("the loop exists")
        .workflow_invocations()
        .keys()
        .next()
        .cloned()
        .expect("the run started one child");
    let command = AgentRunEntityCommand::record_workflow_result(
        &tenant(),
        invocation.clone(),
        child_workflow_run_id(&invocation),
        AgentWorkflowTerminalStatus::Cancelled,
        None,
        None,
        Some(rakka_agent::AgentContentDigest::sha256_of_bytes(b"result")),
    )
    .expect("the command derives");
    let mut run = fx.fx.run();
    run.recover(fx.fx.now()).await.expect("the run recovers");
    run.apply(command, &fx.fx.router, fx.fx.now())
        .await
        .expect("the child's result is taken");
}

/// A terminated agent's wind-down sends its workflow cancel: a cancel asks
/// work the agent was earlier authorized to start to stop, and starts
/// nothing. The run then waits for the child's result, and ends `Cancelled`
/// under `agent-terminated` with its task. The cancel used to be refused
/// `agent-terminated`, and the child was never told.
#[tokio::test]
async fn a_terminated_agents_workflow_cancel_dispatches() {
    let cancels = RecordingWorkflowCancels::default();
    let fx = resting_on_a_workflow_child(&cancels).await;

    fx.fx.terminate_agent().await;
    fx.pump().await;

    assert_eq!(cancels.delivered(), 1, "the child was told to stop");
    let cancel = workflow_cancel_of(&fx).await;
    assert_eq!(cancel.status, AgentRunEffectStatus::Succeeded);
    assert_eq!(cancel.last_error_code, None);
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelling, Some(run_terminated())),
        "the run waits for the child's own result"
    );

    the_child_reports(&fx).await;
    for _round in 0..4 {
        fx.settle().await;
    }
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelled, Some(run_terminated()))
    );
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert_eq!(
        fx.adapter.calls(),
        1,
        "no model call was made after the first"
    );
}

/// A suspended agent's wind-down sends its workflow cancel too (the host's
/// addendum on #231): a task cancelled while its agent is stopped finishes
/// without a resume, and a resume would let the agent start new work. The
/// cancel used to be deferred `agent-dispatch-suspended` on every pass,
/// holding the run `Cancelling` until a resume.
#[tokio::test]
async fn a_suspended_agents_workflow_cancel_dispatches() {
    let cancels = RecordingWorkflowCancels::default();
    let fx = resting_on_a_workflow_child(&cancels).await;

    fx.set_suspended(true, "suspend-1").await;
    fx.fx
        .apply_task_command(user_cancel())
        .await
        .expect("the cancel applies");
    // The task's settle tells the run, which owes its child the cancel.
    fx.settle().await;
    fx.settle().await;
    let pass = fx
        .pipeline()
        .pump_run(&run_scope())
        .await
        .expect("the pass runs");

    assert_eq!(pass.deferred, 0, "{pass:?}");
    assert_eq!(cancels.delivered(), 1, "the child was told to stop");
    assert_eq!(
        workflow_cancel_of(&fx).await.status,
        AgentRunEffectStatus::Succeeded
    );

    the_child_reports(&fx).await;
    for _round in 0..4 {
        fx.settle().await;
    }
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: "user".to_string(),
        }),
        "the user's cancel ended the task, not a terminate"
    );
    let mut agent = AgentEntityStore::new(agent_scope(), fx.fx.agents.clone());
    agent.recover().await.expect("the agent recovers");
    assert_eq!(
        agent
            .state()
            .expect("the state reads")
            .expect("the agent exists")
            .status(),
        AgentLifecycleStatus::Suspended,
        "the task ended with the agent still suspended"
    );
    assert_eq!(fx.adapter.calls(), 1, "the suspended agent started nothing");
}

/// The tool route of the compensation worlds: every call is sent and no
/// answer is read, so its outcome is unknown.
#[derive(Clone, Default)]
struct UnknownOutcome {
    calls: Arc<AtomicU64>,
}

impl AgentDispatchToolExecutor for UnknownOutcome {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _call: &'a AgentToolCallRequest,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentTaskContent> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Err(AgentDispatchError::outcome_unknown(
                "scripted-outcome-unknown",
                "the call was sent and no answer was read",
            ))
        })
    }
}

/// The compensation a person schedules for the unknown call.
const COMPENSATION: &str = "refund-charge";

/// The code a failing compensation's target refuses the undo under.
const REFUND_DECLINED: &str = "refund-declined";

/// A world over the production dispatcher and its real dispatch authority
/// whose one non-idempotent tool call was sent and never answered: the run
/// parks for a reconciliation, and only a person's `Compensate` decision
/// schedules a compensation. Compensations go to `compensations`.
async fn parked_on_an_unknown_call(compensations: &RecordingCompensations) -> AuthorityFixture {
    let tool = UnknownOutcome::default();
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, tool_calling_turn())
            .with_turn_for(2, proposing_turn()),
        tool_registry_for_spec(TOOL, &AgentEffectSpec::non_idempotent()),
        None,
    )
    .with_tool_executor(Arc::new(tool.clone()))
    .with_compensation_executor(Arc::new(compensations.clone()));
    fx.start().await;
    fx.pump_until_tool_ticket().await;
    let pass = fx.one_pass().await;
    assert_eq!(pass.parked_indeterminate, 1, "{pass:?}");
    assert_eq!(tool.calls.load(Ordering::SeqCst), 1, "the call was sent");
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::WaitingForReconciliation);
    fx
}

/// A person decides to compensate the unknown call, through the run's open
/// reconciliation checkpoint.
async fn decide_to_compensate(fx: &AuthorityFixture) {
    let checkpoint = pipeline_checkpoints(fx)
        .await
        .into_iter()
        .find(|checkpoint| {
            checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
                && checkpoint.status.is_waiting()
        })
        .expect("the reconciliation waits for a person");
    let now = fx.fx.now();
    let mut run = fx.fx.run();
    run.recover(now).await.expect("the run recovers");
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &agent_scope(),
                "compensate",
            )
            .expect("the decision key derives"),
            checkpoint_id: checkpoint.checkpoint_id,
            resolver: resolver(),
            decision: Box::new(AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::Compensate {
                    compensation: AgentCompensationRef::new(COMPENSATION)
                        .expect("the reference is valid"),
                },
            )),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
        &fx.fx.router,
        now,
    )
    .await
    .expect("the compensation decision applies");
}

/// The run's compensation, read from durable state.
async fn compensation_of(fx: &AuthorityFixture) -> AgentRunEffect {
    pipeline_run_state(fx)
        .await
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::CompensationCall)
        .cloned()
        .expect("the run holds the compensation")
}

/// A terminated agent's compensation runs: the person who decided to undo
/// the call gets the undo, which is part of clearing the agent's unfinished
/// work. The run and its task end `Cancelled` under `agent-terminated`. The
/// compensation used to be refused `agent-terminated`, so the undo the person
/// decided on never ran.
#[tokio::test]
async fn a_terminated_agents_compensation_dispatches() {
    let compensations = RecordingCompensations::default();
    let fx = parked_on_an_unknown_call(&compensations).await;

    fx.fx.terminate_agent().await;
    for _round in 0..4 {
        fx.settle().await;
    }
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (
            AgentRunStatus::WaitingForReconciliation,
            Some(run_terminated())
        ),
        "the run is cancelled and still waits for the person"
    );

    decide_to_compensate(&fx).await;
    fx.expire_lease();
    fx.pump().await;

    assert_eq!(compensations.seen(), vec![COMPENSATION], "the undo ran");
    let compensation = compensation_of(&fx).await;
    assert_eq!(compensation.status, AgentRunEffectStatus::Succeeded);
    assert_eq!(compensation.last_error_code, None);
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelled, Some(run_terminated()))
    );
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
}

/// Studio's Remove path (#231, condition 1). A compensation scheduled while
/// the agent is suspended waits: it is deferred, no attempt is spent, and
/// nothing reaches the executor, as a person who stopped the agent was
/// promised. The terminate that follows releases it, because a terminated
/// agent has no later chance to run it: the next pass sends it, and the task
/// ends `Cancelled` under `agent-terminated`. The terminate used to refuse it
/// `agent-terminated` instead, and the run read `effect-compensated` though
/// nothing was compensated.
#[tokio::test]
async fn a_suspended_agents_compensation_waits_and_a_terminate_releases_it() {
    let compensations = RecordingCompensations::default();
    let fx = parked_on_an_unknown_call(&compensations).await;

    fx.set_suspended(true, "suspend-1").await;
    decide_to_compensate(&fx).await;
    fx.expire_lease();
    let pass = fx.one_pass().await;
    assert!(pass.deferred >= 1, "the compensation is deferred: {pass:?}");
    assert_eq!(pass.invoked, 0);
    assert_eq!(pass.failed_attempts, 0, "no attempt was spent");
    assert!(
        compensations.seen().is_empty(),
        "nothing reached the executor"
    );
    let held = compensation_of(&fx).await;
    assert!(held.is_outstanding(), "the compensation waits: {held:?}");
    assert_eq!(held.attempts, 0);
    assert!(
        fx.fx.task_snapshot().await.cancellation.is_none(),
        "a suspension ends nothing"
    );

    fx.fx.terminate_agent().await;
    fx.expire_lease();
    fx.pump().await;

    assert_eq!(
        compensations.seen(),
        vec![COMPENSATION],
        "the terminate released it"
    );
    assert_eq!(
        compensation_of(&fx).await.status,
        AgentRunEffectStatus::Succeeded
    );
    // The run was winding down on the person's decision before the
    // terminate, so it keeps that decision's reason, as a run cancelled
    // first for another reason does. The task carries `agent-terminated`.
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (
            run.status,
            run.terminal_reason
                .as_ref()
                .map(AgentRunTerminalReason::code)
        ),
        (AgentRunStatus::Failed, Some("effect-compensated"))
    );
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
}

/// Studio's condition 2 on #231: every task ends, whatever its compensation
/// does. A compensation scheduled while the agent is suspended is
/// dispatched after the terminate, with no pass between the two. Its target
/// refuses the undo, so it fails, and its record keeps the target's code as
/// the failure's reason. The task still ends `Cancelled` under
/// `agent-terminated`.
#[tokio::test]
async fn a_failed_compensation_still_ends_the_task_cancelled() {
    let compensations = RecordingCompensations::failing(REFUND_DECLINED);
    let fx = parked_on_an_unknown_call(&compensations).await;

    fx.set_suspended(true, "suspend-1").await;
    decide_to_compensate(&fx).await;
    fx.fx.terminate_agent().await;
    fx.expire_lease();
    fx.pump().await;

    assert_eq!(
        compensations.seen(),
        vec![COMPENSATION],
        "the undo was attempted"
    );
    let compensation = compensation_of(&fx).await;
    assert!(
        !compensation.is_outstanding() && compensation.status != AgentRunEffectStatus::Succeeded,
        "the compensation failed: {compensation:?}"
    );
    assert_eq!(
        (
            compensation.last_error_code.as_deref(),
            compensation.last_error_reason
        ),
        (
            Some("dispatch-collaborator-failed"),
            Some(AgentFailureReason::definitive(REFUND_DECLINED))
        ),
        "the record says the target refused, not the lifecycle"
    );
    // The run was winding down on the person's decision before the
    // terminate, so it keeps that decision's reason, as a run cancelled
    // first for another reason does. The task carries `agent-terminated`.
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (
            run.status,
            run.terminal_reason
                .as_ref()
                .map(AgentRunTerminalReason::code)
        ),
        (AgentRunStatus::Failed, Some("effect-compensated"))
    );
    let task = fx.fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.terminal_reason, Some(terminated()));
    assert_eq!(task.outstanding_escrow, 0, "the ledger closed");
}

/// After a terminated agent's run has wound down, its own dispatch authority,
/// the production gate, still refuses a model call and a tool call
/// `agent-terminated`, with the lifecycle marker, as before. Every other
/// request kind, against every status, is held by the unit test
/// `tools::tests::the_lifecycle_check_passes_only_a_wind_downs_sends`.
#[tokio::test]
async fn a_terminated_agents_model_and_tool_calls_are_still_refused() {
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, tool_calling_turn())
            .with_turn_for(2, proposing_turn()),
        tool_registry_for_spec(TOOL, &AgentEffectSpec::non_idempotent()),
        None,
    );
    fx.start().await;
    fx.settle().await;
    let model = pipeline_run_state(&fx)
        .await
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.kind() == AgentRunEffectKind::ModelCall)
        .cloned()
        .expect("the run holds its model call");

    fx.fx.terminate_agent().await;
    fx.pump().await;
    let run = fx.fx.run_snapshot().await.expect("the run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelled, Some(run_terminated())),
        "the run wound down"
    );
    assert_eq!(fx.adapter.calls(), 0);
    assert_eq!(fx.tools.invocation_count(TOOL), 0);

    let gate = AgentEntityAuthority::new(fx.fx.agents.clone(), fx.authority.clone());
    let state = pipeline_run_state(&fx).await;
    for intent in [model, tool_intent(TOOL)] {
        let decision = gate
            .authorize(&run_scope(), &state, &intent, 1, fx.fx.now())
            .await
            .expect("the authority answers");
        let AgentDispatchDecision::Refused(refusal) = decision else {
            panic!("a {:?} of a terminated agent was granted", intent.kind());
        };
        assert_eq!(
            refusal,
            AgentAuthorityRefusal::agent_terminated(refusal.message.clone()),
            "a {:?} is refused as before",
            intent.kind()
        );
    }
}

// --- a continuous goal ---------------------------------------------------------

/// The agent every epoch of the agent-owned root's goal is assigned to: not
/// the root's own agent.
const EPOCH_WORKER: &str = "epoch-worker";

/// The scheduled occurrence due at `due_at`, under the initial schedule.
fn wake(due_at: u64) -> AgentWakeBinding {
    scheduled_wake_binding(due_at, ScheduleRevision::INITIAL)
}

/// The admission command a scanner delivers for `binding`.
fn admission(binding: &AgentWakeBinding) -> AgentTaskEntityCommand {
    wake_admission_command(binding.clone()).expect("the command derives")
}

/// Whether `reply` admitted its occurrence's epoch.
fn admitted(reply: &AgentTaskEntityReply) -> bool {
    matches!(
        reply,
        AgentTaskEntityReply::Applied { outcome }
            if matches!(
                outcome.wake,
                Some(AgentWakeOutcome::Disposition(AgentWakeDisposition::Admitted { .. }))
            )
    )
}

/// The code a command was refused with, whichever way the refusal came.
fn refusal_code(reply: Result<AgentTaskEntityReply, AgentTaskError>) -> Option<String> {
    match reply {
        Ok(AgentTaskEntityReply::Rejected { code, .. }) => Some(code),
        Err(error) => Some(error.code().to_string()),
        Ok(_) => None,
    }
}

/// The stored task at `scope`, when it exists.
async fn stored_task(fx: &Fixture, scope: &AgentTaskScope) -> Option<AgentTask> {
    rakka_agent::load_agent_task_state(&fx.tasks, scope, &Default::default())
        .await
        .expect("the task state loads")
        .and_then(|state| state.task().cloned())
}

/// The stored task at `scope`, which must exist.
async fn task_at(fx: &Fixture, scope: &AgentTaskScope) -> AgentTask {
    stored_task(fx, scope).await.expect("the task exists")
}

/// The root's wake gate, and how many epochs its controller admitted and
/// released.
async fn root_controller(fx: &Fixture) -> (AgentGoalLifecycleStatus, u64, u64) {
    let root = task_at(fx, &task_scope()).await;
    let controller = root
        .wake_controller
        .as_ref()
        .expect("the controller exists");
    (
        controller.lifecycle().status(),
        controller.counters().admitted,
        controller.counters().released,
    )
}

/// A task entity at `scope` that reads agents through `agents`.
fn task_entity_over(
    fx: &Fixture,
    scope: &AgentTaskScope,
    agents: FailingLoadStore<AgentEntityState>,
) -> AgentTaskEntityStore<
    TaskStore,
    FailingLoadStore<AgentEntityState>,
    InMemoryAgentTaskHistoryStore,
> {
    AgentTaskEntityStore::new(scope.clone(), fx.tasks.clone(), agents, fx.history.clone())
        .with_wake_timers(fx.rewake_parker.clone())
}

/// A router that delivers to task entities reading agents through `agents`,
/// and routes runs as the fixture does. The receiver of an exchange sent
/// through it reads agents through that store, so the store counts the
/// receiver's reads and no one else's.
fn router_over(fx: &Fixture, agents: FailingLoadStore<AgentEntityState>) -> AgentExchangeRouter {
    AgentExchangeRouter::new()
        .with_route(
            AgentEntityClass::Task,
            Arc::new(InProcessTaskEntityTransport::new(
                fx.tasks.clone(),
                agents,
                fx.history.clone(),
                fx.router.clone(),
                fx.clock.clone(),
            )),
        )
        .with_route(AgentEntityClass::Run, Arc::new(fx.run_transport.clone()))
}

/// The result the epoch of `binding`'s occurrence would send its goal, with
/// `status`, having spent nothing.
fn epoch_result(binding: &AgentWakeBinding, status: AgentTaskStatus) -> AgentExchangeEnvelope {
    let epoch_task = epoch_task_id_for_wake(binding.wake_id()).expect("the epoch derives");
    let epoch_scope =
        AgentTaskScope::new(tenant(), epoch_task.clone()).expect("the scope is valid");
    let operation_id = epoch_result_operation_id(&tenant(), &goal_id(), binding.wake_id())
        .expect("the operation id derives");
    let result = AgentEpochResult {
        wake: binding.wake_id().clone(),
        task: epoch_task,
        status,
        consumed: AgentBudgetConsumption::zero(),
        result_digest: None,
        verdict: None,
    };
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::EpochResult,
        AgentEntityAddress::Task(epoch_scope),
        AgentEntityAddress::Task(task_scope()),
        AgentExchangePayload::encode(AGENT_EPOCH_RESULT_PAYLOAD_TYPE, &result)
            .expect("the payload encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        AgentTimestampMillis::new(9_000),
    )
    .expect("the envelope builds")
}

/// Drives an admitted epoch until its run holds its model call, and no
/// further.
async fn epoch_run_until_its_model_call_is_out(
    fx: &Fixture,
    epoch: &AgentTaskScope,
    run: &AgentRunScope,
) {
    for _round in 0..16 {
        for scope in [task_scope(), epoch.clone()] {
            fx.settle_task_at(&scope).await.expect("the task settles");
        }
        let mut entity = fx.run_at(run);
        if entity.recover(fx.now()).await.is_ok() {
            entity
                .settle_side_effects(&fx.router, fx.now())
                .await
                .expect("the run settles");
            let out = entity
                .state()
                .expect("the run state reads")
                .loop_state()
                .is_some_and(|held| {
                    held.effects().iter().any(|effect| {
                        effect.kind() == AgentRunEffectKind::ModelCall
                            && effect.status == AgentRunEffectStatus::Ready
                    })
                });
            if out {
                return;
            }
        }
    }
    panic!("the epoch's run never sent its model call");
}

/// The first wake after the epoch agent is terminated still admits an
/// epoch when it comes before the root's first idle settle, because a wake
/// reads no agent. The test sends it before any settle. The epoch is created for the
/// terminated agent, its assignment decision reads that agent and cancels
/// it, and its cancelled result reaches the root. The root reads its epoch
/// agent on accepting that result and cancels itself, which retires its
/// gate. Nothing is dispatched.
///
/// The test sends no wake while that result is on its way to the root, so
/// one epoch is admitted, and the wake it sends after the root's
/// cancellation admits nothing. Under the default overlap policy, a wake
/// inside that window admits one more epoch
/// (`a_wake_before_the_cancelled_result_reaches_the_root_admits_one_more_epoch`).
#[tokio::test]
async fn the_first_wake_after_a_terminate_admits_one_epoch_and_both_end() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

    let first = wake(5);
    let reply = fx
        .apply_task_command(admission(&first))
        .await
        .expect("the first wake applies");
    assert!(
        admitted(&reply),
        "the first wake admits its epoch: {reply:?}"
    );
    let (epoch, epoch_run) = epoch_scopes_for(first.wake_id());
    for _round in 0..3 {
        fx.settle_task_at(&epoch).await.expect("the epoch settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }

    let epoch_task = task_at(&fx, &epoch).await;
    assert_eq!(
        (epoch_task.status, epoch_task.terminal_reason.clone()),
        (AgentTaskStatus::Cancelled, Some(terminated())),
        "the epoch's assignment decision cancelled it"
    );
    assert!(
        epoch_task.assignment.is_none(),
        "the epoch was never assigned"
    );

    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(
        (root.status, root.terminal_reason.clone()),
        (AgentTaskStatus::Cancelled, Some(terminated())),
        "the root ended on accepting the cancelled result"
    );
    assert_eq!(
        root.escrow.outstanding().count(),
        0,
        "the epoch's result reached the root and its budget came home"
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Retired, 1, 1),
        "one epoch admitted and released, and the gate retired"
    );
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );

    assert_eq!(fx.dispatcher.model_calls(), 0, "nothing was dispatched");
    assert!(
        rakka_agent::load_agent_run_state(&fx.runs, &epoch_run, &Default::default())
            .await
            .expect("the run state loads")
            .is_none(),
        "no epoch run was ever created"
    );

    let second = wake(2_005);
    assert_eq!(
        refusal_code(fx.apply_task_command(admission(&second)).await).as_deref(),
        Some("task-terminal"),
        "the ended root refuses the next wake"
    );
    let (second_epoch, _) = epoch_scopes_for(second.wake_id());
    assert!(
        stored_task(&fx, &second_epoch).await.is_none(),
        "the next wake admitted no epoch"
    );
    assert_eq!(root_controller(&fx).await.1, 1);
}

/// A wake inside the window: every wake before the root accepts the first
/// cancelled result admits an epoch. Under the default overlap policy
/// (`ForbidAndCoalesce`), the first wake after the epoch agent is terminated
/// admits an epoch, which its assignment decision cancels, and a second wake
/// that comes before that epoch's result reaches the root coalesces behind
/// it. The result's own release then promotes the coalesced occurrence,
/// owing its epoch, before the root reads its epoch agent. So two epochs are
/// admitted, both are created for the terminated agent and end `Cancelled`,
/// nothing is dispatched, and the root ends `Cancelled` / `agent-terminated`
/// with its gate retired. From then on no wake admits.
#[tokio::test]
async fn a_wake_before_the_cancelled_result_reaches_the_root_admits_one_more_epoch() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

    let first = wake(5);
    let reply = fx
        .apply_task_command(admission(&first))
        .await
        .expect("the first wake applies");
    assert!(
        admitted(&reply),
        "the first wake admits its epoch: {reply:?}"
    );
    let (first_epoch, first_run) = epoch_scopes_for(first.wake_id());
    // The epoch's assignment decision cancelled it, and its result is owed
    // on its own journal: only its courier delivers it.
    assert_eq!(
        task_at(&fx, &first_epoch).await.status,
        AgentTaskStatus::Cancelled
    );
    assert!(
        task_at(&fx, &task_scope()).await.cancellation.is_none(),
        "the cancelled result has not reached the root"
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 1, 0),
        "the first epoch holds the active slot"
    );

    let second = wake(1_005);
    let reply = fx
        .apply_task_command(admission(&second))
        .await
        .expect("the second wake applies");
    assert!(
        matches!(
            &reply,
            AgentTaskEntityReply::Applied { outcome }
                if matches!(
                    outcome.wake,
                    Some(AgentWakeOutcome::Disposition(AgentWakeDisposition::Coalesced { .. }))
                )
        ),
        "the second wake coalesces behind the active epoch: {reply:?}"
    );
    let (second_epoch, second_run) = epoch_scopes_for(second.wake_id());
    assert!(
        stored_task(&fx, &second_epoch).await.is_none(),
        "a coalesced occurrence has no epoch yet"
    );

    // The first epoch's courier delivers its cancelled result; the root's
    // courier delivers the promoted epoch's creation; that epoch's courier
    // delivers its own cancelled result.
    for _round in 0..4 {
        fx.settle_task_at(&first_epoch)
            .await
            .expect("the first epoch settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
        if stored_task(&fx, &second_epoch).await.is_some() {
            fx.settle_task_at(&second_epoch)
                .await
                .expect("the second epoch settles");
        }
    }

    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Retired, 2, 2),
        "two epochs admitted and released, and the gate retired"
    );
    for epoch in [&first_epoch, &second_epoch] {
        let epoch_task = task_at(&fx, epoch).await;
        assert_eq!(
            (epoch_task.status, epoch_task.terminal_reason.clone()),
            (AgentTaskStatus::Cancelled, Some(terminated())),
            "each admitted epoch ended cancelled"
        );
        assert!(
            epoch_task.assignment.is_none(),
            "no epoch was ever assigned"
        );
    }
    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(
        (root.status, root.terminal_reason.clone()),
        (AgentTaskStatus::Cancelled, Some(terminated())),
        "the root ended on accepting the first cancelled result"
    );
    assert_eq!(
        root.escrow.outstanding().count(),
        0,
        "both epochs' results reached the root"
    );
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );

    assert_eq!(fx.dispatcher.model_calls(), 0, "nothing was dispatched");
    for run in [&first_run, &second_run] {
        assert!(
            rakka_agent::load_agent_run_state(&fx.runs, run, &Default::default())
                .await
                .expect("the run state loads")
                .is_none(),
            "no epoch run was ever created"
        );
    }

    let third = wake(2_005);
    assert_eq!(
        refusal_code(fx.apply_task_command(admission(&third)).await).as_deref(),
        Some("task-terminal"),
        "the ended root refuses a later wake"
    );
    let (third_epoch, _) = epoch_scopes_for(third.wake_id());
    assert!(
        stored_task(&fx, &third_epoch).await.is_none(),
        "a later wake admitted no epoch"
    );
    assert_eq!(root_controller(&fx).await.1, 2);
}

/// A wake, and the settle pass that ends its command, read no agent for a
/// control root: a control root is not agent-owned, and its settle pass reads
/// its epoch agent only while no epoch runs, while this wake's epoch is
/// active then. A completed epoch's result reads none either: a delivery's
/// local progress reads an epoch agent only for a cancelled result.
///
/// The root alone reads agents through the counting store. The epoch the
/// wake creates is built by the courier over the fixture's store, so its
/// own assignment read is counted there and not here.
#[tokio::test]
async fn an_ordinary_wake_reads_no_agent() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;

    let agents = FailingLoadStore::over(fx.agents.clone());
    let mut root = task_entity_over(&fx, &task_scope(), agents.clone());
    root.recover(fx.now()).await.expect("the root recovers");
    fx.agents.reset_loads();
    let first = wake(5);
    let reply = root
        .apply(admission(&first), &fx.router, fx.now())
        .await
        .expect("the wake applies");
    assert!(admitted(&reply), "the wake admits its epoch: {reply:?}");
    root.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the root settles");

    assert_eq!(agents.loads(), 0, "the root read no agent");
    assert_eq!(
        fx.agents.loads(),
        1,
        "the epoch's assignment decision read its agent, through its own entity"
    );
    let (epoch, _) = epoch_scopes_for(first.wake_id());
    assert!(
        task_at(&fx, &epoch).await.assignment.is_some(),
        "the active agent was assigned the epoch"
    );

    let reply = root
        .accept(
            &epoch_result(&first, AgentTaskStatus::Completed),
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the completed result lands");
    assert!(reply.result().is_accepted(), "got {:?}", reply.result());
    assert_eq!(
        agents.loads(),
        0,
        "a completed epoch's result reads no agent"
    );
}

/// An epoch cancelled by a user, its agent active: the root reads the epoch
/// agent once on accepting the cancelled result, finds it active, and the
/// goal goes on to admit its next epoch.
#[tokio::test]
async fn a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    let first = wake(5);
    let reply = fx
        .apply_task_command(admission(&first))
        .await
        .expect("the wake applies");
    assert!(admitted(&reply), "the wake admits its epoch: {reply:?}");
    let (epoch, epoch_run) = epoch_scopes_for(first.wake_id());
    epoch_run_until_its_model_call_is_out(&fx, &epoch, &epoch_run).await;

    // From the cancel on, the root is the only reader of an agent: the
    // epoch's marker is set, so its own settle pass reads none, and neither
    // a control root's settle nor a run reads one.
    fx.agents.reset_loads();
    fx.apply_task_command_at(
        &epoch,
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, "epoch", "user-cancel"],
            )
            .expect("the operation id derives"),
            reason: "user".to_string(),
        },
    )
    .await
    .expect("the user's cancel applies");
    fx.pump_epoch(&epoch, &epoch_run)
        .await
        .expect("the cancelled epoch converges");

    let epoch_task = task_at(&fx, &epoch).await;
    assert_eq!(epoch_task.status, AgentTaskStatus::Cancelled);
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 1, 1),
        "the cancelled result released its wake"
    );
    assert_eq!(
        fx.agents.loads(),
        1,
        "the root read its epoch agent once, on accepting the cancelled result"
    );
    let root = task_at(&fx, &task_scope()).await;
    assert!(root.cancellation.is_none(), "{:?}", root.cancellation);
    assert!(!root.status.is_terminal());

    let second = wake(2_005);
    let reply = fx
        .apply_task_command(admission(&second))
        .await
        .expect("the next wake applies");
    assert!(admitted(&reply), "the goal goes on: {reply:?}");
    let (second_epoch, _) = epoch_scopes_for(second.wake_id());
    assert!(
        task_at(&fx, &second_epoch).await.assignment.is_some(),
        "the next epoch is assigned"
    );
}

/// A failed read of the epoch agent skips the step, with a warning, and the
/// delivery still lands: the result's settlement is already committed. The
/// root stays open, as a crash between that commit and the read leaves it.
/// A wake that comes before the root's next settle then admits one more
/// epoch, which is cancelled the same way, and its result's read ends the
/// goal. Without such a wake, that settle ends it
/// (`a_failed_epoch_agent_read_then_an_idle_settle_ends_the_goal`).
#[tokio::test]
async fn a_failed_epoch_agent_read_costs_one_more_epoch() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

    let first = wake(5);
    fx.apply_task_command(admission(&first))
        .await
        .expect("the first wake applies");
    let (epoch, _) = epoch_scopes_for(first.wake_id());
    assert_eq!(
        task_at(&fx, &epoch).await.status,
        AgentTaskStatus::Cancelled
    );

    let logs = CapturingSubscriber::install_global();
    let agents = FailingLoadStore::over(fx.agents.clone());
    agents.fail_loads(true);
    let mut entity = AgentTaskEntityStore::new(
        epoch.clone(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    );
    entity.recover(fx.now()).await.expect("the epoch recovers");
    let progress = entity
        .settle_side_effects(&router_over(&fx, agents.clone()), fx.now())
        .await
        .expect("the epoch settles");
    assert_skip_warnings_carry_no_ids(&logs, "the root could not read its epoch agent");
    assert_eq!(
        (progress.settled, progress.failed, progress.outstanding),
        (1, 0, 0),
        "the result was delivered and answered"
    );
    assert_eq!(agents.loads(), 1, "the root tried to read its epoch agent");
    let root = task_at(&fx, &task_scope()).await;
    assert!(
        root.cancellation.is_none(),
        "an unread agent cancels nothing"
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 1, 1),
        "the settlement committed and the gate is open"
    );

    let second = wake(2_005);
    let reply = fx
        .apply_task_command(admission(&second))
        .await
        .expect("the next wake applies");
    assert!(admitted(&reply), "one more epoch is admitted: {reply:?}");
    let (second_epoch, _) = epoch_scopes_for(second.wake_id());
    for _round in 0..3 {
        fx.settle_task_at(&second_epoch)
            .await
            .expect("the epoch settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
    assert_eq!(
        task_at(&fx, &second_epoch).await.status,
        AgentTaskStatus::Cancelled
    );
    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(
        (root.status, root.terminal_reason),
        (AgentTaskStatus::Cancelled, Some(terminated()))
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Retired, 2, 2)
    );
    assert_eq!(fx.dispatcher.model_calls(), 0);
}

/// An agent-owned root reads its own agent on its settle pass, as any
/// agent-owned task does. With its own agent terminated and its epoch agent
/// active, the settle step ends it, its run winds down, and its gate is
/// retired.
#[tokio::test]
async fn an_agent_owned_root_ends_when_its_own_agent_is_terminated() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    let worker = specialist_scope(EPOCH_WORKER);
    fx.instantiate_agent_at(worker.clone()).await;
    fx.create_continuous_task_with_mode(continuous_goal_mode_with_epoch(
        wake_policy(),
        Some(AgentEpochSpec {
            definition: task_definition(),
            assignee: worker.agent().clone(),
            observation_scope: None,
        }),
    ))
    .await;
    assert!(
        task_at(&fx, &task_scope()).await.assignment.is_some(),
        "the root's own run is assigned"
    );

    fx.terminate_agent().await;
    settle_world(&fx).await;

    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(
        (root.status, root.terminal_reason.clone()),
        (AgentTaskStatus::Cancelled, Some(terminated()))
    );
    assert_eq!(
        root_controller(&fx).await.0,
        AgentGoalLifecycleStatus::Retired
    );
    let run = fx.run_snapshot().await.expect("the root's run exists");
    assert_eq!(
        (run.status, run.terminal_reason),
        (AgentRunStatus::Cancelled, Some(run_terminated()))
    );
    assert_eq!(
        fx.dispatcher.model_calls(),
        1,
        "the one call the run had out when its task was cancelled"
    );
    let mut epoch_agent = AgentEntityStore::new(worker, fx.agents.clone());
    epoch_agent
        .recover()
        .await
        .expect("the epoch agent recovers");
    assert_eq!(
        epoch_agent
            .state()
            .expect("the state reads")
            .expect("the epoch agent exists")
            .status(),
        AgentLifecycleStatus::Active,
        "the epoch agent stays active"
    );

    let next = wake(5);
    assert_eq!(
        refusal_code(fx.apply_task_command(admission(&next)).await).as_deref(),
        Some("task-terminal")
    );
    let (epoch, _) = epoch_scopes_for(next.wake_id());
    assert!(stored_task(&fx, &epoch).await.is_none());
}

/// The goal-lifecycle transitions `metrics` counted, in order.
fn lifecycle_transitions(metrics: &InMemoryMetricsRecorder) -> Vec<String> {
    metrics
        .snapshot()
        .observations_named(METRIC_AGENT_GOAL_LIFECYCLE)
        .iter()
        .flat_map(|observation| {
            observation
                .attributes()
                .iter()
                .filter(|attribute| attribute.key() == "transition")
                .map(|attribute| attribute.value().to_string())
                .collect::<Vec<_>>()
        })
        .collect()
}

/// A goal the cancelled result's own transition decides keeps its reason.
/// The goal retires after one occurrence, and the result is the first
/// transition to observe that, so it decides the goal `retired`. The
/// requested-cancellation settle marks the root with that decision's reason
/// before the terminated-agent step runs, and the step, finding the root
/// marked, reads nothing.
#[tokio::test]
async fn a_goal_decided_by_the_cancelled_result_keeps_its_reason() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    let retires_after_one = wake_policy()
        .with_lifecycle(AgentWakeLifecyclePolicy {
            retirement: AgentWakeRetirementPolicy::AfterOccurrences { occurrences: 1 },
            ..AgentWakeLifecyclePolicy::DEFAULT
        })
        .expect("the lifecycle policy is valid");
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(retires_after_one),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the control task with a goal record is created");
    fx.terminate_agent().await;

    let first = wake(5);
    let reply = fx
        .apply_task_command(admission(&first))
        .await
        .expect("the wake applies");
    assert!(admitted(&reply), "the wake admits its epoch: {reply:?}");
    assert_eq!(
        root_controller(&fx).await.0,
        AgentGoalLifecycleStatus::Active,
        "the admission itself does not retire the gate"
    );
    let (epoch, _) = epoch_scopes_for(first.wake_id());
    assert_eq!(
        task_at(&fx, &epoch).await.status,
        AgentTaskStatus::Cancelled
    );

    fx.agents.reset_loads();
    for _round in 0..3 {
        fx.settle_task_at(&epoch).await.expect("the epoch settles");
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }

    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(
        root.goal_state
            .as_deref()
            .and_then(|goal| goal.terminal())
            .map(|decision| decision.reason.code()),
        Some("retired"),
        "the cancelled result's transition decided the goal"
    );
    assert_eq!(
        (root.status, root.terminal_reason.clone()),
        (
            AgentTaskStatus::Cancelled,
            Some(AgentTaskTerminalReason::CancellationRequested {
                reason: "goal-retired".to_string(),
            })
        ),
        "the decision recorded first keeps its reason"
    );
    assert_eq!(fx.agents.loads(), 0, "the marked root read no agent");
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );
}

/// The gate the cancelled-epoch step retires is counted on the
/// goal-lifecycle metric, as the gate a delivered `DelegationCancel` retires
/// is. The courier builds its entities with no recorder, so the result is
/// handed to a root that has one.
#[tokio::test]
async fn the_cancelled_epoch_steps_retirement_is_counted() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;
    let first = wake(5);
    fx.apply_task_command(admission(&first))
        .await
        .expect("the wake applies");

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
        .accept(
            &epoch_result(&first, AgentTaskStatus::Cancelled),
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the cancelled result lands");
    assert!(reply.result().is_accepted(), "got {:?}", reply.result());

    assert_eq!(
        root_controller(&fx).await.0,
        AgentGoalLifecycleStatus::Retired
    );
    assert_eq!(
        task_at(&fx, &task_scope()).await.status,
        AgentTaskStatus::Cancelled
    );
    assert_eq!(
        lifecycle_transitions(&metrics),
        vec!["retired".to_string()],
        "the retirement is counted once"
    );
}

/// A cancelled result the root refuses reads no agent, even with the epoch
/// agent terminated: only an accepted result is a reason to read. One sent
/// by a task other than the epoch its wake derives is a forgery.
#[tokio::test]
async fn a_refused_cancelled_result_reads_no_agent() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

    let honest = epoch_result(&wake(5), AgentTaskStatus::Cancelled);
    let impostor = AgentTaskScope::new(
        tenant(),
        AgentTaskId::new("impostor").expect("the task id is valid"),
    )
    .expect("the scope is valid");
    let forged = AgentExchangeEnvelope::new(
        honest.operation_id().clone(),
        AgentExchangeKind::EpochResult,
        AgentEntityAddress::Task(impostor),
        AgentEntityAddress::Task(task_scope()),
        honest.payload().clone(),
        AgentCorrelationId::new(honest.operation_id().as_str()),
        AgentTimestampMillis::new(9_000),
    )
    .expect("the envelope builds");

    let agents = FailingLoadStore::over(fx.agents.clone());
    let mut root = task_entity_over(&fx, &task_scope(), agents.clone());
    root.recover(fx.now()).await.expect("the root recovers");
    let reply = root
        .accept(&forged, &fx.router, fx.now())
        .await
        .expect("the forged result is answered");
    assert_eq!(
        reply.result().status().rejection_code(),
        Some("task-epoch-forged")
    );
    assert_eq!(agents.loads(), 0, "a refused result reads no agent");
    let root = task_at(&fx, &task_scope()).await;
    assert!(root.cancellation.is_none(), "{:?}", root.cancellation);
}

// --- an idle continuous root (issue #236) --------------------------------------

/// The warning the idle root's step logs when its read fails.
const IDLE_ROOT_SKIP: &str =
    "the settle pass could not read the idle continuous root's epoch agent";

/// Settles the root `rounds` times through the fixture's own stores.
async fn settle_root(fx: &Fixture, rounds: usize) {
    for _round in 0..rounds {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
}

/// The root's status and terminal reason.
async fn root_end(fx: &Fixture) -> (AgentTaskStatus, Option<AgentTaskTerminalReason>) {
    let root = task_at(fx, &task_scope()).await;
    (root.status, root.terminal_reason)
}

/// A goal paused by `SuspendContinuousGoal` admits no epoch, so no cancelled
/// result ever reaches it. Its settle pass reads the epoch agent while no
/// epoch runs, and a terminated one ends it; the occurrence it parked while
/// paused admits nothing afterwards.
#[tokio::test]
async fn a_paused_goal_of_a_terminated_agent_ends_on_its_next_settle() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    let revision = task_at(&fx, &task_scope())
        .await
        .wake_controller
        .as_ref()
        .expect("the controller exists")
        .lifecycle()
        .lifecycle_revision();
    let reply = fx
        .apply_task_command(AgentTaskEntityCommand::SuspendContinuousGoal {
            operation_id: AgentOperationId::new(
                AgentOperationKind::LifecycleSuspend,
                [TENANT, TASK, "suspend-1"],
            )
            .expect("the operation id derives"),
            expected_lifecycle_revision: revision,
            reason: Some("removing the agent".to_string()),
            provenance: Box::new(common::provenance(10)),
        })
        .await
        .expect("the suspend applies");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
    let paused = wake(5);
    let reply = fx
        .apply_task_command(admission(&paused))
        .await
        .expect("the wake applies");
    assert!(!admitted(&reply), "a paused goal admits nothing: {reply:?}");

    fx.terminate_agent().await;
    settle_root(&fx, 3).await;

    assert_eq!(
        root_end(&fx).await,
        (AgentTaskStatus::Cancelled, Some(terminated()))
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Retired, 0, 0),
        "the gate is retired and admitted nothing"
    );
    let (epoch, _) = epoch_scopes_for(paused.wake_id());
    assert!(
        stored_task(&fx, &epoch).await.is_none(),
        "the parked occurrence's epoch was never created"
    );
}

/// A goal whose contract is still `Proposed` admits no epoch either. Its
/// root ends the same way, and the goal record is decided
/// `root-task-cancelled`.
#[tokio::test]
async fn a_proposed_goal_of_a_terminated_agent_ends_on_its_next_settle() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(goal_spec(), false),
    ))
    .await
    .expect("the proposed goal creates");
    let goal_status = |task: &AgentTask| {
        task.goal_state
            .as_deref()
            .map(|goal| goal.status())
            .expect("the goal record exists")
    };
    assert_eq!(
        goal_status(&task_at(&fx, &task_scope()).await),
        rakka_agent::AgentGoalStatus::Proposed
    );

    fx.terminate_agent().await;
    settle_root(&fx, 3).await;

    assert_eq!(
        root_end(&fx).await,
        (AgentTaskStatus::Cancelled, Some(terminated()))
    );
    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(goal_status(&root), rakka_agent::AgentGoalStatus::Cancelled);
    assert_eq!(
        root.goal_state
            .as_deref()
            .and_then(|goal| goal.terminal())
            .map(|decision| decision.reason.code()),
        Some("root-task-cancelled")
    );
}

/// An `Active` goal that no trigger wakes, such as one whose triggers were
/// unregistered with the agent, ends on its next settle without a wake, and a
/// later wake admits nothing.
#[tokio::test]
async fn an_idle_goal_of_a_terminated_agent_ends_without_a_wake() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;
    settle_root(&fx, 3).await;

    assert_eq!(
        root_end(&fx).await,
        (AgentTaskStatus::Cancelled, Some(terminated()))
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Retired, 0, 0)
    );

    let late = wake(5);
    let reply = fx.apply_task_command(admission(&late)).await;
    assert!(
        !matches!(&reply, Ok(reply) if admitted(reply)),
        "an ended goal admits nothing: {reply:?}"
    );
    let (epoch, _) = epoch_scopes_for(late.wake_id());
    assert!(stored_task(&fx, &epoch).await.is_none());
}

/// What an idle root costs while its agent is active: one read of the epoch
/// agent per settle pass, and no write.
#[tokio::test]
async fn an_idle_goal_of_an_active_agent_reads_once_and_writes_nothing() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.agents.reset_loads();
    fx.tasks.reset_writes();

    settle_root(&fx, 1).await;

    assert_eq!(fx.agents.loads(), 1, "the idle root read its epoch agent");
    assert_eq!(fx.tasks.writes(), 0, "an active agent costs no write");
    let root = task_at(&fx, &task_scope()).await;
    assert!(root.cancellation.is_none(), "{:?}", root.cancellation);
}

/// An agent-owned root reads its own agent through #235's step. When its
/// epochs go to a different agent, the idle root reads that one too, and a
/// terminated epoch agent ends the root while its own agent stays active.
/// When its epochs go to its own agent, it reads that agent once.
#[tokio::test]
async fn an_agent_owned_root_reads_a_distinct_epoch_agent_when_idle() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    let worker = specialist_scope(SPECIALIST);
    fx.instantiate_agent_at(worker.clone()).await;
    fx.create_continuous_task_with_mode(continuous_goal_mode_with_epoch(
        wake_policy(),
        Some(AgentEpochSpec {
            definition: task_definition(),
            assignee: worker.agent().clone(),
            observation_scope: None,
        }),
    ))
    .await;
    fx.agents.reset_loads();
    settle_root(&fx, 1).await;
    assert_eq!(
        fx.agents.loads(),
        2,
        "the root's own agent and its distinct epoch agent"
    );

    fx.terminate_agent_at(worker).await;
    settle_root(&fx, 1).await;
    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(
        root.cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated()),
        "the terminated epoch agent ends the root"
    );

    let same = proposing_fixture();
    same.instantiate_agent().await;
    same.create_continuous_task_with_mode(continuous_goal_mode(wake_policy()))
        .await;
    same.agents.reset_loads();
    settle_root(&same, 1).await;
    assert_eq!(
        same.agents.loads(),
        1,
        "an epoch agent that is the root's own is read once"
    );
}

/// A failed read on the accept path leaves the root open, as a crash between
/// the result's commit and the read does. With nothing coalesced behind the
/// epoch, the root is idle then, so its next settle, with no wake, reads the
/// epoch agent and ends it: no second epoch. When the release promoted an
/// occurrence, the root is not idle
/// (`a_failed_read_after_a_promoting_release_waits_for_the_next_cancelled_result`).
#[tokio::test]
async fn a_failed_epoch_agent_read_then_an_idle_settle_ends_the_goal() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

    let first = wake(5);
    fx.apply_task_command(admission(&first))
        .await
        .expect("the first wake applies");
    let (epoch, _) = epoch_scopes_for(first.wake_id());
    assert_eq!(
        task_at(&fx, &epoch).await.status,
        AgentTaskStatus::Cancelled
    );

    let agents = FailingLoadStore::over(fx.agents.clone());
    agents.fail_loads(true);
    let mut entity = AgentTaskEntityStore::new(
        epoch.clone(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    );
    entity.recover(fx.now()).await.expect("the epoch recovers");
    entity
        .settle_side_effects(&router_over(&fx, agents), fx.now())
        .await
        .expect("the epoch settles");
    assert!(
        task_at(&fx, &task_scope()).await.cancellation.is_none(),
        "the failed read left the root open"
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 1, 1)
    );

    settle_root(&fx, 3).await;

    assert_eq!(
        root_end(&fx).await,
        (AgentTaskStatus::Cancelled, Some(terminated()))
    );
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Retired, 1, 1),
        "no second epoch"
    );
}

/// A failed read of the idle root's epoch agent skips the step for that
/// pass, with a warning that carries the code and no ids, and the pass
/// completes. The next pass reads again.
#[tokio::test]
async fn a_failed_idle_root_read_skips_the_step_with_a_warning() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

    let logs = CapturingSubscriber::install_global();
    let agents = FailingLoadStore::over(fx.agents.clone());
    agents.fail_loads(true);
    let mut root = task_entity_over(&fx, &task_scope(), agents);
    root.recover(fx.now()).await.expect("the root recovers");
    root.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("a failed read does not fail the settle pass");
    assert_skip_warnings_carry_no_ids(&logs, IDLE_ROOT_SKIP);
    let stored = task_at(&fx, &task_scope()).await;
    assert!(
        stored.cancellation.is_none(),
        "an unread agent cancels nothing"
    );

    settle_root(&fx, 1).await;
    let stored = task_at(&fx, &task_scope()).await;
    assert_eq!(
        stored
            .cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated())
    );
}

/// The idle root's cancel is a request the settle pass makes, and no such
/// request is counted on `rakka.agent.goal.lifecycle` (the issue #198 rule).
#[tokio::test]
async fn an_idle_roots_retirement_is_not_counted() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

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
    root.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the root settles");

    let stored = task_at(&fx, &task_scope()).await;
    assert_eq!(
        stored
            .cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(terminated()),
        "the step cancelled the root"
    );
    assert_eq!(
        root_controller(&fx).await.0,
        AgentGoalLifecycleStatus::Retired
    );
    assert_eq!(
        lifecycle_transitions(&metrics),
        Vec::<String>::new(),
        "a settle-pass request counts no lifecycle change"
    );
}

/// A goal deadline that passes in the same pass as the terminate is decided
/// first: the idle root's step comes after the requested-cancellation step,
/// so the root ends under the deadline's reason.
#[tokio::test]
async fn an_idle_root_whose_deadline_passed_keeps_its_reason() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.deadline = Some(rakka_agent_workflow::AgentTimestampMillis::new(5_000));
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal creates");

    fx.clock.store(6_000, Ordering::SeqCst);
    fx.terminate_agent().await;
    settle_root(&fx, 1).await;

    let root = task_at(&fx, &task_scope()).await;
    assert_eq!(
        root.cancellation
            .as_ref()
            .map(|marker| marker.reason.clone()),
        Some(AgentTaskTerminalReason::CancellationRequested {
            reason: "goal-deadline-expired".to_string(),
        }),
        "the deadline's decision is marked before the epoch agent is read"
    );
}

/// A human-owned control root may carry an assignee. The settle pass's
/// terminated-agent step reads no agent for a task that is not agent-owned,
/// so the idle root's step reads its epoch agent even when that agent is the
/// assignee, and a terminated one ends the root.
#[tokio::test]
async fn a_control_root_whose_assignee_is_its_epoch_agent_ends() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    let mut command =
        common::continuous_control_creation_command(continuous_goal_mode(wake_policy()));
    if let AgentTaskEntityCommand::Create { creation, .. } = &mut command {
        creation.assignee = Some(common::agent_id());
    }
    let reply = fx
        .apply_task_command(command)
        .await
        .expect("the control root creates");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
    assert_eq!(
        task_at(&fx, &task_scope()).await.assignee,
        Some(common::agent_id()),
        "the root carries its epoch agent as its assignee"
    );

    fx.terminate_agent().await;
    settle_root(&fx, 3).await;

    assert_eq!(
        root_end(&fx).await,
        (AgentTaskStatus::Cancelled, Some(terminated()))
    );
}

/// A goal decided by its criteria retires the gate. No epoch can be admitted
/// again, so the epoch agent's terminate does not cancel the root. This root
/// is human-owned, so a person can still submit its result, and that is why
/// it is left open: a decided goal ends an agent-owned root with nothing out
/// on its ledger (issue #273).
#[tokio::test]
async fn a_decided_goal_is_left_to_its_coordinator() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the goal creates");
    let reply = fx
        .apply_task_command(AgentTaskEntityCommand::RecordGoalDecision {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Command,
                [TENANT, TASK, "satisfy"],
            )
            .expect("the operation id derives"),
            decision: Box::new(rakka_agent::AgentGoalDecision {
                reason: rakka_agent::AgentGoalTerminalReason::CriteriaSatisfied,
                evaluation: Some(Box::new(common::goal_evaluation())),
                provenance: Some(Box::new(common::provenance(30))),
                expected_status_revision: rakka_agent::AgentRevisionNumber::INITIAL,
            }),
        })
        .await
        .expect("the decision applies");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
    assert_eq!(
        root_controller(&fx).await.0,
        AgentGoalLifecycleStatus::Retired,
        "the decision retired the gate"
    );

    fx.terminate_agent().await;
    fx.agents.reset_loads();
    settle_root(&fx, 3).await;

    let root = task_at(&fx, &task_scope()).await;
    assert!(root.cancellation.is_none(), "{:?}", root.cancellation);
    assert!(!root.status.is_terminal(), "{:?}", root.status);
    assert_eq!(
        root.goal_state.as_deref().map(|goal| goal.status()),
        Some(rakka_agent::AgentGoalStatus::Satisfied)
    );
    assert_eq!(fx.agents.loads(), 0, "a closed gate reads no epoch agent");
}

/// A failed read on accepting a cancelled result leaves the root open. When
/// that result's own release promoted an occurrence coalesced behind its
/// epoch, the root is not idle: the promoted epoch runs, so the next settle
/// reads nothing, and that epoch's cancelled result is what ends the root.
#[tokio::test]
async fn a_failed_read_after_a_promoting_release_waits_for_the_next_cancelled_result() {
    let fx = proposing_fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    fx.terminate_agent().await;

    let first = wake(5);
    let reply = fx
        .apply_task_command(admission(&first))
        .await
        .expect("the first wake applies");
    assert!(admitted(&reply), "{reply:?}");
    let second = wake(65_000);
    let reply = fx
        .apply_task_command(admission(&second))
        .await
        .expect("the second wake applies");
    assert!(!admitted(&reply), "the second wake coalesces: {reply:?}");

    // The first epoch's cancelled result reaches the root through a store
    // that fails, after its release promoted the coalesced occurrence.
    let (epoch, _) = epoch_scopes_for(first.wake_id());
    let agents = FailingLoadStore::over(fx.agents.clone());
    agents.fail_loads(true);
    let mut entity = AgentTaskEntityStore::new(
        epoch.clone(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    );
    entity.recover(fx.now()).await.expect("the epoch recovers");
    entity
        .settle_side_effects(&router_over(&fx, agents), fx.now())
        .await
        .expect("the epoch settles");
    assert!(task_at(&fx, &task_scope()).await.cancellation.is_none());
    assert_eq!(
        root_controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 2, 1),
        "the release promoted the coalesced occurrence"
    );

    fx.agents.reset_loads();
    let mut root = AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone());
    root.recover(fx.now()).await.expect("the root recovers");
    let reads_before = fx.agents.loads();
    root.settle_side_effects(&AgentExchangeRouter::new(), fx.now())
        .await
        .expect("the root settles");
    assert_eq!(
        fx.agents.loads() - reads_before,
        0,
        "with the promoted epoch running, the root's settle reads nothing"
    );
    assert!(task_at(&fx, &task_scope()).await.cancellation.is_none());
}
