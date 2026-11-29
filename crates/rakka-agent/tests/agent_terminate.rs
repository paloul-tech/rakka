//! Terminating an agent ends its work (issue #231): a task whose agent is
//! terminated cancels itself on its settle pass, and the existing run-cancel
//! winds its run down.
//!
//! The task reads its agent's lifecycle from durable state on every settle
//! pass, the way an unclaimed task observes its own expiry, and requests its
//! own cancellation with the reason `agent-terminated`. The request rides
//! the cancellation machinery whole: the run is cancelled, approvals close,
//! a reconciliation stays for a person, delegated children are chased, and
//! the task ends `Cancelled` once its escrow closes. A suspended agent
//! changes nothing, a pending handoff is left to its own decision, and a
//! failed read of the agent skips the step rather than failing the pass.
//!
//! A task that awaits assignment is cancelled by its assignment decision
//! instead, which reads the same agent, so a pass reads it once. A creation
//! for a terminated agent is refused, and commits nothing.

mod common;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use common::{
    agent_id, agent_scope, committed_children, create_fan_out_task, create_real_child,
    fan_out_fixture, goal_spec, goal_spec_draft, goal_spec_with_handoff,
    goal_task_creation_command, handoff_config, handoff_target_id, handoff_target_run_scope,
    handoff_target_scope, handoff_tool_id, run_scope, task_definition, task_scope, tenant,
    terminate_agent_in, AgentStore, ApplyingHandoffExecutor, FailingLoadStore, Fixture,
    SkillNamedExecutor, AGENT, HANDOFF_SKILL, SKILL, SKILL_2, TASK, TENANT,
};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    AgentA2aHandoffFinding, AgentA2aHandoffSendExecutor, AgentAssignmentStatus, AgentCheckpoint,
    AgentCheckpointDecision, AgentCheckpointKind, AgentCheckpointStatus,
    AgentDependencyFailurePolicy, AgentDispatchFuture, AgentEffectPolicies, AgentEffectResolution,
    AgentEffectSpec, AgentEntityCommand, AgentEntityStore, AgentHandoffRecord, AgentModelTurn,
    AgentOperationId, AgentOperationKind, AgentReconciliationDecision, AgentRunEffect,
    AgentRunEffectOutcome, AgentRunEntityCommand, AgentRunScope, AgentRunStatus,
    AgentRunTerminalReason, AgentTaskContent, AgentTaskCreation, AgentTaskDependencyDeclaration,
    AgentTaskEntityCommand, AgentTaskEntityReply, AgentTaskEntityStore, AgentTaskError,
    AgentTaskHandoffStatus, AgentTaskHistoryCursor, AgentTaskHistoryKind, AgentTaskId,
    AgentTaskOwnership, AgentTaskScope, AgentTaskStatus, AgentTaskTerminalReason, AgentToolCallId,
    AgentToolCallRequest, AgentToolId, InMemoryAgentRunEffectSink,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentEphemeralCredential, HumanCheckpointId, PrincipalRef};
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

#[tokio::test]
async fn a_failed_agent_read_skips_the_step_and_the_pass_completes() {
    let fx = proposing_fixture();
    in_progress_world(&fx).await;
    fx.terminate_agent().await;

    // The task still owes history, which only a later step of the pass
    // flushes: that flush is the proof the pass ran on past the skip.
    let pending = {
        let state =
            rakka_agent::load_agent_task_state(&fx.tasks, &task_scope(), &Default::default())
                .await
                .expect("the state loads")
                .expect("the task exists");
        state.pending_history().len()
    };
    assert!(pending > 0, "the world owes history for the pass to flush");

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
    assert_eq!(
        progress.history_flushed, pending,
        "the pass's later steps still ran"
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
        "a failed run leaves its task open"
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
    let fx = proposing_fixture();
    refused_while_suspended(&fx).await;

    fx.agents.reset_loads();
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert_eq!(fx.agents.loads(), 1, "the pass read the agent once");
}
