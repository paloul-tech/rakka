//! A run that ends out of budget, or whose result was rejected for good,
//! cancels the children it leaves behind (issue #337).
//!
//! A run ended `BudgetExhausted` used to end alone. The tasks it had
//! delegated and the workflows it had started worked on under limits of
//! their own, for a coordinator that would never read them. Such a run now
//! owes each of them a cancel, as a cancelled run does
//! ([specification 8.7](../../docs/plans/rakka-agent/spec.md)).
//!
//! The run's end waits for no child. A delegated child's cancel is an
//! exchange the run's journal owes, so the write that decides the end holds
//! it and any later pass sends it. A workflow's cancel is a call of the
//! run's own, and an end waits for those (issue #123): the run ends once the
//! cancel is answered, which is not when the workflow stops.
//!
//! Every entity is rebuilt from its store on every call, so each step below
//! is already a restart. The delegated children are real: the send executor
//! creates each one's task, whose assignment starts its run, and the run
//! has a model call out when its coordinator ends.

mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use rakka_agent::testkit::{
    sweep_crash_points, CrashPoint, DeterministicModelAdapter, ScriptedDispatcher,
};
use rakka_agent::{
    child_workflow_run_id, load_agent_run_state, load_agent_task_state, run_id_for_assignment,
    AgentA2aSendExecutor, AgentA2aSendFinding, AgentAssignmentGeneration, AgentBudgetCeilings,
    AgentBudgetDimension, AgentCheckpointDecision, AgentCheckpointKind, AgentDelegationCell,
    AgentDelegationRecord, AgentDispatchFuture, AgentExchangeRouter, AgentExchangeState as _,
    AgentFanInPolicy, AgentLoopPhase, AgentModelTurn, AgentOperationId, AgentOperationKind,
    AgentReconciliationDecision, AgentRunEffect, AgentRunEffectKind, AgentRunEffectOutcome,
    AgentRunEffectStatus, AgentRunEntityCommand, AgentRunEntityReply, AgentRunScope, AgentRunState,
    AgentRunStatus, AgentRunTerminalReason, AgentRunWorkflowConfig, AgentSchemaPolicy, AgentScope,
    AgentTaskContent, AgentTaskCreation, AgentTaskDefinition, AgentTaskDelegationProvenance,
    AgentTaskEntityCommand, AgentTaskEntityStore, AgentTaskHistoryCursor, AgentTaskHistoryKind,
    AgentTaskHistoryStore, AgentTaskLimits, AgentTaskScope, AgentTaskState, AgentTaskStatus,
    AgentTaskTerminalReason, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    AgentWorkflowCancelDisposition, AgentWorkflowCancelExecutor, AgentWorkflowCancelFinding,
    AgentWorkflowInvocationCell, AgentWorkflowInvocationId, AgentWorkflowInvocationRecord,
    AgentWorkflowStartExecutor, AgentWorkflowStartFinding, AgentWorkflowTerminalStatus,
    InMemoryAgentTaskHistoryStore, TenantId, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{
    AgentEphemeralCredential, AgentTelemetryContext, AgentTimestampMillis, PrincipalRef,
};
use serde_json::json;

use common::*;

/// The coordinator's elapsed limit: far past anything a test does before it
/// moves the clock itself.
const LIMIT_MS: u64 = 10_000_000;

/// The reason a child is cancelled under: the code of its coordinator's end.
const REASON: &str = "budget-exhausted";

// ---------------------------------------------------------------------------
// The world
// ---------------------------------------------------------------------------

/// A send executor that creates the child it is asked for: its task, under
/// the provenance the delegation recorded, assigned to the agent the skill
/// resolved to. The assignment starts the child's run.
struct ChildMaker {
    tasks: TaskStore,
    agents: AgentStore,
    history: InMemoryAgentTaskHistoryStore,
    router: AgentExchangeRouter,
    clock: Arc<AtomicU64>,
    seen: Mutex<Vec<AgentDelegationRecord>>,
}

impl ChildMaker {
    fn over(fx: &Fixture) -> Arc<Self> {
        Arc::new(Self {
            tasks: fx.tasks.clone(),
            agents: fx.agents.clone(),
            history: fx.history.clone(),
            router: fx.router.clone(),
            clock: fx.clock.clone(),
            seen: Mutex::new(Vec::new()),
        })
    }

    fn sends(&self) -> usize {
        self.seen.lock().expect("the log is not poisoned").len()
    }

    fn now(&self) -> AgentTimestampMillis {
        AgentTimestampMillis::new(self.clock.fetch_add(1, Ordering::SeqCst))
    }

    async fn create(&self, record: &AgentDelegationRecord) {
        let child = child_task_for(record.requested_skill.as_str());
        let scope = AgentTaskScope::new(record.parent_run.tenant().clone(), child.clone())
            .expect("the child's scope is valid");
        let mut task = AgentTaskEntityStore::new(
            scope,
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        );
        task.recover(self.now()).await.expect("the child recovers");
        task.apply(
            AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, child.as_str(), "1"],
                )
                .expect("the operation id derives"),
                creation: Box::new(AgentTaskCreation {
                    definition: unbounded_task_definition(),
                    input: AgentTaskContent::inline(json!({ "text": "hello" }))
                        .expect("the input is inline-bounded"),
                    assignee: Some(record.resolved.agent.clone()),
                    team: None,
                    goal: None,
                    goal_mode: Default::default(),
                    goal_spec: None,
                    parent: Some(record.parent_task.clone()),
                    dependencies: Vec::new(),
                    escrow: None,
                    wake: None,
                    delegation: Some(Box::new(AgentTaskDelegationProvenance {
                        delegation: record.delegation.clone(),
                        parent_task: record.parent_task.clone(),
                        parent_run: record.parent_run.clone(),
                        lineage: record.lineage.clone(),
                        ancestors: record.ancestors.clone(),
                        depth: record.depth,
                        requested_skill: record.requested_skill.clone(),
                        capability_scopes: Default::default(),
                        credential_bindings: Vec::new(),
                        result_schema: None,
                        budget: record.budget,
                        deadline: record.deadline,
                        environments: Default::default(),
                        knowledge_spaces: Default::default(),
                        read_capabilities: Default::default(),
                    })),
                    telemetry: Default::default(),
                }),
            },
            &self.router,
            self.now(),
        )
        .await
        .expect("the child creates");
    }
}

impl AgentA2aSendExecutor for ChildMaker {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        delegation: &'a AgentDelegationRecord,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aSendFinding> {
        Box::pin(async move {
            self.seen
                .lock()
                .expect("the log is not poisoned")
                .push(delegation.clone());
            Box::pin(self.create(delegation)).await;
            Ok(AgentA2aSendFinding::Sent {
                child_task: child_task_for(delegation.requested_skill.as_str()),
                child_run: None,
                peer_status: "submitted".to_string(),
            })
        })
    }
}

/// The compiled workflows' side: it starts every run it is asked for, and
/// keeps the invocation and the reason of each cancel that reaches it.
#[derive(Default)]
struct Workflows {
    cancels: Mutex<Vec<(String, String)>>,
}

impl Workflows {
    fn cancels(&self) -> Vec<(String, String)> {
        self.cancels
            .lock()
            .expect("the log is not poisoned")
            .clone()
    }
}

impl AgentWorkflowStartExecutor for Workflows {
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

impl AgentWorkflowCancelExecutor for Workflows {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        invocation: &'a AgentWorkflowInvocationRecord,
        reason: &'a str,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentWorkflowCancelFinding> {
        self.cancels.lock().expect("the log is not poisoned").push((
            invocation.invocation.as_str().to_string(),
            reason.to_string(),
        ));
        Box::pin(async { Ok(AgentWorkflowCancelFinding::Requested) })
    }
}

/// What a coordinator's workflows can do about a cancel.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cancels {
    /// The descriptor supports it, and an executor delivers it.
    Delivered,
    /// The descriptor supports it, and no executor is wired.
    Unwired,
    /// The descriptor does not support it.
    Unsupported,
}

struct World {
    fx: Fixture,
    children: Arc<ChildMaker>,
    workflows: Arc<Workflows>,
}

fn tool_call_as(id: &str, tool: &str, arguments: serde_json::Value) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(id).expect("the call id is valid"),
        AgentToolId::new(tool).expect("the tool id is valid"),
        arguments,
    )
    .expect("the tool call is bounded")
}

fn delegate(skill: &str) -> AgentToolCallRequest {
    tool_call_as(
        &format!("delegate-{skill}"),
        DELEGATION_TOOL,
        json!({ "skill": skill, "input": { "text": "hello" } }),
    )
}

fn start_workflow(id: &str) -> AgentToolCallRequest {
    tool_call_as(id, WORKFLOW_TOOL, json!({ "order": "o-1" }))
}

fn await_them() -> AgentToolCallRequest {
    tool_call_as("await-1", FAN_IN_TOOL, json!({}))
}

fn turn_of(calls: Vec<AgentToolCallRequest>) -> AgentModelTurn {
    calls.into_iter().fold(
        AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text("Handing work out."),
        AgentModelTurn::with_tool_call,
    )
}

/// The definition of a coordinator with an elapsed limit alone.
fn out_of_time() -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_wall_clock_millis: Some(LIMIT_MS),
        ..AgentBudgetCeilings::unbounded()
    })
}

/// A coordinator under `definition` whose first turn makes `calls` and whose
/// second proposes. The specialist agents exist. Nothing has run yet but the
/// task's own creation.
async fn coordinator(
    calls: Vec<AgentToolCallRequest>,
    definition: AgentTaskDefinition,
    cancels: Cancels,
) -> World {
    Box::pin(coordinator_scripted(
        None,
        proposing_turn(),
        calls,
        definition,
        cancels,
    ))
    .await
}

/// [`coordinator`], with `last` for its second turn and `policy` for the
/// fan-in of the children it waits on.
async fn coordinator_scripted(
    policy: Option<AgentFanInPolicy>,
    last: AgentModelTurn,
    calls: Vec<AgentToolCallRequest>,
    definition: AgentTaskDefinition,
    cancels: Cancels,
) -> World {
    let workflows = Arc::new(Workflows::default());
    let mut descriptor = workflow_tool_descriptor();
    if cancels != Cancels::Unsupported {
        descriptor = descriptor.with_cancellation_support();
    }
    let mut dispatcher = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, turn_of(calls))
            .with_turn_for(2, last),
    )
    .with_workflow_start_executor(workflows.clone());
    if cancels == Cancels::Delivered {
        dispatcher = dispatcher.with_workflow_cancel_executor(workflows.clone());
    }
    let fx = Fixture::new(dispatcher)
        .with_delegation(delegation_config_with_fan_in())
        .with_workflow_tools(
            AgentRunWorkflowConfig::new()
                .with_descriptor(descriptor)
                .expect("the workflow configuration accepts the descriptor"),
        );
    let children = ChildMaker::over(&fx);
    // The dispatcher's executor slots are shared between its clones.
    let _ = fx
        .dispatcher
        .clone()
        .with_a2a_send_executor(children.clone());
    Box::pin(fx.instantiate_agent()).await;
    for specialist in [SPECIALIST, SPECIALIST_2] {
        Box::pin(fx.instantiate_agent_at(agent_named(specialist))).await;
    }
    Box::pin(fx.apply_task_command(goal_task_creation_command(
        definition,
        goal_spec_draft(goal_spec_with_workflow(policy), true),
    )))
    .await
    .expect("the goal task creates");
    World {
        fx,
        children,
        workflows,
    }
}

/// [`coordinator`], driven until it rests on the children its first turn
/// handed out.
async fn waiting(
    calls: Vec<AgentToolCallRequest>,
    definition: AgentTaskDefinition,
    cancels: Cancels,
) -> World {
    let world = Box::pin(coordinator(calls, definition, cancels)).await;
    Box::pin(world.fx.pump()).await.expect("the run parks");
    let state = run_state(&world.fx, &run_scope()).await;
    let loop_state = state.loop_state().expect("the loop is started");
    assert_eq!(loop_state.phase(), AgentLoopPhase::AwaitingChildren);
    assert!(loop_state.awaits_fan_in(), "the group is unresolved");
    world
}

fn agent_named(name: &str) -> AgentScope {
    AgentScope::new(
        TenantId::new(TENANT),
        rakka_agent::AgentId::new(name).expect("the agent id is valid"),
    )
    .expect("the agent scope is valid")
}

fn child_scope(skill: &str) -> AgentTaskScope {
    AgentTaskScope::new(TenantId::new(TENANT), child_task_for(skill))
        .expect("the child's scope is valid")
}

/// The run the child task's first assignment created.
fn child_run(skill: &str) -> AgentRunScope {
    let agent = if skill == SKILL {
        SPECIALIST
    } else {
        SPECIALIST_2
    };
    AgentRunScope::new(
        TenantId::new(TENANT),
        rakka_agent::AgentId::new(agent).expect("the agent id is valid"),
        run_id_for_assignment(&child_task_for(skill), AgentAssignmentGeneration::new(1))
            .expect("the run id derives"),
    )
    .expect("the run scope is valid")
}

async fn run_state(fx: &Fixture, scope: &AgentRunScope) -> AgentRunState {
    load_agent_run_state(&fx.runs, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the run loads")
        .expect("the run exists")
}

async fn task_state(fx: &Fixture, scope: &AgentTaskScope) -> AgentTaskState {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the task loads")
        .expect("the task exists")
}

/// The coordinator's cell for the child `skill` created.
async fn cell_of(fx: &Fixture, skill: &str) -> AgentDelegationCell {
    run_state(fx, &run_scope())
        .await
        .loop_state()
        .expect("the loop is started")
        .delegations()
        .values()
        .find(|cell| cell.record.requested_skill.as_str() == skill)
        .map(|cell| (**cell).clone())
        .expect("the delegation is held")
}

/// The coordinator's workflow cells.
async fn workflow_cells(fx: &Fixture) -> Vec<AgentWorkflowInvocationCell> {
    run_state(fx, &run_scope())
        .await
        .loop_state()
        .expect("the loop is started")
        .workflow_invocations()
        .values()
        .map(|cell| (**cell).clone())
        .collect()
}

/// The coordinator's one call of `kind`.
async fn call_of(fx: &Fixture, kind: AgentRunEffectKind) -> AgentRunEffect {
    let held: Vec<AgentRunEffect> = run_state(fx, &run_scope())
        .await
        .loop_state()
        .expect("the loop is started")
        .effects()
        .iter()
        .filter(|effect| effect.kind() == kind)
        .cloned()
        .collect();
    assert_eq!(held.len(), 1, "one {kind:?} is held");
    held.into_iter().next().expect("one")
}

async fn apply(fx: &Fixture, command: AgentRunEntityCommand) -> AgentRunEntityReply {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .expect("the command is taken")
}

fn result_of(effect: &AgentRunEffect, outcome: AgentRunEffectOutcome) -> AgentRunEntityCommand {
    AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect
            .result_operation_id(&run_scope())
            .expect("the operation id derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: effect.attempts.saturating_add(1),
        fence: 0,
        outcome: Box::new(outcome),
    }
}

/// Answers the coordinator's one call of `kind`, and no other.
async fn answer(fx: &Fixture, kind: AgentRunEffectKind) {
    let effect = call_of(fx, kind).await;
    let outcome = Box::pin(fx.dispatcher.answer(&effect)).await;
    apply(fx, result_of(&effect, outcome)).await;
}

/// The command a host fires a run's timers with, under `key`.
fn timers(key: &str) -> AgentRunEntityCommand {
    AgentRunEntityCommand::FireCheckpointTimers {
        operation_id: decision(key),
    }
}

fn decision(key: &str) -> AgentOperationId {
    AgentOperationId::for_agent(
        AgentOperationKind::CheckpointResolution,
        &agent_scope(),
        key,
    )
    .expect("the decision key derives")
}

/// Moves the clock to the coordinator's deadline, or leaves it where it is
/// when it is already past.
async fn reach_the_deadline(fx: &Fixture) {
    let deadline = run_state(fx, &run_scope())
        .await
        .loop_state()
        .expect("the loop is started")
        .budget()
        .deadline()
        .expect("the run has a deadline")
        .as_millis();
    fx.clock.fetch_max(deadline, Ordering::SeqCst);
}

/// Fires the coordinator's timers at its deadline, as the host does.
async fn run_out_of_time(fx: &Fixture) {
    reach_the_deadline(fx).await;
    let reply = apply(fx, timers("out-of-time")).await;
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "the fire acts: {reply:?}"
    );
}

/// Settles every task and run of the tree, and answers the calls their runs
/// have out, until nothing moves. This is a recovery sweep over all of them:
/// it delivers no command. A child's model is at work until its run is asked
/// to stop, and only then answers. It answers whether the tree came to rest.
/// A failure is tolerated, because a crashed owner is supposed to fail here.
async fn sweep(fx: &Fixture, skills: &[&str]) -> bool {
    let tasks: Vec<AgentTaskScope> = std::iter::once(task_scope())
        .chain(skills.iter().map(|skill| child_scope(skill)))
        .collect();
    let runs: Vec<AgentRunScope> = std::iter::once(run_scope())
        .chain(skills.iter().map(|skill| child_run(skill)))
        .collect();
    for _round in 0..12 {
        let mut at_rest = true;
        for scope in &tasks {
            let quiet = Box::pin(fx.settle_task_at(scope))
                .await
                .is_ok_and(|progress| progress.outstanding == 0 && progress.settled == 0);
            at_rest &= quiet;
        }
        for scope in &runs {
            at_rest &= Box::pin(settle_run(fx, scope)).await.unwrap_or(false);
        }
        if at_rest {
            return true;
        }
    }
    false
}

/// One pass over one run, and an answer to each call it has out, unless it is
/// a child at work. Answers whether nothing moved.
async fn settle_run(fx: &Fixture, scope: &AgentRunScope) -> Result<bool, String> {
    let mut run = fx.run_at(scope);
    run.recover(fx.now())
        .await
        .map_err(|error| error.to_string())?;
    let progress = Box::pin(run.settle_side_effects(&fx.router, fx.now()))
        .await
        .map_err(|error| error.to_string())?;
    let status = run.state().map_err(|error| error.to_string())?.status();
    let answered = if *scope == run_scope() || status == Some(AgentRunStatus::Cancelling) {
        Box::pin(fx.dispatcher.drive(&mut run, &fx.router, fx.now()))
            .await
            .map_err(|error| error.to_string())?
    } else {
        0
    };
    Ok(answered == 0
        && progress.transitions == 0
        && progress.effects_dispatched == 0
        && progress.settled == 0
        && progress.failed == 0
        && progress.outstanding == 0)
}

/// Asserts the coordinator ended out of budget on `dimension`: failed, with
/// that reason and no other.
async fn assert_ended_out_of(fx: &Fixture, dimension: AgentBudgetDimension, context: &str) {
    let state = run_state(fx, &run_scope()).await;
    let run = state.run().expect("the run accepted");
    assert_eq!(run.status, AgentRunStatus::Failed, "{context}: it ended");
    assert_out_of(run.terminal_reason.as_ref(), dimension, context);
}

fn assert_out_of(
    reason: Option<&AgentRunTerminalReason>,
    dimension: AgentBudgetDimension,
    context: &str,
) {
    match reason {
        Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => {
            assert_eq!(exhaustion.dimension, dimension, "{context}");
        }
        other => panic!("{context}: the reason is the spent budget, not {other:?}"),
    }
}

/// Asserts the child of `skill` is working: its task is open, and its run
/// has a model call out.
async fn assert_working(fx: &Fixture, skill: &str) {
    let task = task_state(fx, &child_scope(skill)).await;
    assert_eq!(task.status(), Some(AgentTaskStatus::InProgress), "{skill}");
    assert!(
        task.task()
            .expect("the child exists")
            .cancellation
            .is_none(),
        "{skill}: nobody asked it to stop"
    );
    assert_eq!(
        run_state(fx, &child_run(skill)).await.status(),
        Some(AgentRunStatus::WaitingForEffect),
        "{skill}: its run waits for its model call"
    );
}

/// How many requests to stop the child of `skill` recorded, as its published
/// history counts them. A cancel is delivered until its answer is kept, so a
/// crash can deliver one twice, and the child records the first alone.
async fn requests_to_stop(fx: &Fixture, skill: &str) -> usize {
    let scope = child_scope(skill);
    let mut requests = 0;
    let mut cursor = Some(AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = fx
            .history
            .read(&scope, position)
            .await
            .expect("the history reads");
        requests += page
            .entries
            .iter()
            .filter(|entry| entry.kind == AgentTaskHistoryKind::CancellationRequested)
            .count();
        cursor = page.next;
    }
    requests
}

/// Asserts the child of `skill` ended cancelled, task and run, because its
/// coordinator's budget was spent, and that it recorded one request to stop.
async fn assert_stopped(fx: &Fixture, skill: &str, context: &str) {
    assert_stopped_for(fx, skill, REASON, context).await;
}

/// [`assert_stopped`], for a coordinator that ended for `expected`.
async fn assert_stopped_for(fx: &Fixture, skill: &str, expected: &str, context: &str) {
    let task = task_state(fx, &child_scope(skill)).await;
    let task = task.task().expect("the child exists");
    assert_eq!(
        task.status,
        AgentTaskStatus::Cancelled,
        "{context}: {skill}"
    );
    match &task.terminal_reason {
        Some(AgentTaskTerminalReason::CancellationRequested { reason }) => {
            assert_eq!(reason, expected, "{context}: {skill}");
        }
        other => panic!("{context}: {skill} was cancelled, not {other:?}"),
    }
    assert_eq!(
        run_state(fx, &child_run(skill)).await.status(),
        Some(AgentRunStatus::Cancelled),
        "{context}: {skill}'s run"
    );
    assert_eq!(
        requests_to_stop(fx, skill).await,
        1,
        "{context}: {skill} recorded one request"
    );
}

// ---------------------------------------------------------------------------
// Delegated children
// ---------------------------------------------------------------------------

/// Proof 1. A coordinator waits on two running children past its elapsed
/// limit, and the fire ends it. It ends there and then, out of time, and
/// waits for neither child. Both end cancelled, and it takes the report of
/// each after its own end.
#[tokio::test]
async fn a_coordinator_out_of_time_cancels_the_children_it_waits_on() {
    let World { fx, children, .. } = Box::pin(waiting(
        vec![delegate(SKILL), delegate(SKILL_2), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    assert_eq!(children.sends(), 2);
    for skill in [SKILL, SKILL_2] {
        assert_working(&fx, skill).await;
    }

    run_out_of_time(&fx).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the fire").await;
    for skill in [SKILL, SKILL_2] {
        let child = task_state(&fx, &child_scope(skill)).await;
        assert!(
            child
                .task()
                .expect("the child exists")
                .cancellation
                .is_some(),
            "{skill}: it was asked to stop"
        );
        assert_eq!(
            child.status(),
            Some(AgentTaskStatus::InProgress),
            "{skill}: it has not stopped, and the coordinator did not wait for it"
        );
    }

    assert!(Box::pin(sweep(&fx, &[SKILL, SKILL_2])).await, "at rest");
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at rest").await;
    for skill in [SKILL, SKILL_2] {
        assert_stopped(&fx, skill, "at rest").await;
        let cell = cell_of(&fx, skill).await;
        assert!(
            matches!(
                cell.cancel,
                Some(rakka_agent::AgentDelegationCancelOutcome::Accepted { .. })
            ),
            "{skill}: the cancel was taken: {:?}",
            cell.cancel
        );
        assert_eq!(
            cell.result.map(|result| result.status),
            Some(AgentTaskStatus::Cancelled),
            "{skill}: its report reached the ended run"
        );
    }
    assert_eq!(
        fx.task_snapshot().await.status,
        AgentTaskStatus::Failed,
        "the coordinator's own task failed with its run"
    );
    assert_eq!(children.sends(), 2, "no send was repeated");
}

/// Proof 2. A coordinator delegates and starts a workflow, waits for
/// neither, and its next turn has no model call left to make. Its task has
/// none to grant, so it ends out of model calls, and both are cancelled.
#[tokio::test]
async fn a_coordinator_out_of_model_calls_cancels_the_children_still_out() {
    let definition = task_definition().with_budgets(AgentBudgetCeilings {
        max_model_calls: Some(1),
        ..AgentBudgetCeilings::unbounded()
    });
    let World { fx, workflows, .. } = Box::pin(coordinator(
        vec![delegate(SKILL), start_workflow("invoke-1")],
        definition,
        Cancels::Delivered,
    ))
    .await;
    Box::pin(fx.pump()).await.expect("the run ends");
    assert_ended_out_of(&fx, AgentBudgetDimension::ModelCalls, "after turn one").await;

    assert!(Box::pin(sweep(&fx, &[SKILL])).await, "at rest");
    assert_ended_out_of(&fx, AgentBudgetDimension::ModelCalls, "at rest").await;
    assert_stopped(&fx, SKILL, "at rest").await;
    assert_eq!(workflows.cancels().len(), 1, "the workflow was asked once");
}

/// Proof 4. The coordinator's child is itself a coordinator, with a child of
/// its own. The cancel reaches the child, which cancels its own, and both
/// end.
#[tokio::test]
async fn the_cancel_reaches_a_childs_own_child() {
    let World { fx, children, .. } = Box::pin(waiting(
        vec![delegate(SKILL), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    // The child's model, which delegates in its first turn as its parent did.
    let child_model = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new()
            .with_turn_for(1, turn_of(vec![delegate(SKILL_2), await_them()])),
    )
    .with_a2a_send_executor(children.clone());
    for _call in ["its model call", "its send"] {
        let mut child = fx.run_at(&child_run(SKILL));
        child.recover(fx.now()).await.expect("the child recovers");
        let answered = Box::pin(child_model.drive(&mut child, &fx.router, fx.now()))
            .await
            .expect("the child's call is answered");
        assert_eq!(answered, 1);
    }
    assert!(
        run_state(&fx, &child_run(SKILL))
            .await
            .loop_state()
            .expect("the loop is started")
            .awaits_fan_in(),
        "the child waits on its own child"
    );
    assert_working(&fx, SKILL_2).await;

    run_out_of_time(&fx).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the fire").await;
    assert!(Box::pin(sweep(&fx, &[SKILL, SKILL_2])).await, "at rest");
    for skill in [SKILL, SKILL_2] {
        assert_stopped(&fx, skill, "at rest").await;
    }
}

/// The children are told when the end is decided, not when the run ends. A
/// coordinator past its limit still holds a tool call it sent, so it waits
/// for that call. Its child is stopping by then.
#[tokio::test]
async fn a_coordinator_whose_end_waits_for_a_call_has_already_told_its_child() {
    let World { fx, .. } = Box::pin(coordinator(
        vec![delegate(SKILL), tool_call_as("look", "lookup", json!({}))],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    answer(&fx, AgentRunEffectKind::ModelCall).await;
    answer(&fx, AgentRunEffectKind::A2aSendCall).await;
    assert_working(&fx, SKILL).await;

    run_out_of_time(&fx).await;
    let state = run_state(&fx, &run_scope()).await;
    let run = state.run().expect("the run accepted");
    assert_eq!(
        run.status,
        AgentRunStatus::Cancelling,
        "it waits for its look-up"
    );
    assert_out_of(
        run.terminal_reason.as_ref(),
        AgentBudgetDimension::WallClock,
        "while it waits",
    );
    assert!(
        task_state(&fx, &child_scope(SKILL))
            .await
            .task()
            .expect("the child exists")
            .cancellation
            .is_some(),
        "the child was asked to stop"
    );

    answer(&fx, AgentRunEffectKind::ToolCall).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "once it is answered").await;
    assert!(Box::pin(sweep(&fx, &[SKILL])).await, "at rest");
    assert_stopped(&fx, SKILL, "at rest").await;
}

/// A delegation still on its way out when the end is decided counts too. The
/// run waits for the send as for any call it made, and the child it turns
/// out to have created is cancelled.
#[tokio::test]
async fn a_child_whose_send_was_out_at_the_end_is_cancelled() {
    let World { fx, children, .. } = Box::pin(coordinator(
        vec![delegate(SKILL), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    answer(&fx, AgentRunEffectKind::ModelCall).await;
    run_out_of_time(&fx).await;
    assert_eq!(
        run_state(&fx, &run_scope()).await.status(),
        Some(AgentRunStatus::Cancelling),
        "the end waits for the send"
    );
    assert_eq!(children.sends(), 0, "the child does not exist yet");

    answer(&fx, AgentRunEffectKind::A2aSendCall).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "once it is answered").await;
    assert!(Box::pin(sweep(&fx, &[SKILL])).await, "at rest");
    assert_stopped(&fx, SKILL, "at rest").await;
}

/// Proof 6. A coordinator whose result is accepted leaves its child working:
/// the child is not cancelled, then or later.
#[tokio::test]
async fn a_coordinator_whose_result_is_accepted_leaves_its_children_working() {
    let World { fx, workflows, .. } = Box::pin(coordinator(
        vec![delegate(SKILL), start_workflow("invoke-1")],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    Box::pin(fx.pump()).await.expect("the run ends");
    let state = run_state(&fx, &run_scope()).await;
    assert_eq!(state.status(), Some(AgentRunStatus::Completed));

    assert_left_working(&fx, &workflows).await;
}

/// A coordinator whose task turned its result down as often as it allows has
/// failed, and nothing will read its children's work either. They are
/// cancelled as a spent budget's are, under the reason the run ended for.
#[tokio::test]
async fn a_coordinator_whose_result_is_rejected_for_good_cancels_its_children() {
    const REJECTED: &str = "result-rejections-exhausted";
    let unusable = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_proposal(
        AgentTaskContent::inline(json!({ "answer": 7 })).expect("the proposal is inline-bounded"),
    );
    let World { fx, workflows, .. } = Box::pin(coordinator_scripted(
        None,
        unusable,
        vec![delegate(SKILL), start_workflow("invoke-1")],
        out_of_time().with_limits(AgentTaskLimits::new().with_max_result_rejections(1)),
        Cancels::Delivered,
    ))
    .await;
    Box::pin(fx.pump()).await.expect("the run ends");
    for at in ["when the run ends", "at rest"] {
        let state = run_state(&fx, &run_scope()).await;
        assert_eq!(state.status(), Some(AgentRunStatus::Failed), "{at}");
        assert_eq!(
            state.run().expect("the run accepted").terminal_reason,
            Some(AgentRunTerminalReason::ResultRejectionsExhausted),
            "{at}"
        );
        assert!(Box::pin(sweep(&fx, &[SKILL])).await, "it comes to rest");
    }
    assert_stopped_for(&fx, SKILL, REJECTED, "at rest").await;
    let invocation = workflow_cells(&fx).await[0].record.invocation.clone();
    assert_eq!(
        workflows.cancels(),
        vec![(invocation.as_str().to_string(), REJECTED.to_string())]
    );
}

/// Sweeps the tree to rest, and asserts the ended coordinator asked neither
/// its child nor its workflow to stop.
async fn assert_left_working(fx: &Fixture, workflows: &Workflows) {
    assert!(Box::pin(sweep(fx, &[SKILL])).await, "at rest");
    assert_working(fx, SKILL).await;
    assert!(cell_of(fx, SKILL).await.cancel.is_none());
    let cells = workflow_cells(fx).await;
    assert_eq!(cells.len(), 1);
    assert!(cells[0].cancel.is_none());
    assert!(workflows.cancels().is_empty());
}

/// Delivers the report of the child of `skill`, completed, to the
/// coordinator.
async fn report_completed(fx: &Fixture, skill: &str) {
    let delegation = cell_of(fx, skill).await.record.delegation.clone();
    let envelope = child_result_envelope(
        fx,
        &delegation,
        &child_task_for(skill),
        AgentTaskStatus::Completed,
    );
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let reply = Box::pin(run.accept(&envelope, &fx.router, fx.now()))
        .await
        .expect("the delivery succeeds");
    assert!(reply.result().is_accepted(), "{:?}", reply.result());
}

/// Proof 7. One of two children reported just before the coordinator's end.
/// The other is cancelled. The one that reported is not: nothing is sent to
/// it, and its result stands.
#[tokio::test]
async fn a_child_that_settled_before_the_end_is_left_alone() {
    let World { fx, .. } = Box::pin(waiting(
        vec![delegate(SKILL), delegate(SKILL_2), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    report_completed(&fx, SKILL).await;
    let settled = cell_of(&fx, SKILL).await;

    run_out_of_time(&fx).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the fire").await;
    assert!(Box::pin(sweep(&fx, &[SKILL_2])).await, "at rest");
    assert_stopped(&fx, SKILL_2, "at rest").await;
    assert_eq!(
        cell_of(&fx, SKILL).await,
        settled,
        "the settled child's cell is as it was"
    );
    assert_eq!(requests_to_stop(&fx, SKILL).await, 0);
}

/// The same race, one step later: the child finished, and its report had not
/// arrived when the coordinator ended. The cancel finds a finished child,
/// which takes it and changes nothing. The child stays completed, its report
/// is taken once, and nothing is left owed.
#[tokio::test]
async fn a_child_that_finished_with_its_report_on_the_way_stays_completed() {
    let World { fx, .. } = Box::pin(waiting(
        vec![delegate(SKILL), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    // The child proposes and its task accepts, and neither can reach anyone:
    // the report to the coordinator stays owed.
    let child_model = ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new().with_turn_for(1, proposing_turn()),
    );
    let mut child = fx.run_at(&child_run(SKILL));
    child.recover(fx.now()).await.expect("the child recovers");
    let effect = child
        .state()
        .expect("the state reads")
        .loop_state()
        .expect("the loop is started")
        .effects()
        .first()
        .cloned()
        .expect("its model call is out");
    let outcome = child_model.answer(&effect).await;
    let unreachable = AgentExchangeRouter::new();
    child
        .apply(
            AgentRunEntityCommand::RecordEffectResult {
                operation_id: effect
                    .result_operation_id(&child_run(SKILL))
                    .expect("the operation id derives"),
                effect_id: effect.effect_id.clone(),
                generation: effect.generation,
                attempt: 1,
                fence: 0,
                outcome: Box::new(outcome),
            },
            &unreachable,
            fx.now(),
        )
        .await
        .expect("the child's turn lands");
    let proposal = child
        .state()
        .expect("the state reads")
        .exchange_journal()
        .outstanding()
        .first()
        .map(|exchange| exchange.envelope().clone())
        .expect("the child owes its proposal");
    let mut task = AgentTaskEntityStore::new(
        child_scope(SKILL),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    );
    task.recover(fx.now()).await.expect("the child recovers");
    let reply = task
        .accept(&proposal, &unreachable, fx.now())
        .await
        .expect("the proposal is decided");
    assert!(reply.result().is_accepted(), "{:?}", reply.result());
    assert_eq!(
        task_state(&fx, &child_scope(SKILL)).await.status(),
        Some(AgentTaskStatus::Completed)
    );
    assert!(
        cell_of(&fx, SKILL).await.result.is_none(),
        "its report is on the way"
    );

    run_out_of_time(&fx).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the fire").await;
    assert!(Box::pin(sweep(&fx, &[SKILL])).await, "nothing is left owed");
    assert_eq!(
        task_state(&fx, &child_scope(SKILL)).await.status(),
        Some(AgentTaskStatus::Completed),
        "a finished child stays finished"
    );
    assert_eq!(requests_to_stop(&fx, SKILL).await, 0);
    let cell = cell_of(&fx, SKILL).await;
    assert_eq!(
        cell.result.map(|result| result.status),
        Some(AgentTaskStatus::Completed)
    );
}

// ---------------------------------------------------------------------------
// Workflows
// ---------------------------------------------------------------------------

/// Proof 3. A coordinator waits on a workflow it started past its elapsed
/// limit. The fire decides its end and sends the workflow a cancel, which
/// is a call of the run's own, so the run ends when it is answered. It does
/// not wait for the workflow to stop: the workflow's own report arrives
/// after the end, and is recorded.
#[tokio::test]
async fn a_coordinator_out_of_time_cancels_the_workflow_it_waits_on() {
    let World { fx, workflows, .. } = Box::pin(waiting(
        vec![start_workflow("invoke-1"), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;

    run_out_of_time(&fx).await;
    let state = run_state(&fx, &run_scope()).await;
    let run = state.run().expect("the run accepted");
    assert_eq!(
        run.status,
        AgentRunStatus::Cancelling,
        "it waits for the cancel it sent"
    );
    assert_out_of(
        run.terminal_reason.as_ref(),
        AgentBudgetDimension::WallClock,
        "while it waits",
    );
    let cancel = call_of(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_eq!(cancel.status, AgentRunEffectStatus::Ready, "it is out");
    let cells = workflow_cells(&fx).await;
    assert_eq!(cells.len(), 1);
    assert_eq!(
        cells[0].cancel,
        Some(AgentWorkflowCancelDisposition::Committed {
            effect: cancel.effect_id.clone()
        })
    );

    answer(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_ended_out_of(
        &fx,
        AgentBudgetDimension::WallClock,
        "once the cancel is answered",
    )
    .await;
    let invocation = cells[0].record.invocation.clone();
    assert_eq!(
        workflows.cancels(),
        vec![(invocation.as_str().to_string(), REASON.to_string())]
    );
    assert!(
        workflow_cells(&fx).await[0].result.is_none(),
        "the workflow has not reported"
    );

    workflow_reports(&fx, &invocation, AgentWorkflowTerminalStatus::Cancelled).await;
    assert_eq!(
        workflow_cells(&fx).await[0]
            .result
            .as_ref()
            .map(|result| result.status),
        Some(AgentWorkflowTerminalStatus::Cancelled)
    );
    assert!(Box::pin(sweep(&fx, &[])).await, "at rest");
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at rest").await;
    assert_eq!(workflows.cancels().len(), 1, "one cancel, once");
}

/// Reports the end of the workflow `invocation` started, as the host does.
async fn workflow_reports(
    fx: &Fixture,
    invocation: &AgentWorkflowInvocationId,
    status: AgentWorkflowTerminalStatus,
) {
    let reply = apply(
        fx,
        AgentRunEntityCommand::record_workflow_result(
            &TenantId::new(TENANT),
            invocation.clone(),
            child_workflow_run_id(invocation),
            status,
            None,
            None,
            None,
        )
        .expect("the command derives"),
    )
    .await;
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "{reply:?}"
    );
}

/// Proof 7, for workflows. One of two reported before the end. The other is
/// sent the one cancel, and the end waits for no other.
#[tokio::test]
async fn a_workflow_that_reported_before_the_end_is_left_alone() {
    let World { fx, workflows, .. } = Box::pin(waiting(
        vec![
            start_workflow("invoke-1"),
            start_workflow("invoke-2"),
            await_them(),
        ],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    let cells = workflow_cells(&fx).await;
    let [reported, open] = cells.as_slice() else {
        panic!("two workflows started, got {}", cells.len());
    };
    let (reported, open) = (&reported.record.invocation, &open.record.invocation);
    workflow_reports(&fx, reported, AgentWorkflowTerminalStatus::Completed).await;

    run_out_of_time(&fx).await;
    answer(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "once it is answered").await;
    assert_eq!(
        workflows.cancels(),
        vec![(open.as_str().to_string(), REASON.to_string())]
    );
    let cells = workflow_cells(&fx).await;
    let settled = cells
        .iter()
        .find(|cell| cell.record.invocation == *reported)
        .expect("its cell is held");
    assert!(settled.cancel.is_none(), "{:?}", settled.cancel);
}

/// A workflow whose descriptor supports no cancel leaves the end nothing to
/// wait for. The run records that and ends in the fire.
#[tokio::test]
async fn a_workflow_that_cannot_be_cancelled_does_not_hold_the_end() {
    let World { fx, workflows, .. } = Box::pin(waiting(
        vec![start_workflow("invoke-1"), await_them()],
        out_of_time(),
        Cancels::Unsupported,
    ))
    .await;
    run_out_of_time(&fx).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "at the fire").await;
    assert_eq!(
        workflow_cells(&fx).await[0].cancel,
        Some(AgentWorkflowCancelDisposition::Unsupported)
    );
    assert!(Box::pin(sweep(&fx, &[])).await, "at rest");
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::Failed);
    assert!(workflows.cancels().is_empty());
}

/// A cancel that fails ends the run as its answer does, for the budget it
/// spent and not for the failed call.
#[tokio::test]
async fn a_workflow_cancel_that_fails_does_not_change_the_reason() {
    let World { fx, .. } = Box::pin(waiting(
        vec![start_workflow("invoke-1"), await_them()],
        out_of_time(),
        Cancels::Unwired,
    ))
    .await;
    run_out_of_time(&fx).await;
    answer(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_eq!(
        call_of(&fx, AgentRunEffectKind::WorkflowCancelCall)
            .await
            .status,
        AgentRunEffectStatus::Failed
    );
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "once it failed").await;
}

/// A cancel whose outcome is unknown parks the run, which has not ended, so
/// a person can answer it. The run then ends for the budget it spent.
#[tokio::test]
async fn a_workflow_cancel_of_unknown_outcome_waits_for_a_person() {
    let World { fx, .. } = Box::pin(waiting(
        vec![start_workflow("invoke-1"), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    run_out_of_time(&fx).await;
    let cancel = call_of(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    apply(
        &fx,
        result_of(
            &cancel,
            AgentRunEffectOutcome::indeterminate(
                "dispatcher-lost-after-started",
                "the recovery retry was refused",
            ),
        ),
    )
    .await;
    let state = run_state(&fx, &run_scope()).await;
    assert_eq!(
        state.status(),
        Some(AgentRunStatus::WaitingForReconciliation)
    );
    let checkpoint = state
        .loop_state()
        .expect("the loop is started")
        .open_checkpoints()
        .iter()
        .find(|checkpoint| checkpoint.status.is_waiting())
        .cloned()
        .expect("the park opened its checkpoint");
    assert_eq!(
        checkpoint.kind,
        AgentCheckpointKind::IndeterminateEffectReconciliation
    );

    apply(
        &fx,
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: decision("the-unknown-cancel"),
            checkpoint_id: checkpoint.checkpoint_id.clone(),
            resolver: PrincipalRef {
                principal_type: "user".to_string(),
                principal_id: "operator".to_string(),
                display_name: None,
            },
            decision: Box::new(AgentCheckpointDecision::Reconciliation(
                AgentReconciliationDecision::AbandonAndFail,
            )),
            telemetry: AgentTelemetryContext::default(),
        },
    )
    .await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "once it is answered").await;
}

/// A workflow whose start was still out when the end was decided is
/// cancelled once the start is known to have reached it.
#[tokio::test]
async fn a_workflow_whose_start_was_out_at_the_end_is_cancelled() {
    let World { fx, workflows, .. } = Box::pin(coordinator(
        vec![start_workflow("invoke-1"), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    answer(&fx, AgentRunEffectKind::ModelCall).await;
    run_out_of_time(&fx).await;
    assert!(
        workflow_cells(&fx).await[0].cancel.is_none(),
        "nothing to cancel is known to exist"
    );

    answer(&fx, AgentRunEffectKind::WorkflowStartCall).await;
    assert_eq!(
        run_state(&fx, &run_scope()).await.status(),
        Some(AgentRunStatus::Cancelling),
        "it waits for the cancel"
    );
    answer(&fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "once it is answered").await;
    assert_eq!(workflows.cancels().len(), 1);
}

/// Asserts the pass that decided the end also decided the workflow's cancel,
/// so that no later pass has to find out one is owed: either the cancel is
/// out, or there is none to send and the run has ended.
async fn assert_cancel_decided(fx: &Fixture, cancels: Cancels, context: &str) {
    if cancels == Cancels::Unsupported {
        assert_ended_out_of(fx, AgentBudgetDimension::WallClock, context).await;
        assert_eq!(
            workflow_cells(fx).await[0].cancel,
            Some(AgentWorkflowCancelDisposition::Unsupported),
            "{context}"
        );
        return;
    }
    assert_eq!(
        run_state(fx, &run_scope()).await.status(),
        Some(AgentRunStatus::Cancelling),
        "{context}"
    );
    assert_eq!(
        call_of(fx, AgentRunEffectKind::WorkflowCancelCall)
            .await
            .status,
        AgentRunEffectStatus::Ready,
        "{context}: the cancel is out"
    );
    answer(fx, AgentRunEffectKind::WorkflowCancelCall).await;
    assert_ended_out_of(fx, AgentBudgetDimension::WallClock, context).await;
}

/// A coordinator whose first turn starts a workflow and makes a tool call,
/// one at a time: the tool call waits for the workflow's start to come back.
async fn one_call_at_a_time(cancels: Cancels) -> World {
    let World {
        fx,
        children,
        workflows,
    } = Box::pin(coordinator(
        vec![
            start_workflow("invoke-1"),
            tool_call_as("look", "lookup", json!({})),
        ],
        task_definition().with_budgets(AgentBudgetCeilings {
            max_wall_clock_millis: Some(LIMIT_MS),
            max_concurrent_effects: Some(1),
            ..AgentBudgetCeilings::unbounded()
        }),
        cancels,
    ))
    .await;
    answer(&fx, AgentRunEffectKind::ModelCall).await;
    World {
        fx,
        children,
        workflows,
    }
}

/// The send step can decide the end too: it has a slot for a call that
/// waited, and the limit has passed. The end comes late in the pass, and the
/// workflow's cancel is still decided in that pass.
#[tokio::test]
async fn an_end_decided_by_the_send_step_cancels_the_workflow_in_that_pass() {
    for cancels in [Cancels::Delivered, Cancels::Unsupported] {
        let World { fx, .. } = Box::pin(one_call_at_a_time(cancels)).await;
        reach_the_deadline(&fx).await;
        answer(&fx, AgentRunEffectKind::WorkflowStartCall).await;
        assert_cancel_decided(&fx, cancels, "in the command that freed the slot").await;
    }
}

/// The same where the pass is a sweep's: the owner died with the start's
/// result written, and the limit passed before the run was picked up again.
#[tokio::test]
async fn an_end_decided_by_a_sweep_cancels_the_workflow_in_that_sweep() {
    for cancels in [Cancels::Delivered, Cancels::Unsupported] {
        let World { fx, .. } = Box::pin(one_call_at_a_time(cancels)).await;
        let start = call_of(&fx, AgentRunEffectKind::WorkflowStartCall).await;
        let outcome = Box::pin(fx.dispatcher.answer(&start)).await;
        fx.runs.crash_at(1, CrashPoint::AfterWrite);
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("the run recovers");
        Box::pin(run.apply(result_of(&start, outcome), &fx.router, fx.now()))
            .await
            .expect_err("the owner dies with the result written");
        fx.runs.survive();
        assert_eq!(
            run_state(&fx, &run_scope()).await.status(),
            Some(AgentRunStatus::WaitingForEffect),
            "no end is decided yet"
        );

        reach_the_deadline(&fx).await;
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("the run recovers");
        Box::pin(run.settle_side_effects(&fx.router, fx.now()))
            .await
            .expect("the sweep succeeds");
        assert_cancel_decided(&fx, cancels, "in the sweep").await;
    }
}

/// A delivery can decide the end as well. One child's report settles an
/// `Any` group past the limit, and the turn it lets begin is refused for
/// time. The workflow left behind is cancelled in that delivery.
#[tokio::test]
async fn an_end_decided_by_a_delivery_cancels_the_workflow_in_that_delivery() {
    for cancels in [Cancels::Delivered, Cancels::Unsupported] {
        let World { fx, .. } = Box::pin(coordinator_scripted(
            Some(AgentFanInPolicy::Any),
            proposing_turn(),
            vec![delegate(SKILL), start_workflow("invoke-1"), await_them()],
            out_of_time(),
            cancels,
        ))
        .await;
        Box::pin(fx.pump()).await.expect("the run parks");
        reach_the_deadline(&fx).await;
        report_completed(&fx, SKILL).await;
        assert_cancel_decided(&fx, cancels, "in the delivery").await;
    }
}

/// A run is told in a delivery that its task was cancelled, too, and decides
/// its workflow's cancel there, as it does for an end of its own.
#[tokio::test]
async fn a_cancel_delivered_to_a_run_cancels_its_workflow_in_that_delivery() {
    let World { fx, .. } = Box::pin(waiting(
        vec![start_workflow("invoke-1"), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    Box::pin(
        fx.apply_task_command(AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, TASK, "operator-cancel"],
            )
            .expect("the operation id derives"),
            reason: "operator".to_string(),
        }),
    )
    .await
    .expect("the task takes the cancel, and tells its run");
    assert_eq!(
        run_state(&fx, &run_scope()).await.status(),
        Some(AgentRunStatus::Cancelling)
    );
    assert_eq!(
        call_of(&fx, AgentRunEffectKind::WorkflowCancelCall)
            .await
            .status,
        AgentRunEffectStatus::Ready,
        "the cancel is out, and no other pass has run"
    );
}

/// The first limit a run is ended for is the one it reports. This one had
/// asked its task for more model calls, and the answer comes after its time
/// ran out, while it waits for a workflow's cancel. The answer, that there
/// are none to give, does not turn the reason into model calls.
#[tokio::test]
async fn a_top_up_refused_after_the_end_does_not_change_the_reason() {
    let World { fx, .. } = Box::pin(coordinator(
        vec![start_workflow("invoke-1")],
        task_definition().with_budgets(AgentBudgetCeilings {
            max_wall_clock_millis: Some(LIMIT_MS),
            max_model_calls: Some(1),
            ..AgentBudgetCeilings::unbounded()
        }),
        Cancels::Delivered,
    ))
    .await;
    answer(&fx, AgentRunEffectKind::ModelCall).await;
    let unreachable = AgentExchangeRouter::new();
    let start = call_of(&fx, AgentRunEffectKind::WorkflowStartCall).await;
    let outcome = Box::pin(fx.dispatcher.answer(&start)).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(result_of(&start, outcome), &unreachable, fx.now()))
        .await
        .expect("the start's result lands");
    assert!(
        run_state(&fx, &run_scope())
            .await
            .loop_state()
            .expect("the loop is started")
            .pending_top_up()
            .is_some(),
        "its question is on the way"
    );

    reach_the_deadline(&fx).await;
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(timers("out-of-time"), &unreachable, fx.now()))
        .await
        .expect("the fire is taken");
    let ended_for = run_state(&fx, &run_scope())
        .await
        .run()
        .expect("the run accepted")
        .terminal_reason
        .clone();
    assert_out_of(
        ended_for.as_ref(),
        AgentBudgetDimension::WallClock,
        "at the fire",
    );

    assert!(Box::pin(sweep(&fx, &[])).await, "at rest");
    assert_ended_out_of(&fx, AgentBudgetDimension::WallClock, "once it is answered").await;
    assert_eq!(
        run_state(&fx, &run_scope())
            .await
            .run()
            .expect("the run accepted")
            .terminal_reason,
        ended_for
    );
}

// ---------------------------------------------------------------------------
// Losing the owner
// ---------------------------------------------------------------------------

/// A coordinator waiting on a delegated child and a workflow.
async fn waiting_on_both() -> World {
    Box::pin(waiting(
        vec![delegate(SKILL), start_workflow("invoke-1"), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await
}

/// Asserts the one ending of [`waiting_on_both`] past its limit: the run out
/// of time, the child and the workflow each cancelled, each asked once, and
/// nothing owed.
async fn assert_both_stopped(world: &World, context: &str) {
    let fx = &world.fx;
    assert_ended_out_of(fx, AgentBudgetDimension::WallClock, context).await;
    assert_stopped(fx, SKILL, context).await;
    assert_eq!(
        cell_of(fx, SKILL).await.result.map(|result| result.status),
        Some(AgentTaskStatus::Cancelled),
        "{context}: the child's report"
    );
    let invocation = workflow_cells(fx).await[0].record.invocation.clone();
    assert_eq!(
        world.workflows.cancels(),
        vec![(invocation.as_str().to_string(), REASON.to_string())],
        "{context}: the workflow was asked once"
    );
    assert_eq!(world.children.sends(), 1, "{context}: no send was repeated");
    assert_eq!(
        fx.task_snapshot().await.status,
        AgentTaskStatus::Failed,
        "{context}: the coordinator's task"
    );
}

/// Proof 5. The owner dies with the end written and nothing sent. No command
/// comes again, neither the fire nor any other: recovery alone, a settle
/// pass over the stored records, sends both cancels, once each.
#[tokio::test]
async fn cancels_owed_when_the_owner_dies_are_sent_by_recovery_alone() {
    let world = Box::pin(waiting_on_both()).await;
    let fx = &world.fx;
    reach_the_deadline(fx).await;
    fx.runs.crash_at(1, CrashPoint::AfterWrite);
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(timers("out-of-time"), &fx.router, fx.now()))
        .await
        .expect_err("the owner dies in the fire");
    fx.runs.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.runs.survive();

    let state = run_state(fx, &run_scope()).await;
    assert_out_of(
        state
            .run()
            .expect("the run accepted")
            .terminal_reason
            .as_ref(),
        AgentBudgetDimension::WallClock,
        "the end is written",
    );
    assert_working(fx, SKILL).await;
    assert!(world.workflows.cancels().is_empty(), "nothing was sent");

    // The first pass decides the workflow's cancel, and that is the one
    // transition it makes: the end it holds is not taken for one to repair.
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let progress = Box::pin(run.settle_side_effects(&fx.router, fx.now()))
        .await
        .expect("the pass succeeds");
    assert_eq!(progress.transitions, 1, "{progress:?}");

    assert!(Box::pin(sweep(fx, &[SKILL])).await, "at rest");
    assert_both_stopped(&world, "after recovery").await;
}

/// Leaves the stored coordinator as an older build would have ended it at
/// its limit: ended by the fire, its child owed no cancel. `returned` is
/// whether that build had also finished sending what its end owed.
async fn ended_by_an_older_build(world: &World, returned: bool) {
    let fx = &world.fx;
    reach_the_deadline(fx).await;
    fx.runs.crash_at(1, CrashPoint::AfterWrite);
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(timers("out-of-time"), &fx.router, fx.now()))
        .await
        .expect_err("the owner dies in the fire");
    fx.runs.survive();
    rewrite_run(fx, |value| {
        let pending = value["journal"]["pending"]
            .as_array_mut()
            .expect("the journal holds what the run owes");
        let owed = pending.len();
        pending.retain(|exchange| !exchange.to_string().contains("\"delegation-cancel\""));
        assert_eq!(pending.len(), owed - 1, "one cancel was owed");
        assert!(!pending.is_empty(), "the return is owed");
        if returned {
            pending.clear();
        }
    })
    .await;
    assert_ended_out_of(fx, AgentBudgetDimension::WallClock, "as it was left").await;
    assert!(cell_of(fx, SKILL).await.cancel.is_none());
}

/// A coordinator an older build ended while its budget's return was still
/// on the way. The answer to that return writes its record, and the same
/// write owes the child its cancel.
#[tokio::test]
async fn a_run_an_older_build_ended_cancels_its_child_when_it_is_next_written() {
    let world = Box::pin(waiting(
        vec![delegate(SKILL), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    ended_by_an_older_build(&world, false).await;
    assert!(Box::pin(sweep(&world.fx, &[SKILL])).await, "at rest");
    assert_stopped(&world.fx, SKILL, "at rest").await;
}

/// One an older build ended with nothing left to send is not written for
/// its children's sake: they work on, as they did under that build.
#[tokio::test]
async fn a_run_an_older_build_ended_for_good_leaves_its_child_working() {
    let world = Box::pin(waiting(
        vec![delegate(SKILL), await_them()],
        out_of_time(),
        Cancels::Delivered,
    ))
    .await;
    ended_by_an_older_build(&world, true).await;
    for _pass in 0..3 {
        Box::pin(settle_run(&world.fx, &run_scope()))
            .await
            .expect("the coordinator settles");
    }
    assert!(cell_of(&world.fx, SKILL).await.cancel.is_none());
    assert_working(&world.fx, SKILL).await;
}

/// The same from every write of the flow, on each store: whichever one the
/// owner dies in, before it or after it, the tree comes to the same end.
async fn fire_and_sweep(world: &World) -> bool {
    let fx = &world.fx;
    let mut run = fx.run();
    if run.recover(fx.now()).await.is_ok() {
        let _ = Box::pin(run.apply(timers("out-of-time"), &fx.router, fx.now())).await;
    }
    Box::pin(sweep(fx, &[SKILL])).await
}

/// The writes one undisturbed end makes on the task store and the run store.
async fn undisturbed_writes() -> (usize, usize) {
    let world = Box::pin(waiting_on_both()).await;
    reach_the_deadline(&world.fx).await;
    world.fx.tasks.reset_writes();
    world.fx.runs.reset_writes();
    assert!(fire_and_sweep(&world).await, "at rest");
    assert_both_stopped(&world, "undisturbed").await;
    (world.fx.tasks.writes(), world.fx.runs.writes())
}

#[tokio::test]
async fn the_cancels_survive_every_crash_of_the_run_store() {
    let (_, writes) = undisturbed_writes().await;
    assert!(writes >= 5, "the flow writes the run store: {writes}");
    sweep_crash_points(writes, |nth, point| async move {
        let world = Box::pin(waiting_on_both()).await;
        reach_the_deadline(&world.fx).await;
        world.fx.runs.reset_writes();
        world.fx.runs.crash_at(nth, point);
        fire_and_sweep(&world).await;
        world.fx.runs.assert_crash_fired(nth, point);
        world.fx.runs.survive();
        let context = format!("run-store crash at write {nth} ({point:?})");
        assert!(fire_and_sweep(&world).await, "{context}: at rest");
        assert_both_stopped(&world, &context).await;
    })
    .await;
}

#[tokio::test]
async fn the_cancels_survive_every_crash_of_the_task_store() {
    let (writes, _) = undisturbed_writes().await;
    assert!(writes >= 3, "the flow writes the task store: {writes}");
    sweep_crash_points(writes, |nth, point| async move {
        let world = Box::pin(waiting_on_both()).await;
        reach_the_deadline(&world.fx).await;
        world.fx.tasks.reset_writes();
        world.fx.tasks.crash_at(nth, point);
        fire_and_sweep(&world).await;
        world.fx.tasks.assert_crash_fired(nth, point);
        world.fx.tasks.survive();
        let context = format!("task-store crash at write {nth} ({point:?})");
        assert!(fire_and_sweep(&world).await, "{context}: at rest");
        assert_both_stopped(&world, &context).await;
    })
    .await;
}
