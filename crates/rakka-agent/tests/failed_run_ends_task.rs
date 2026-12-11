//! A run that ends without a result ends its task (issue #254).
//!
//! When the run of a finite task is over, its task asks it how it ended and
//! ends with that reason. "Over" is read from the task's own record: the
//! assignment was accepted and the escrow ledger holds no open child, which a
//! run's budget return proves. The ask is the cancel message the task already
//! sends its runs, so it must never reach a live one.
//!
//! Every test drives real task and run entities over durable stores, and each
//! asserts that the run really ended, with its budget returned, before it
//! looks at what the task did.

mod common;

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use rakka_agent::testkit::{
    sweep_crash_points, CrashPoint, InProcessRunEntityTransport, InProcessTaskEntityTransport,
    ScriptedDispatcher,
};
use rakka_agent::{
    load_agent_task_state, run_outcome_operation_id, wake_admission_command,
    AgentA2aHandoffFinding, AgentA2aHandoffSendExecutor, AgentAssignmentGeneration,
    AgentAssignmentStatus, AgentBudgetAllocation, AgentBudgetCeilings, AgentBudgetDimension,
    AgentCheckpointDecision, AgentCompensationRef, AgentDispatchError, AgentDispatchFuture,
    AgentEffectPolicies, AgentEffectSpec, AgentEntityClass, AgentExchangeDeliveryFuture,
    AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload, AgentExchangeReply,
    AgentExchangeResult, AgentExchangeTransport, AgentFailureReason, AgentGoalExhaustionAction,
    AgentGoalStatus, AgentGoalWaitReason, AgentHandoffRecord, AgentModelTurn, AgentOperationId,
    AgentOperationKind, AgentReconciliationDecision, AgentRunCancelReceipt, AgentRunEffect,
    AgentRunEffectOutcome, AgentRunEntityCommand, AgentRunScope, AgentRunStatus,
    AgentRunTerminalReason, AgentSchemaPolicy, AgentTask, AgentTaskContent, AgentTaskCreation,
    AgentTaskDefinition, AgentTaskEntityCommand, AgentTaskEntityStore, AgentTaskError,
    AgentTaskHandoffStatus, AgentTaskHistoryCursor, AgentTaskHistoryEntry, AgentTaskHistoryFuture,
    AgentTaskHistoryKind, AgentTaskHistoryPage, AgentTaskHistoryStore, AgentTaskResultCheck,
    AgentTaskResultRule, AgentTaskRuleId, AgentTaskScope, AgentTaskState, AgentTaskStatus,
    AgentTaskTerminalReason, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    InMemoryAgentRunEffectSink, InMemoryAgentTaskHistoryStore, AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE,
    AGENT_RUN_CANCELLED_REASON, AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
    AGENT_RUN_END_UNREPORTED_CODE, AGENT_TASK_DETAIL_MAX_LENGTH,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentEphemeralCredential, AgentTimestampMillis, PrincipalRef};
use rakka_persistence::{DurableError, DurableStateStore, Revision};
use serde_json::{json, Value};

const TOOL: &str = "lookup";
const COMPENSATION: &str = "undo-lookup";

// --- what the model says ---------------------------------------------------

fn tool_id(name: &str) -> AgentToolId {
    AgentToolId::new(name).expect("the tool id is valid")
}

fn inline(value: Value) -> AgentTaskContent {
    AgentTaskContent::inline(value).expect("the content is inline-bounded")
}

fn calling(tool: &str, arguments: Value) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Calling a tool.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("the call id is valid"),
                tool_id(tool),
                arguments,
            )
            .expect("the tool call is bounded"),
        )
}

fn proposing() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Done.")
        .with_proposal(inline(json!({ "answer": "resolved" })))
}

/// One tool call, and the tool is down.
fn failing_fixture() -> Fixture {
    Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })))
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
    )
}

fn operator() -> PrincipalRef {
    PrincipalRef {
        principal_type: "user".to_string(),
        principal_id: "operator".to_string(),
        display_name: None,
    }
}

// --- reading durable state -------------------------------------------------

fn generation(number: u64) -> AgentAssignmentGeneration {
    AgentAssignmentGeneration::new(number)
}

async fn state_of(fx: &Fixture) -> AgentTaskState {
    load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .expect("the task state exists")
}

async fn task_of(fx: &Fixture) -> AgentTask {
    state_of(fx).await.task().expect("the task exists").clone()
}

/// The record's revision, or `None` before the task has one.
async fn revision_of(fx: &Fixture) -> Option<Revision> {
    fx.tasks
        .load(&task_scope().persistence_id())
        .await
        .expect("the store loads")
        .map(|record| record.revision)
}

/// How many entries of the journal's `list` are the ask for `generation`.
fn asks_in(state: &AgentTaskState, list: &str, generation: AgentAssignmentGeneration) -> usize {
    let operation = run_outcome_operation_id(&task_scope(), generation).expect("derives");
    let encoded = serde_json::to_value(state).expect("the state encodes");
    encoded["journal"][list]
        .as_array()
        .expect("the journal holds the list")
        .iter()
        .filter(|entry| entry.to_string().contains(operation.as_str()))
        .count()
}

/// How many times the journal holds the ask for `generation`, answered or not.
fn asks(state: &AgentTaskState, generation: AgentAssignmentGeneration) -> usize {
    asks_in(state, "pending", generation) + asks_in(state, "settled", generation)
}

/// The task has sent none of its runs the ask.
#[track_caller]
fn assert_never_asked(state: &AgentTaskState, when: &str) {
    for number in 1..=4 {
        assert_eq!(
            asks(state, generation(number)),
            0,
            "generation {number} was asked {when}"
        );
    }
}

async fn history_of(fx: &Fixture) -> Vec<AgentTaskHistoryEntry> {
    let mut entries = Vec::new();
    let mut cursor = Some(AgentTaskHistoryCursor::start());
    while let Some(position) = cursor {
        let page = fx
            .history
            .read(&task_scope(), position)
            .await
            .expect("the history reads");
        entries.extend(page.entries);
        cursor = page.next;
    }
    entries
}

async fn history_count(fx: &Fixture, kind: AgentTaskHistoryKind) -> usize {
    history_of(fx)
        .await
        .iter()
        .filter(|entry| entry.kind == kind)
        .count()
}

/// The record with every timestamp blanked, so two worlds whose clocks ticked
/// differently compare equal when nothing else differs.
fn without_times(task: &AgentTask) -> Value {
    fn blank(value: &mut Value) {
        match value {
            Value::Object(fields) => {
                for (name, field) in fields.iter_mut() {
                    if name.ends_with("_at") {
                        *field = Value::Null;
                    } else {
                        blank(field);
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(blank),
            _ => {}
        }
    }
    let mut encoded = serde_json::to_value(task).expect("the task encodes");
    blank(&mut encoded);
    encoded
}

// --- driving ---------------------------------------------------------------

async fn start(fx: &Fixture) {
    fx.instantiate_agent().await;
    fx.create_task().await;
}

async fn settle_run(fx: &Fixture, scope: &AgentRunScope) -> Result<usize, String> {
    let mut run = fx.run_at(scope);
    run.recover(fx.now())
        .await
        .map_err(|error| error.code().to_string())?;
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .map(|progress| progress.outstanding)
        .map_err(|error| error.code().to_string())
}

/// Settles `run` and the task in turn until neither owes anything and the
/// task's record stops moving.
async fn converge_with(fx: &Fixture, run: &AgentRunScope) -> Result<(), String> {
    for _round in 0..16 {
        let before = revision_of(fx).await;
        let run_owes = settle_run(fx, run).await?;
        let task_owes = fx.settle_task_at(&task_scope()).await?.outstanding;
        if run_owes == 0 && task_owes == 0 && revision_of(fx).await == before {
            return Ok(());
        }
    }
    Err("the task and its run did not converge".to_string())
}

async fn converge(fx: &Fixture) {
    converge_with(fx, &run_scope())
        .await
        .expect("the task and its run converge");
}

/// Drives the loop until its run has ended and returned its budget, without a
/// settle pass of the task after that, and asserts the state every ending
/// starts from: an ended run, a closed ledger, and a task still in progress.
async fn end_the_run(fx: &Fixture) {
    fx.pump().await.expect("the loop stops");
    for _round in 0..8 {
        if fx.task_snapshot().await.outstanding_escrow == 0 {
            break;
        }
        settle_run(fx, &run_scope()).await.expect("the run settles");
    }
    let run = fx.run_snapshot().await.expect("the run exists");
    assert!(run.status.is_terminal(), "the run ended: {:?}", run.status);
    let task = fx.task_snapshot().await;
    assert_eq!(task.outstanding_escrow, 0, "the run returned its budget");
    assert_eq!(
        task.assignment.map(|assignment| assignment.status),
        Some(AgentAssignmentStatus::Accepted)
    );
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert!(task.cancellation.is_none());
}

/// [`end_the_run`], and the ask is owed and not answered yet.
async fn end_the_run_and_owe_the_ask(fx: &Fixture) {
    end_the_run(fx).await;
    let state = state_of(fx).await;
    assert_eq!(
        asks_in(&state, "pending", generation(1)),
        1,
        "the budget return that closed the ledger owed the ask"
    );
    assert_eq!(asks_in(&state, "settled", generation(1)), 0);
}

/// The task ended once, for `reason`, after one ask of `asked`; and a further
/// pass writes nothing.
async fn assert_ended_once(
    fx: &Fixture,
    status: AgentTaskStatus,
    reason: AgentTaskTerminalReason,
    asked: AgentAssignmentGeneration,
) {
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, status);
    assert_eq!(task.terminal_reason, Some(reason));
    assert_eq!(task.outstanding_escrow, 0, "the ledger is closed");
    assert!(task.assignment.is_none(), "the assignment is retired");
    assert_eq!(asks(&state_of(fx).await, asked), 1, "the run is asked once");
    assert_eq!(
        history_count(fx, AgentTaskHistoryKind::Terminated).await,
        1,
        "the task ends once"
    );

    let before = revision_of(fx).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the ended task settles");
    assert_eq!(
        revision_of(fx).await,
        before,
        "a further pass writes nothing"
    );
}

fn run_failed(
    run: &AgentRunScope,
    code: &str,
    cause: Option<&str>,
    reason: Option<AgentFailureReason>,
) -> AgentTaskTerminalReason {
    AgentTaskTerminalReason::RunFailed {
        agent: run.agent().clone(),
        run: run.run().clone(),
        code: code.to_string(),
        cause: cause.map(ToString::to_string),
        reason,
    }
}

async fn assert_run_failed(fx: &Fixture, code: &str, cause: Option<&str>) {
    assert_ended_once(
        fx,
        AgentTaskStatus::Failed,
        run_failed(&run_scope(), code, cause, None),
        generation(1),
    )
    .await;
}

fn cancelled(reason: &str) -> AgentTaskTerminalReason {
    AgentTaskTerminalReason::CancellationRequested {
        reason: reason.to_string(),
    }
}

fn operator_cancel() -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Cancel {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Cancellation,
            [TENANT, TASK, "operator-cancel"],
        )
        .expect("the operation id derives"),
        reason: "operator".to_string(),
    }
}

// --- changing what the task's messages meet --------------------------------

type Hook = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// What a test changes on the way between the task and its runs.
enum Twist {
    /// Every receipt is rewritten before the task reads it.
    Receipt(Box<dyn Fn(&mut AgentRunCancelReceipt) + Send + Sync>),
    /// Every receipt arrives accepted and empty, so nothing can be read from
    /// it.
    EmptyReceipt,
    /// The ask reaches another run store, where the run has no record.
    AskTo(Box<InProcessRunEntityTransport<RunStore, InMemoryAgentRunEffectSink>>),
    /// Something else happens after the run answered and before the task
    /// reads the answer, once.
    AfterAnswer(Mutex<Option<Hook>>),
    /// The named run refuses its assignment.
    RefuseAssignment(AgentRunScope),
}

/// The fixture's run route, with one [`Twist`].
struct TwistedRunRoute {
    inner: InProcessRunEntityTransport<RunStore, InMemoryAgentRunEffectSink>,
    twist: Twist,
}

impl AgentExchangeTransport for TwistedRunRoute {
    fn deliver<'a>(
        &'a self,
        envelope: &'a AgentExchangeEnvelope,
    ) -> AgentExchangeDeliveryFuture<'a> {
        Box::pin(async move {
            let is_cancel = envelope.kind() == AgentExchangeKind::RunCancel;
            match &self.twist {
                Twist::Receipt(rewrite) if is_cancel => {
                    let reply = self.inner.deliver(envelope).await?;
                    let mut receipt: AgentRunCancelReceipt = reply
                        .result()
                        .payload()
                        .decode(AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE)
                        .expect("the receipt decodes");
                    rewrite(&mut receipt);
                    let payload = AgentExchangePayload::encode(
                        AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
                        &receipt,
                    )
                    .expect("the receipt encodes");
                    Ok(AgentExchangeReply::applied(
                        envelope,
                        AgentExchangeResult::accepted(payload),
                        reply.replied_at(),
                    ))
                }
                Twist::EmptyReceipt if is_cancel => {
                    let reply = self.inner.deliver(envelope).await?;
                    assert!(reply.result().is_accepted(), "the run took the ask");
                    Ok(AgentExchangeReply::applied(
                        envelope,
                        AgentExchangeResult::accepted(AgentExchangePayload::empty(
                            AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
                        )),
                        reply.replied_at(),
                    ))
                }
                Twist::AskTo(elsewhere) if is_cancel => elsewhere.deliver(envelope).await,
                Twist::AfterAnswer(hook) if is_cancel => {
                    let reply = self.inner.deliver(envelope).await?;
                    let hook = hook.lock().expect("the hook is not poisoned").take();
                    if let Some(hook) = hook {
                        hook().await;
                    }
                    Ok(reply)
                }
                Twist::RefuseAssignment(run)
                    if envelope.kind() == AgentExchangeKind::Assignment
                        && envelope.target()
                            == &rakka_agent::AgentEntityAddress::Run(run.clone()) =>
                {
                    Ok(AgentExchangeReply::applied(
                        envelope,
                        AgentExchangeResult::rejected(
                            "run-generation-conflict",
                            "the run serves another generation",
                            AgentExchangePayload::empty(AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE),
                        ),
                        envelope.created_at(),
                    ))
                }
                _ => self.inner.deliver(envelope).await,
            }
        })
    }
}

fn twist(fx: &mut Fixture, twist: Twist) {
    let route = TwistedRunRoute {
        inner: fx.run_transport.clone(),
        twist,
    };
    fx.router = fx
        .router
        .clone()
        .with_route(AgentEntityClass::Run, Arc::new(route));
}

/// A task entity over the fixture's stores, flushing its history to `history`.
fn task_over<History: AgentTaskHistoryStore>(
    fx: &Fixture,
    history: History,
) -> AgentTaskEntityStore<TaskStore, AgentStore, History> {
    AgentTaskEntityStore::new(task_scope(), fx.tasks.clone(), fx.agents.clone(), history)
}

/// Another replica of the task: what `work` does with an entity of its own,
/// over the same stores and the fixture's untwisted routes.
fn another_replica<Work, Done>(fx: &Fixture, work: Work) -> Hook
where
    Work: FnOnce(
            AgentTaskEntityStore<TaskStore, AgentStore, InMemoryAgentTaskHistoryStore>,
            rakka_agent::AgentExchangeRouter,
            AgentTimestampMillis,
        ) -> Done
        + Send
        + 'static,
    Done: Future<Output = ()> + Send + 'static,
{
    let replica = task_over(fx, fx.history.clone());
    let router = fx.router.clone();
    let now = fx.now();
    Box::new(move || Box::pin(work(replica, router, now)))
}

// --- the endings -----------------------------------------------------------

#[tokio::test]
async fn a_failed_tool_call_ends_its_task() {
    let fx = failing_fixture();
    start(&fx).await;
    end_the_run(&fx).await;
    converge(&fx).await;

    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Failed, "the run's end stands");
    assert_run_failed(&fx, "effect-failed", Some("tool-unavailable")).await;
}

/// A wall-clock deadline is a ceiling no parent can raise, so the run stops
/// without asking for a top-up.
#[tokio::test]
async fn a_spent_budget_ends_its_task() {
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(proposing()));
    fx.instantiate_agent().await;
    fx.create_task_with(task_definition().with_budgets(AgentBudgetCeilings {
        max_wall_clock_millis: Some(0),
        ..AgentBudgetCeilings::unbounded()
    }))
    .await;
    end_the_run(&fx).await;
    let Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) = fx
        .run_snapshot()
        .await
        .expect("the run exists")
        .terminal_reason
    else {
        panic!("the run spent its budget");
    };
    assert_eq!(exhaustion.dimension, AgentBudgetDimension::WallClock);

    converge(&fx).await;
    assert_run_failed(&fx, "budget-exhausted", None).await;
}

/// The run parks on a call whose outcome nobody knows, and a person decides
/// to undo it. While the run waits, and while the undoing runs, the task asks
/// nothing: the run is live, and the ask would cancel it.
#[tokio::test]
async fn a_compensated_call_ends_its_task() {
    let dispatcher = ScriptedDispatcher::new()
        .with_turn(calling(TOOL, json!({ "n": 1 })))
        .with_compensation_result(COMPENSATION, inline(json!({ "undone": true })));
    let policies = AgentEffectPolicies::new()
        .with_tool_spec(tool_id(TOOL), AgentEffectSpec::non_idempotent())
        .expect("the tool spec is valid");
    let fx = Fixture::with_sink(
        dispatcher,
        InMemoryAgentRunEffectSink::new(),
        policies,
        Arc::new(AtomicU64::new(1)),
    );
    start(&fx).await;

    // The model answers, and the tool call it asked for is lost in flight.
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the model call is answered");
    let call = run
        .state()
        .expect("the state reads")
        .loop_state()
        .expect("the loop exists")
        .effects()
        .iter()
        .find(|effect| effect.request.tool_call().is_some())
        .expect("the tool call is held")
        .clone();
    run.apply(
        AgentRunEntityCommand::RecordEffectResult {
            operation_id: call
                .result_operation_id(&run_scope())
                .expect("the operation id derives"),
            effect_id: call.effect_id.clone(),
            generation: call.generation,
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
    for _pass in 0..3 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        assert_never_asked(&state_of(&fx).await, "while its run waited for a person");
    }
    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::WaitingForReconciliation
    );

    resolve_open_checkpoint(
        &fx,
        AgentReconciliationDecision::Compensate {
            compensation: AgentCompensationRef::new(COMPENSATION).expect("the ref is valid"),
        },
    )
    .await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert!(
        !fx.run_snapshot()
            .await
            .expect("the run exists")
            .status
            .is_terminal(),
        "the undoing has not run yet"
    );
    assert_never_asked(&state_of(&fx).await, "while the undoing ran");

    end_the_run(&fx).await;
    converge(&fx).await;
    assert_run_failed(&fx, "effect-compensated", None).await;
}

/// Decides the one checkpoint the fixture run waits behind.
async fn resolve_open_checkpoint(fx: &Fixture, decision: AgentReconciliationDecision) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let open = run
        .state()
        .expect("the state reads")
        .loop_state()
        .expect("the loop exists")
        .open_checkpoints()
        .to_vec();
    assert_eq!(open.len(), 1, "the run waits behind one checkpoint");
    run.apply(
        AgentRunEntityCommand::ResolveCheckpoint {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::CheckpointResolution,
                &agent_scope(),
                "decision-1",
            )
            .expect("the decision key derives"),
            checkpoint_id: open[0].checkpoint_id.clone(),
            resolver: operator(),
            decision: Box::new(AgentCheckpointDecision::Reconciliation(decision)),
            telemetry: rakka_agent_workflow::AgentTelemetryContext::default(),
        },
        &fx.router,
        fx.now(),
    )
    .await
    .expect("the decision applies");
}

/// No live exchange reaches this ending: the run leaves a decision it can't
/// read unsettled. A record can still hold it, so it is written here over an
/// ended run before the run answers.
#[tokio::test]
async fn an_undecodable_decision_ends_its_task() {
    let fx = failing_fixture();
    start(&fx).await;
    end_the_run(&fx).await;
    let id = run_scope().persistence_id();
    let record = fx
        .runs
        .load(&id)
        .await
        .expect("the store loads")
        .expect("the record exists");
    let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
    encoded["run"]["terminal_reason"] =
        serde_json::to_value(AgentRunTerminalReason::UndecodableDecision {
            code: "exchange-payload-undecodable".to_string(),
        })
        .expect("the reason encodes");
    let state = serde_json::from_value(encoded).expect("the rewritten state decodes");
    fx.runs
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the rewrite lands");
    assert_eq!(
        fx.run_snapshot()
            .await
            .expect("the run exists")
            .terminal_reason
            .map(|reason| reason.code()),
        Some("undecodable-decision")
    );

    converge(&fx).await;
    assert_run_failed(
        &fx,
        "undecodable-decision",
        Some("exchange-payload-undecodable"),
    )
    .await;
}

/// The result passes the task's rules, but the record has no room for it, so
/// the task refuses it and the run stops.
#[tokio::test]
async fn a_refused_proposal_ends_its_task() {
    let values: BTreeSet<String> = (0..32)
        .map(|value| format!("{value:02}-{}", "x".repeat(240)))
        .collect();
    let mut definition = task_definition();
    for rule in ["status-a", "status-b"] {
        definition = definition.with_result_rule(AgentTaskResultRule::new(
            AgentTaskRuleId::new(rule).expect("the rule id is valid"),
            AgentTaskResultCheck::OneOf {
                pointer: "/status".to_string(),
                values: values.clone(),
            },
        ));
    }
    let result = json!({
        "answer": "y".repeat(7_500),
        "status": values.first().expect("the set is not empty"),
    });
    let fx = Fixture::new(
        ScriptedDispatcher::new().with_turn(
            AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                .with_text("Done.")
                .with_proposal(inline(result)),
        ),
    );
    fx.instantiate_agent().await;
    fx.apply_task_command(creation_with_input(
        definition,
        json!({ "ticket": "z".repeat(7_400) }),
    ))
    .await
    .expect("the task is created under its bound");
    end_the_run(&fx).await;
    let Some(AgentRunTerminalReason::TaskRefusedProposal { code, .. }) = fx
        .run_snapshot()
        .await
        .expect("the run exists")
        .terminal_reason
    else {
        panic!("the task refused the proposal");
    };
    assert_eq!(code, "task-state-too-large");

    converge(&fx).await;
    assert_run_failed(&fx, "task-refused-proposal", Some("task-state-too-large")).await;
}

fn creation_with_input(definition: AgentTaskDefinition, input: Value) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("the operation id derives"),
        creation: Box::new(AgentTaskCreation {
            definition,
            input: inline(input),
            assignee: Some(agent_id()),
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
    }
}

// --- handoffs --------------------------------------------------------------

fn handoff_turn() -> AgentModelTurn {
    calling(
        HANDOFF_TOOL,
        json!({ "skill": HANDOFF_SKILL, "reason": "needs billing authority" }),
    )
}

/// A bounded per-run allocation, so the task can pay for the target's run
/// while the source's is still open.
fn handoff_task_definition() -> AgentTaskDefinition {
    let mut per_run = AgentBudgetAllocation::unbounded();
    per_run.set(AgentBudgetDimension::LoopIterations, Some(3));
    task_definition()
        .with_budgets(AgentBudgetCeilings {
            max_loop_iterations: Some(12),
            ..AgentBudgetCeilings::unbounded()
        })
        .with_run_allocation(per_run)
}

/// Records the transfer on the task and loses the answer, so the source run
/// can't tell whether it was recorded.
struct LostAnswerExecutor(Arc<ApplyingHandoffExecutor>);

impl AgentA2aHandoffSendExecutor for LostAnswerExecutor {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        handoff: &'a AgentHandoffRecord,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aHandoffFinding> {
        Box::pin(async move {
            let _ = self.0.apply(handoff).await;
            Err(AgentDispatchError::Invocation {
                code: "handoff-unrecorded",
                message: "the answer was lost".to_string(),
            })
        })
    }
}

/// A goal task about to be handed over, and both agents exist.
async fn handoff_world(dispatcher: ScriptedDispatcher, lose_the_answer: bool) -> Fixture {
    let fx = Fixture::new(dispatcher).with_delegation(handoff_config());
    let applying = ApplyingHandoffExecutor::over(&fx);
    let executor: Arc<dyn AgentA2aHandoffSendExecutor> = if lose_the_answer {
        Arc::new(LostAnswerExecutor(applying))
    } else {
        applying
    };
    let _ = fx.dispatcher.clone().with_a2a_handoff_executor(executor);
    fx.instantiate_agent().await;
    fx.instantiate_agent_at(handoff_target_scope()).await;
    fx.apply_task_command(goal_task_creation_command(
        handoff_task_definition(),
        goal_spec_draft(goal_spec_with_handoff(), true),
    ))
    .await
    .expect("the goal task is created");
    fx
}

/// Settles one run and answers what it sent, without settling the task.
async fn drive_run(fx: &Fixture, scope: &AgentRunScope) -> AgentRunStatus {
    let mut run = fx.run_at(scope);
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
    fx.dispatcher
        .drive(&mut run, &fx.router, fx.now())
        .await
        .expect("the dispatcher drives");
    run.state()
        .expect("the state reads")
        .status()
        .expect("the run exists")
}

/// The source hands its task over and then stops, before the target has
/// answered. When the target refuses, the task gets the stopped run back as
/// its assignment, with nothing left to move it.
#[tokio::test]
async fn a_source_run_that_had_already_stopped_ends_its_task() {
    let mut fx = handoff_world(ScriptedDispatcher::new().with_turn(handoff_turn()), true).await;
    let mut status = AgentRunStatus::Accepted;
    for _round in 0..8 {
        status = drive_run(&fx, &run_scope()).await;
        if status == AgentRunStatus::WaitingForReconciliation {
            break;
        }
    }
    assert_eq!(status, AgentRunStatus::WaitingForReconciliation);

    // A person gives up on the send, and the source run fails.
    resolve_open_checkpoint(&fx, AgentReconciliationDecision::AbandonAndFail).await;
    for _round in 0..4 {
        settle_run(&fx, &run_scope())
            .await
            .expect("the run settles");
    }
    let run = fx.run_snapshot().await.expect("the run exists");
    let Some(AgentRunTerminalReason::EffectFailed { code, reason, .. }) = run.terminal_reason
    else {
        panic!("the source run failed on its send");
    };
    assert_eq!(code, "reconciliation-abandoned");

    // The task is between the two: the target's run is offered, not accepted,
    // and nobody is asked.
    let task = fx.task_snapshot().await;
    let offered = task.assignment.expect("the target's run is offered");
    assert_eq!(offered.generation, generation(2));
    assert_eq!(offered.status, AgentAssignmentStatus::Offered);
    assert_eq!(
        task.handoff.expect("the transfer is recorded").status,
        AgentTaskHandoffStatus::Initiated
    );
    assert_never_asked(&state_of(&fx).await, "in the middle of a handoff");

    // The target's run refuses, and the task takes the source's back.
    twist(&mut fx, Twist::RefuseAssignment(handoff_target_run_scope()));
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let task = fx.task_snapshot().await;
    assert!(matches!(
        task.handoff.expect("the transfer is recorded").status,
        AgentTaskHandoffStatus::Refused { .. }
    ));
    assert_eq!(
        task.assignment
            .map(|assignment| (assignment.generation, assignment.status)),
        Some((generation(1), AgentAssignmentStatus::Accepted)),
        "the stopped run is the task's run again"
    );
    assert_eq!(task.outstanding_escrow, 0);

    converge(&fx).await;
    assert_eq!(asks(&state_of(&fx).await, generation(2)), 0);
    assert_ended_once(
        &fx,
        AgentTaskStatus::Failed,
        run_failed(
            &run_scope(),
            "effect-failed",
            Some("reconciliation-abandoned"),
            reason,
        ),
        generation(1),
    )
    .await;
    assert_eq!(
        task_of(&fx)
            .await
            .goal_state
            .expect("the goal is on record")
            .status(),
        AgentGoalStatus::Failed,
        "the goal the task holds ends with it"
    );
}

/// The target's run fails while the source's still holds its budget. The
/// ledger is not closed, so nobody is asked until the source returns it.
#[tokio::test]
async fn a_handed_off_task_asks_only_after_both_runs_return_their_budget() {
    let fx = handoff_world(
        ScriptedDispatcher::new()
            .with_turn(handoff_turn())
            .with_turn(calling(TOOL, json!({ "n": 1 })))
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
        false,
    )
    .await;
    let target = handoff_target_run_scope();

    // The transfer: the target accepts, and the source ends handed off. The
    // source is not driven again, so it keeps its budget.
    let mut handed_off = false;
    for _round in 0..16 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        let source = fx.run_snapshot().await.expect("the source run exists");
        if source.status == AgentRunStatus::HandedOff {
            handed_off = true;
            break;
        }
        drive_run(&fx, &run_scope()).await;
    }
    assert!(handed_off, "the source run handed its task over");

    // The target fails and returns its budget.
    for _round in 0..12 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        drive_run(&fx, &target).await;
        assert_never_asked(&state_of(&fx).await, "while the source held its budget");
    }
    let mut failed = fx.run_at(&target);
    failed.recover(fx.now()).await.expect("the target recovers");
    assert_eq!(
        failed.state().expect("the state reads").status(),
        Some(AgentRunStatus::Failed)
    );
    let task = fx.task_snapshot().await;
    assert_eq!(task.status, AgentTaskStatus::InProgress);
    assert_eq!(
        task.assignment
            .map(|assignment| (assignment.generation, assignment.status)),
        Some((generation(2), AgentAssignmentStatus::Accepted))
    );
    assert_eq!(
        task.outstanding_escrow, 1,
        "only the source's budget is out"
    );

    // The source returns its budget, and the target is asked.
    converge(&fx).await;
    assert_eq!(asks(&state_of(&fx).await, generation(1)), 0);
    assert_ended_once(
        &fx,
        AgentTaskStatus::Failed,
        run_failed(&target, "effect-failed", Some("tool-unavailable"), None),
        generation(2),
    )
    .await;
}

// --- cancelled, repaired and mixed-build records ---------------------------

/// Somebody cancels the run itself. The task is cancelled, not completed and
/// not failed, and the goal it holds with it.
#[tokio::test]
async fn a_run_cancelled_directly_cancels_its_task() {
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(proposing()));
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec(), true),
    ))
    .await
    .expect("the goal task is created");

    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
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
    .expect("the cancel applies");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Cancelling,
        "the run still waits for its call"
    );
    assert_never_asked(&state_of(&fx).await, "while its run wound down");

    end_the_run(&fx).await;
    converge(&fx).await;
    assert_ended_once(
        &fx,
        AgentTaskStatus::Cancelled,
        cancelled(AGENT_RUN_CANCELLED_REASON),
        generation(1),
    )
    .await;
    assert_eq!(
        history_count(&fx, AgentTaskHistoryKind::CancellationRequested).await,
        1
    );
    assert_eq!(
        task_of(&fx)
            .await
            .goal_state
            .expect("the goal is on record")
            .status(),
        AgentGoalStatus::Cancelled
    );
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(
        run.terminal_reason,
        Some(AgentRunTerminalReason::CancellationRequested {
            reason: "operator stopped the run".to_string()
        }),
        "the run's own reason stands"
    );
}

/// An answer that says the run is cancelled, or still winding down, cancels
/// the task: none of them is a failure.
#[tokio::test]
async fn an_answer_from_a_cancelled_run_is_never_a_failure() {
    for status in [
        AgentRunStatus::Cancelled,
        AgentRunStatus::Cancelling,
        AgentRunStatus::WaitingForReconciliation,
    ] {
        let mut fx = failing_fixture();
        twist(
            &mut fx,
            Twist::Receipt(Box::new(move |receipt| receipt.status = status)),
        );
        start(&fx).await;
        end_the_run(&fx).await;
        converge(&fx).await;
        assert_ended_once(
            &fx,
            AgentTaskStatus::Cancelled,
            cancelled(AGENT_RUN_CANCELLED_REASON),
            generation(1),
        )
        .await;
    }
}

/// Takes the ask out of the stored journal, which is the record an earlier
/// build leaves: the run ended, its budget came back, and nothing was asked.
async fn forget_the_ask(fx: &Fixture) {
    let id = task_scope().persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the store loads")
        .expect("the record exists");
    let operation = run_outcome_operation_id(&task_scope(), generation(1)).expect("derives");
    let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
    encoded["journal"]["pending"]
        .as_array_mut()
        .expect("the journal holds what it owes")
        .retain(|entry| !entry.to_string().contains(operation.as_str()));
    let state = serde_json::from_value(encoded).expect("the rewritten state decodes");
    fx.tasks
        .compare_and_set(&id, record.revision, state)
        .await
        .expect("the rewrite lands");
}

#[tokio::test]
async fn a_task_an_earlier_build_left_stuck_is_repaired() {
    let fx = failing_fixture();
    start(&fx).await;
    end_the_run(&fx).await;
    forget_the_ask(&fx).await;
    assert_never_asked(&state_of(&fx).await, "by the earlier build");
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::InProgress);

    converge(&fx).await;
    assert_run_failed(&fx, "effect-failed", Some("tool-unavailable")).await;
}

/// A run replica that predates the report leaves it out of its answer.
#[tokio::test]
async fn an_answer_without_an_end_is_unreported() {
    let mut fx = failing_fixture();
    twist(
        &mut fx,
        Twist::Receipt(Box::new(|receipt| {
            assert!(receipt.end.is_some(), "there was a report to leave out");
            receipt.end = None;
        })),
    );
    start(&fx).await;
    end_the_run(&fx).await;
    converge(&fx).await;
    assert_run_failed(&fx, AGENT_RUN_END_UNREPORTED_CODE, None).await;
}

/// The run took the ask, so it has ended, and its answer never changes. A
/// receipt nobody can read ends the task too, rather than leave it open.
#[tokio::test]
async fn an_answer_nobody_can_read_is_unreported() {
    let mut fx = failing_fixture();
    twist(&mut fx, Twist::EmptyReceipt);
    start(&fx).await;
    end_the_run(&fx).await;
    converge(&fx).await;
    assert_run_failed(&fx, AGENT_RUN_END_UNREPORTED_CODE, None).await;
}

/// The run's codes come from another record, so the task cuts them to its own
/// bound, at a character. The decision that failed the call is kept as it is.
#[tokio::test]
async fn the_runs_codes_are_recorded_bounded() {
    let decided = AgentFailureReason::definitive("egress-denied");
    let mut fx = failing_fixture();
    let answered = decided.clone();
    twist(
        &mut fx,
        Twist::Receipt(Box::new(move |receipt| {
            let end = receipt.end.as_mut().expect("the run reports its end");
            end.code = "c".repeat(AGENT_TASK_DETAIL_MAX_LENGTH + 1);
            end.cause = Some(format!(
                "x{}",
                "\u{e9}".repeat(AGENT_TASK_DETAIL_MAX_LENGTH)
            ));
            end.reason = Some(answered.clone());
        })),
    );
    start(&fx).await;
    end_the_run(&fx).await;
    converge(&fx).await;
    let cause = format!(
        "x{}",
        "\u{e9}".repeat((AGENT_TASK_DETAIL_MAX_LENGTH - 1) / 2)
    );
    assert_ended_once(
        &fx,
        AgentTaskStatus::Failed,
        run_failed(
            &run_scope(),
            &"c".repeat(AGENT_TASK_DETAIL_MAX_LENGTH),
            Some(&cause),
            Some(decided),
        ),
        generation(1),
    )
    .await;
}

/// The settle pass that delivers the ask writes twice: the answer, then the
/// end. Loses the second, so the record is the one an older task replica
/// leaves: answered, and not acted on.
async fn answer_without_acting(fx: &Fixture) {
    fx.tasks.crash_at(2, CrashPoint::BeforeWrite);
    fx.settle_task_at(&task_scope())
        .await
        .expect_err("the second write is lost");
    fx.tasks.assert_crash_fired(2, CrashPoint::BeforeWrite);
    fx.tasks.survive();
    let state = state_of(fx).await;
    assert_eq!(
        asks_in(&state, "settled", generation(1)),
        1,
        "the answer is on record"
    );
    assert_eq!(
        state.task().expect("the task exists").status,
        AgentTaskStatus::InProgress,
        "and nothing was done with it"
    );
}

#[tokio::test]
async fn an_answer_settled_by_an_older_replica_is_acted_on() {
    let fx = failing_fixture();
    start(&fx).await;
    end_the_run_and_owe_the_ask(&fx).await;
    answer_without_acting(&fx).await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the next pass settles");
    assert_eq!(
        fx.task_snapshot().await.status,
        AgentTaskStatus::Failed,
        "the next pass ends the task"
    );
    converge(&fx).await;
    assert_run_failed(&fx, "effect-failed", Some("tool-unavailable")).await;
}

/// The run's record is gone, so its address answers that it was never
/// assigned. That is final, and the task ends with the refusal's code.
#[tokio::test]
async fn a_missing_run_record_ends_the_task() {
    let mut fx = failing_fixture();
    let elsewhere = InProcessRunEntityTransport::new(
        RunStore::new(),
        InMemoryAgentRunEffectSink::new(),
        fx.router.clone(),
        fx.clock.clone(),
    );
    twist(&mut fx, Twist::AskTo(Box::new(elsewhere.clone())));
    start(&fx).await;
    end_the_run(&fx).await;
    converge(&fx).await;
    assert_eq!(elsewhere.acceptances(), 1, "the empty store was asked");
    assert_run_failed(&fx, "run-cancel-unassigned", None).await;
}

/// Creates the task and drives it to its end, whatever fails on the way.
async fn run_the_flow(fx: &Fixture) -> Result<(), String> {
    fx.create_task().await;
    fx.pump().await?;
    converge_with(fx, &run_scope()).await
}

/// The owner of the task is lost at each of its writes in turn, before and
/// after the write lands. Each recovers to the same record, with one ask and
/// one end.
#[tokio::test]
async fn a_crash_at_any_task_write_converges() {
    let reference = failing_fixture();
    reference.instantiate_agent().await;
    reference.tasks.reset_writes();
    run_the_flow(&reference).await.expect("the flow converges");
    let writes = reference.tasks.writes();
    let expected = without_times(&task_of(&reference).await);
    assert_run_failed(&reference, "effect-failed", Some("tool-unavailable")).await;

    let fired = Arc::new(AtomicUsize::new(0));
    sweep_crash_points(writes, |nth, point| {
        let expected = expected.clone();
        let fired = fired.clone();
        async move {
            let fx = failing_fixture();
            fx.instantiate_agent().await;
            fx.tasks.crash_at(nth, point);
            // The owner is lost mid-flow; a fresh one picks the record up.
            for _attempt in 0..3 {
                let _ = run_the_flow(&fx).await;
            }
            fx.tasks.assert_crash_fired(nth, point);
            fired.fetch_add(1, Ordering::SeqCst);
            fx.tasks.survive();
            run_the_flow(&fx)
                .await
                .unwrap_or_else(|error| panic!("{point:?} at write {nth}: {error}"));
            assert_eq!(
                without_times(&task_of(&fx).await),
                expected,
                "{point:?} at write {nth}"
            );
            assert_eq!(
                asks(&state_of(&fx).await, generation(1)),
                1,
                "{point:?} at write {nth}: one ask"
            );
            assert_eq!(
                history_count(&fx, AgentTaskHistoryKind::Terminated).await,
                1,
                "{point:?} at write {nth}: one end"
            );
        }
    })
    .await;
    assert_eq!(fired.load(Ordering::SeqCst), writes * 2);
}

// --- other reasons win -----------------------------------------------------

/// The goal's deadline passes while the ask is out. The goal's own decision
/// is read first, so its reason is the one the task keeps.
#[tokio::test]
async fn a_passed_goal_deadline_keeps_its_reason() {
    let fx = failing_fixture();
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.deadline = Some(AgentTimestampMillis::new(5_000));
    fx.apply_task_command(goal_task_creation_command(
        task_definition(),
        goal_spec_draft(spec, true),
    ))
    .await
    .expect("the goal task is created");
    end_the_run_and_owe_the_ask(&fx).await;
    assert!(fx.clock.load(Ordering::SeqCst) < 5_000);

    fx.clock.store(6_000, Ordering::SeqCst);
    converge(&fx).await;
    assert_ended_once(
        &fx,
        AgentTaskStatus::Cancelled,
        cancelled("goal-deadline-expired"),
        generation(1),
    )
    .await;
}

#[tokio::test]
async fn a_terminated_agent_keeps_its_reason() {
    let fx = failing_fixture();
    start(&fx).await;
    end_the_run_and_owe_the_ask(&fx).await;

    fx.terminate_agent().await;
    converge(&fx).await;
    assert_ended_once(
        &fx,
        AgentTaskStatus::Cancelled,
        cancelled("agent-terminated"),
        generation(1),
    )
    .await;
}

/// A person cancels the task in each gap between the ask and its end: while
/// the ask is out, while its answer is on the way back, and once the answer
/// is on record. Their reason is the one the task keeps, and it ends once.
#[tokio::test]
async fn a_cancel_between_the_ask_and_the_answer_keeps_its_reason() {
    // The ask is out.
    let fx = failing_fixture();
    start(&fx).await;
    end_the_run_and_owe_the_ask(&fx).await;
    fx.apply_task_command(operator_cancel())
        .await
        .expect("the cancel applies");
    assert_operator_ended(&fx).await;

    // The answer is on the way back when another replica cancels.
    let mut fx = failing_fixture();
    start(&fx).await;
    end_the_run_and_owe_the_ask(&fx).await;
    let cancel = another_replica(&fx, |mut replica, router, now| async move {
        replica.recover(now).await.expect("the replica recovers");
        replica
            .apply(operator_cancel(), &router, now)
            .await
            .expect("the cancel applies");
    });
    twist(&mut fx, Twist::AfterAnswer(Mutex::new(Some(cancel))));
    fx.settle_task_at(&task_scope())
        .await
        .expect_err("the pass that was overtaken loses its write");
    assert_eq!(
        fx.task_snapshot().await.terminal_reason,
        Some(cancelled("operator"))
    );
    assert_operator_ended(&fx).await;

    // The answer is on record and not acted on yet.
    let fx = failing_fixture();
    start(&fx).await;
    end_the_run_and_owe_the_ask(&fx).await;
    answer_without_acting(&fx).await;
    fx.apply_task_command(operator_cancel())
        .await
        .expect("the cancel applies");
    assert_operator_ended(&fx).await;
}

async fn assert_operator_ended(fx: &Fixture) {
    converge(fx).await;
    assert_ended_once(
        fx,
        AgentTaskStatus::Cancelled,
        cancelled("operator"),
        generation(1),
    )
    .await;
}

// --- a history sink that fails ---------------------------------------------

/// The fixture's history, refusing every append from the `fail_from`th on
/// until it is restored. Zero refuses nothing.
#[derive(Clone)]
struct FailingSink {
    inner: InMemoryAgentTaskHistoryStore,
    appends: Arc<AtomicUsize>,
    fail_from: Arc<AtomicUsize>,
}

impl FailingSink {
    fn over(fx: &Fixture, fail_from: usize) -> Self {
        Self {
            inner: fx.history.clone(),
            appends: Arc::new(AtomicUsize::new(0)),
            fail_from: Arc::new(AtomicUsize::new(fail_from)),
        }
    }

    fn error() -> AgentTaskError {
        AgentTaskError::Persistence(DurableError::store(
            "failing-sink",
            "the history sink is down",
        ))
    }
}

impl AgentTaskHistoryStore for FailingSink {
    fn backend_name(&self) -> &'static str {
        "failing-sink"
    }

    fn append<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        entry: &'a AgentTaskHistoryEntry,
    ) -> AgentTaskHistoryFuture<'a, ()> {
        let nth = self.appends.fetch_add(1, Ordering::SeqCst) + 1;
        let fail_from = self.fail_from.load(Ordering::SeqCst);
        if fail_from != 0 && nth >= fail_from {
            return Box::pin(async { Err(Self::error()) });
        }
        self.inner.append(scope, entry)
    }

    fn read<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        cursor: AgentTaskHistoryCursor,
    ) -> AgentTaskHistoryFuture<'a, AgentTaskHistoryPage> {
        self.inner.read(scope, cursor)
    }
}

/// A fixture whose every task entity flushes to `sink`, the ones a delivered
/// exchange reaches included.
async fn world_over_the_sink(fail_from: usize) -> (Fixture, FailingSink) {
    let mut fx = failing_fixture();
    let sink = FailingSink::over(&fx, fail_from);
    let tasks = InProcessTaskEntityTransport::new(
        fx.tasks.clone(),
        fx.agents.clone(),
        sink.clone(),
        fx.router.clone(),
        fx.clock.clone(),
    );
    fx.router = fx
        .router
        .clone()
        .with_route(AgentEntityClass::Task, Arc::new(tasks));
    fx.instantiate_agent().await;
    (fx, sink)
}

/// Creates the goal task and gives the task and its run twenty rounds over
/// the sink, whatever fails. Returns the codes of the task passes that failed.
async fn drive_over_the_sink(fx: &Fixture, sink: &FailingSink) -> Vec<&'static str> {
    let mut failed = Vec::new();
    let mut task = task_over(fx, sink.clone());
    task.recover(fx.now()).await.expect("the task recovers");
    let create = goal_task_creation_command(task_definition(), goal_spec_draft(goal_spec(), true));
    if let Err(error) = task.apply(create, &fx.router, fx.now()).await {
        failed.push(error.code());
    }
    for _round in 0..20 {
        let mut task = task_over(fx, sink.clone());
        task.recover(fx.now()).await.expect("the task recovers");
        if let Err(error) = task.settle_side_effects(&fx.router, fx.now()).await {
            failed.push(error.code());
        }
        let mut run = fx.run();
        if run.recover(fx.now()).await.is_err() {
            continue;
        }
        let _ = run.settle_side_effects(&fx.router, fx.now()).await;
        let _ = fx.dispatcher.drive(&mut run, &fx.router, fx.now()).await;
    }
    failed
}

/// The sink goes down at each append in turn and stays down. A pass that
/// can't flush fails with the sink's error before it delivers the ask, so the
/// task ends only once everything before its end is flushed. Nothing is half
/// written, and when the sink is back the record and the history are the ones
/// a healthy sink gives.
#[tokio::test]
async fn a_failing_history_sink_delays_the_end_and_loses_nothing() {
    let (healthy, sink) = world_over_the_sink(0).await;
    assert!(drive_over_the_sink(&healthy, &sink).await.is_empty());
    assert_run_failed(&healthy, "effect-failed", Some("tool-unavailable")).await;
    let expected = without_times(&task_of(&healthy).await);
    let rows = |entries: Vec<AgentTaskHistoryEntry>| {
        entries
            .into_iter()
            .map(|entry| (entry.sequence, entry.kind, entry.status, entry.detail))
            .collect::<Vec<_>>()
    };
    let expected_rows = rows(history_of(&healthy).await);
    let ends_at = expected_rows
        .iter()
        .position(|(_, kind, ..)| *kind == AgentTaskHistoryKind::Terminated)
        .expect("the task ended")
        + 1;
    assert!(ends_at > 1 && ends_at < expected_rows.len());

    for down_from in 1..=expected_rows.len() {
        let (fx, sink) = world_over_the_sink(down_from).await;
        let failed = drive_over_the_sink(&fx, &sink).await;
        assert!(
            !failed.is_empty()
                && failed
                    .iter()
                    .all(|code| *code == FailingSink::error().code()),
            "down from append {down_from}: the passes fail with the sink's error, got {failed:?}"
        );
        // Whole either way: still open, or ended with its history still owed.
        let state = state_of(&fx).await;
        let task = state.task().expect("the task exists");
        let owed = rows(state.pending_history().to_vec());
        let flushed = rows(history_of(&fx).await);
        assert_eq!(flushed.len(), down_from - 1);
        if down_from < ends_at {
            assert!(
                !task.status.is_terminal() && task.terminal_reason.is_none(),
                "down from append {down_from}: the end waits"
            );
        } else {
            assert_eq!(task.status, AgentTaskStatus::Failed);
            // An entry the sink took can still be owed: the pass fails before
            // it clears any, and the next append of it changes nothing.
            let kept: BTreeSet<_> = flushed.iter().chain(&owed).cloned().collect();
            assert_eq!(
                kept.into_iter().collect::<Vec<_>>(),
                expected_rows,
                "down from append {down_from}: the whole history is flushed or owed"
            );
        }

        sink.fail_from.store(0, Ordering::SeqCst);
        assert!(drive_over_the_sink(&fx, &sink).await.is_empty());
        assert_eq!(
            without_times(&task_of(&fx).await),
            expected,
            "down from append {down_from}"
        );
        assert_eq!(
            rows(history_of(&fx).await),
            expected_rows,
            "down from append {down_from}"
        );
        assert_run_failed(&fx, "effect-failed", Some("tool-unavailable")).await;
    }
}

/// Two replicas settle the task at once. One is overtaken while the answer is
/// on its way back, by a whole pass of the other; then one is overtaken at
/// the very write that ends the task. The overtaken pass fails, and the task
/// ends once.
#[tokio::test]
async fn a_conflicting_writer_leaves_one_end() {
    let mut fx = failing_fixture();
    start(&fx).await;
    end_the_run_and_owe_the_ask(&fx).await;
    let settle = another_replica(&fx, |mut replica, router, now| async move {
        replica
            .settle_side_effects(&router, now)
            .await
            .expect("the other replica settles");
    });
    twist(&mut fx, Twist::AfterAnswer(Mutex::new(Some(settle))));
    fx.settle_task_at(&task_scope())
        .await
        .expect_err("the pass that was overtaken loses its write");
    assert_eq!(
        fx.task_snapshot().await.status,
        AgentTaskStatus::Failed,
        "the other replica ended the task"
    );
    converge(&fx).await;
    assert_run_failed(&fx, "effect-failed", Some("tool-unavailable")).await;

    let fx = failing_fixture();
    start(&fx).await;
    end_the_run_and_owe_the_ask(&fx).await;
    fx.tasks.crash_at(2, CrashPoint::ConflictBeforeWrite);
    fx.settle_task_at(&task_scope())
        .await
        .expect_err("the write that ends the task is overtaken");
    fx.tasks
        .assert_crash_fired(2, CrashPoint::ConflictBeforeWrite);
    fx.tasks.survive();
    assert_eq!(
        fx.task_snapshot().await.status,
        AgentTaskStatus::InProgress,
        "nothing of the lost write is on record"
    );
    converge(&fx).await;
    assert_run_failed(&fx, "effect-failed", Some("tool-unavailable")).await;
}

// --- what is left alone ----------------------------------------------------

/// The ask is a real cancel, so a live run must never get it. The run calls a
/// tool and then proposes; the task settles between every two steps.
#[tokio::test]
async fn a_live_run_is_never_asked() {
    let fx = Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })))
            .with_turn(proposing())
            .with_tool_result(TOOL, inline(json!({ "found": true }))),
    );
    start(&fx).await;
    let mut live_passes = 0;
    for _round in 0..32 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        assert_never_asked(&state_of(&fx).await, "on a settle pass");
        let task = fx.task_snapshot().await;
        if task.status.is_terminal() {
            break;
        }
        assert_eq!(task.outstanding_escrow, 1, "the run holds its budget");
        live_passes += 1;
        drive_run(&fx, &run_scope()).await;
        assert_never_asked(&state_of(&fx).await, "after the run moved");
    }
    assert!(live_passes >= 3, "the task settled beside a live run");
    converge(&fx).await;
    assert_never_asked(&state_of(&fx).await, "after the task completed");
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::Completed);
    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Completed
    );
}

/// A recurring goal's work is its epochs. Its control task can have a run of
/// its own too, and when that run fails the goal goes on: ending the task
/// would retire the gate that admits epochs.
#[tokio::test]
async fn a_continuous_root_whose_own_run_failed_keeps_admitting_epochs() {
    let fx = Fixture::new(
        ScriptedDispatcher::new()
            .with_turn(calling(TOOL, json!({ "n": 1 })))
            .with_turn(proposing())
            .with_turn(proposing())
            .with_tool_failure(TOOL, "tool-unavailable", "the tool is down"),
    );
    fx.instantiate_agent().await;
    fx.create_continuous_task().await;
    end_the_run(&fx).await;
    assert_eq!(
        fx.run_snapshot().await.expect("the run exists").status,
        AgentRunStatus::Failed,
        "the root's own run failed"
    );

    for due in [5, 65_000] {
        converge(&fx).await;
        assert_never_asked(&state_of(&fx).await, "on a continuous root");
        let root = fx.task_snapshot().await;
        assert_eq!(root.status, AgentTaskStatus::InProgress);
        assert_eq!(root.outstanding_escrow, 0, "no epoch is out");

        let binding = scheduled_wake_binding(due, rakka_agent::ScheduleRevision::INITIAL);
        fx.apply_task_command(wake_admission_command(binding.clone()).expect("derives"))
            .await
            .expect("the wake is delivered");
        assert_eq!(
            fx.task_snapshot().await.outstanding_escrow,
            1,
            "the wake due at {due} admitted an epoch"
        );
        let (epoch, epoch_run) = epoch_scopes_for(binding.wake_id());
        fx.pump_epoch(&epoch, &epoch_run)
            .await
            .expect("the epoch runs to its end");
        assert_eq!(
            fx.task_snapshot().await.outstanding_escrow,
            0,
            "the epoch came home"
        );
    }
}

/// A goal parked for budget waits for a person, so its task stays open when
/// the run that spent the budget ends. The task may ask; it does nothing with
/// the answer, and later passes write nothing.
#[tokio::test]
async fn a_task_whose_goal_waits_for_budget_stays_open() {
    for action in [
        AgentGoalExhaustionAction::Park,
        AgentGoalExhaustionAction::Escalate,
    ] {
        let fx = Fixture::new(ScriptedDispatcher::new());
        fx.instantiate_agent().await;
        let mut spec = goal_spec();
        spec.allocation = AgentBudgetAllocation {
            loop_iterations: Some(3),
            ..AgentBudgetAllocation::unbounded()
        };
        spec.exhaustion.default = action;
        spec.escalation = Some(
            rakka_agent::AgentPolicyRef::new("page-the-owner").expect("the policy ref is valid"),
        );
        fx.apply_task_command(goal_task_creation_command(
            task_definition().with_budgets(AgentBudgetCeilings {
                max_loop_iterations: Some(10),
                ..AgentBudgetCeilings::unbounded()
            }),
            goal_spec_draft(spec, true),
        ))
        .await
        .expect("the goal task is created");
        end_the_run(&fx).await;
        converge(&fx).await;

        let task = task_of(&fx).await;
        let goal = task.goal_state.as_deref().expect("the goal is on record");
        assert_eq!(goal.status(), AgentGoalStatus::Waiting);
        assert!(
            matches!(
                goal.wait(),
                Some(
                    AgentGoalWaitReason::BudgetExhausted { .. }
                        | AgentGoalWaitReason::Escalated { .. }
                )
            ),
            "{action:?}: the goal waits for budget, got {:?}",
            goal.wait()
        );
        assert_eq!(task.status, AgentTaskStatus::InProgress);
        assert!(task.terminal_reason.is_none() && task.cancellation.is_none());
        assert_eq!(
            task.assignment.map(|assignment| assignment.generation),
            Some(generation(1))
        );

        fx.tasks.reset_writes();
        for _pass in 0..3 {
            fx.settle_task_at(&task_scope())
                .await
                .expect("the task settles");
        }
        assert_eq!(fx.tasks.writes(), 0, "{action:?}: nothing more is written");
    }
}
