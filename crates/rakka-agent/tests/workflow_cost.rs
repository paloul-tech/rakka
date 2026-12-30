//! A workflow's model usage is charged to the run that called it (issue
//! #308).
//!
//! A run's token and cost totals used to grow only with its own model turns,
//! so a run capped at one dollar could spend more through a workflow. The host
//! can now send what the workflow's model calls used with its outcome, and the
//! run is charged for it in the transition that records the outcome.
//!
//! Every entity is rebuilt from its store on every call, so each step below is
//! already a restart.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::{
    delegation_config_with_fan_in, goal_spec_draft, goal_spec_with_workflow,
    goal_task_creation_command, run_scope, task_definition, task_scope, workflow_tool_descriptor,
    Fixture, FAN_IN_TOOL, TENANT, WORKFLOW_TOOL,
};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    assemble_agent_goal_view, child_workflow_run_id, load_agent_run_state, load_agent_task_state,
    AgentBudgetAllocation, AgentBudgetCeilings, AgentBudgetConsumption, AgentBudgetDimension,
    AgentDispatchFuture, AgentFanInPolicy, AgentGoalId, AgentModelTurn, AgentModelUsage,
    AgentOperationId, AgentOperationKind, AgentRun, AgentRunEffect, AgentRunEffectKind,
    AgentRunEffectOutcome, AgentRunEntityCommand, AgentRunEntityReply, AgentRunScope,
    AgentRunStatus, AgentRunTerminalReason, AgentRunWorkflowConfig, AgentSchemaPolicy,
    AgentTaskContent, AgentTaskDefinition, AgentToolCallId, AgentToolCallRequest, AgentToolId,
    AgentWorkflowChildResult, AgentWorkflowInvocationId, AgentWorkflowInvocationRecord,
    AgentWorkflowInvocationStatus, AgentWorkflowStartExecutor, AgentWorkflowStartFinding,
    AgentWorkflowTerminalStatus, TenantId, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{AgentEphemeralCredential, AgentTimestampMillis};
use serde_json::json;

/// What each of the run's own model turns bills: 15 tokens, 3 in cost.
const TURN: AgentModelUsage = AgentModelUsage {
    input_tokens: 10,
    output_tokens: 5,
    cost_micros: 3,
    cached_input_tokens: None,
    reasoning_tokens: None,
};

/// What a workflow's model calls used: 1,200 tokens, 500 in cost.
const WORKFLOW: AgentModelUsage = AgentModelUsage {
    input_tokens: 1_000,
    output_tokens: 200,
    cost_micros: 500,
    cached_input_tokens: Some(40),
    reasoning_tokens: None,
};

/// The compiled workflows' side: it starts every run it is asked for.
struct Workflows;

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

fn call(id: &str, tool: &str, arguments: serde_json::Value) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new(id).expect("the call id is valid"),
        AgentToolId::new(tool).expect("the tool id is valid"),
        arguments,
    )
    .expect("the tool call is bounded")
}

/// A run under `definition` whose first turn starts `workflows` workflows,
/// and awaits them when `awaited` is set, and whose second turn proposes its
/// result. Driven until it waits or ends. The descriptor supports no cancel,
/// so a run's end never waits for one.
async fn calling(
    workflows: usize,
    awaited: Option<AgentFanInPolicy>,
    definition: AgentTaskDefinition,
) -> Fixture {
    let fx = created(workflows, awaited, definition).await;
    fx.pump().await.expect("the loop comes to rest");
    fx
}

/// [`calling`], with nothing driven yet but the task's own creation.
async fn created(
    workflows: usize,
    awaited: Option<AgentFanInPolicy>,
    definition: AgentTaskDefinition,
) -> Fixture {
    let mut first = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Starting the refund.")
        .with_usage(TURN);
    for index in 0..workflows {
        first = first.with_tool_call(call(
            &format!("invoke-{index}"),
            WORKFLOW_TOOL,
            json!({ "order": "o-1" }),
        ));
    }
    if awaited.is_some() {
        first = first.with_tool_call(call("await-1", FAN_IN_TOOL, json!({})));
    }
    let last = AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Refunded.")
        .with_usage(TURN)
        .with_proposal(
            AgentTaskContent::inline(json!({ "answer": "refunded" }))
                .expect("the proposal is inline-bounded"),
        );
    let fx = Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn(first)
                .with_turn(last),
        )
        .with_workflow_start_executor(Arc::new(Workflows)),
    )
    .with_delegation(delegation_config_with_fan_in())
    .with_workflow_tools(
        AgentRunWorkflowConfig::new()
            .with_descriptor(workflow_tool_descriptor())
            .expect("the workflow configuration accepts the descriptor"),
    );
    fx.instantiate_agent().await;
    fx.apply_task_command(goal_task_creation_command(
        definition,
        goal_spec_draft(goal_spec_with_workflow(awaited), true),
    ))
    .await
    .expect("the goal task creates");
    fx
}

/// Answers the run's one call of `kind`, and no other: with `outcome`, or as
/// the dispatcher would when there is none.
async fn answer(fx: &Fixture, kind: AgentRunEffectKind, outcome: Option<AgentRunEffectOutcome>) {
    let effect = run_of(fx)
        .await
        .loop_state
        .effects()
        .iter()
        .find(|effect| effect.kind() == kind)
        .cloned()
        .expect("the run holds the call");
    let outcome = match outcome {
        Some(outcome) => outcome,
        None => Box::pin(fx.dispatcher.answer(&effect)).await,
    };
    let command = AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect
            .result_operation_id(&run_scope())
            .expect("the operation id derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: effect.attempts.saturating_add(1),
        fence: 0,
        outcome: Box::new(outcome),
    };
    assert_applied(&apply(fx, command).await);
}

/// The fixture's task, with a cost limit alone.
fn capped_at(max_cost_micros: u64) -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings {
        max_cost_micros: Some(max_cost_micros),
        ..AgentBudgetCeilings::unbounded()
    })
}

async fn run_of(fx: &Fixture) -> AgentRun {
    load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run's record reads")
        .expect("the run's record exists")
        .run()
        .expect("the run accepted its assignment")
        .clone()
}

/// The run's own spend: tokens and cost.
async fn spent(fx: &Fixture) -> (u64, u64) {
    let consumed = run_of(fx).await.loop_state.budget().consumption();
    (consumed.tokens, consumed.cost_micros)
}

/// What the task's ledger holds as spent by the runs that reported to it.
async fn task_spent(fx: &Fixture) -> AgentBudgetConsumption {
    *load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the task's record reads")
        .expect("the task's record exists")
        .task()
        .expect("the task was created")
        .escrow
        .consumed()
}

/// The invocations the run holds, in the order of their ids.
async fn invocations(fx: &Fixture) -> Vec<AgentWorkflowInvocationId> {
    run_of(fx)
        .await
        .loop_state
        .workflow_invocations()
        .keys()
        .cloned()
        .collect()
}

/// What the run recorded for `invocation`.
async fn recorded(
    fx: &Fixture,
    invocation: &AgentWorkflowInvocationId,
) -> AgentWorkflowChildResult {
    run_of(fx)
        .await
        .loop_state
        .workflow_invocation(invocation)
        .expect("the run holds the invocation")
        .result
        .clone()
        .expect("the outcome is recorded")
}

/// The host's report that `invocation`'s workflow ended in `status`, with no
/// usage.
fn outcome(
    invocation: &AgentWorkflowInvocationId,
    status: AgentWorkflowTerminalStatus,
) -> AgentRunEntityCommand {
    AgentRunEntityCommand::record_workflow_result(
        &TenantId::new(TENANT),
        invocation.clone(),
        child_workflow_run_id(invocation),
        status,
        None,
        None,
        None,
    )
    .expect("the command derives")
}

/// `command` under an operation id the run has never seen, as a re-send is
/// once the first has aged out of the operation log.
fn past_the_log(mut command: AgentRunEntityCommand) -> AgentRunEntityCommand {
    if let AgentRunEntityCommand::RecordWorkflowResult { operation_id, .. } = &mut command {
        *operation_id =
            AgentOperationId::new(AgentOperationKind::WorkflowResult, [TENANT, "past-the-log"])
                .expect("the operation id derives");
    }
    command
}

async fn apply(fx: &Fixture, command: AgentRunEntityCommand) -> AgentRunEntityReply {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .expect("the command is taken")
}

fn assert_applied(reply: &AgentRunEntityReply) {
    assert!(
        matches!(reply, AgentRunEntityReply::Applied { .. }),
        "{reply:?}"
    );
}

/// Proof 1. The run waits on the workflow, takes its usage with its outcome,
/// and reports it to its task with the rest of its spend. A workflow is no
/// model call of the run's own, so that count does not move.
#[tokio::test]
async fn an_awaited_workflows_usage_is_the_runs_and_reaches_its_task() {
    let fx = calling(1, Some(AgentFanInPolicy::All), task_definition()).await;
    assert_eq!(
        spent(&fx).await,
        (0, 0),
        "a turn is charged when it is recorded, once its await is over"
    );
    let invocation = invocations(&fx).await.remove(0);

    let reply = apply(
        &fx,
        outcome(&invocation, AgentWorkflowTerminalStatus::Completed).with_usage(WORKFLOW),
    )
    .await;
    assert_applied(&reply);
    fx.pump().await.expect("the loop comes to rest");

    let result = recorded(&fx, &invocation).await;
    assert_eq!(result.usage, Some(WORKFLOW));
    assert!(result.usage_charged);
    let run = run_of(&fx).await;
    assert_eq!(run.status, AgentRunStatus::Completed);
    assert_eq!(run.loop_state.budget().model_calls(), 2, "its two turns");
    assert_eq!(
        spent(&fx).await,
        (15 + 1_200 + 15, 3 + 500 + 3),
        "two turns and the workflow"
    );

    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let ledger = task_spent(&fx).await;
    assert_eq!((ledger.tokens, ledger.cost_micros), (1_230, 506));
}

/// Proof 1, for the other two ways a workflow ends. The provider billed the
/// calls it had made.
#[tokio::test]
async fn a_failed_or_cancelled_workflows_usage_is_charged_too() {
    for status in [
        AgentWorkflowTerminalStatus::Failed,
        AgentWorkflowTerminalStatus::Cancelled,
    ] {
        let fx = calling(1, Some(AgentFanInPolicy::All), task_definition()).await;
        let invocation = invocations(&fx).await.remove(0);
        assert_applied(&apply(&fx, outcome(&invocation, status).with_usage(WORKFLOW)).await);
        assert!(
            recorded(&fx, &invocation).await.usage_charged,
            "{status}: charged"
        );
        assert_eq!(spent(&fx).await.1, 503, "{status}: after one turn");
    }
}

/// Proof 2. A workflow takes the run past its cost limit. Its outcome is
/// recorded and the turn that awaited it completes, as a costly model turn's
/// does; the next model call is what is refused. The task has nothing more to
/// give, so the run ends out of budget. Without the usage the same run
/// completes.
#[tokio::test]
async fn a_usage_past_the_limit_refuses_the_next_model_call() {
    for (usage, ends) in [
        (None, AgentRunStatus::Completed),
        (Some(WORKFLOW), AgentRunStatus::Failed),
    ] {
        let fx = calling(1, Some(AgentFanInPolicy::All), capped_at(400)).await;
        let invocation = invocations(&fx).await.remove(0);
        let mut command = outcome(&invocation, AgentWorkflowTerminalStatus::Completed);
        if let Some(usage) = usage {
            command = command.with_usage(usage);
        }
        assert_applied(&apply(&fx, command).await);
        fx.pump().await.expect("the loop comes to rest");

        let run = run_of(&fx).await;
        assert_eq!(run.status, ends, "{usage:?}");
        if usage.is_none() {
            continue;
        }
        assert_eq!(run.loop_state.budget().model_calls(), 1, "no second call");
        match &run.terminal_reason {
            Some(AgentRunTerminalReason::BudgetExhausted { exhaustion }) => {
                assert_eq!(exhaustion.dimension, AgentBudgetDimension::Cost);
                assert_eq!((exhaustion.limit, exhaustion.consumed), (400, 503));
            }
            other => panic!("it ends out of budget, not {other:?}"),
        }
    }
}

/// Proof 2, where the task has more to give. The run asks for it as it would
/// after a costly turn, and goes on.
#[tokio::test]
async fn a_usage_past_the_limit_asks_the_task_for_more() {
    // The task holds 2,000 and gives each run 400 at a time.
    let definition = capped_at(2_000).with_run_allocation(AgentBudgetAllocation {
        cost_micros: Some(400),
        ..AgentBudgetAllocation::unbounded()
    });
    let fx = calling(1, Some(AgentFanInPolicy::All), definition).await;
    let held = |run: &AgentRun| run.loop_state.budget().allocation().cost_micros;
    assert_eq!(held(&run_of(&fx).await), Some(400));

    let invocation = invocations(&fx).await.remove(0);
    let report = outcome(&invocation, AgentWorkflowTerminalStatus::Completed).with_usage(WORKFLOW);
    assert_applied(&apply(&fx, report).await);
    fx.pump().await.expect("the loop comes to rest");

    let run = run_of(&fx).await;
    assert_eq!(run.status, AgentRunStatus::Completed);
    assert_eq!(run.loop_state.budget().top_ups(), 1, "it asked once");
    assert_eq!(held(&run), Some(800));
    assert_eq!(spent(&fx).await.1, 506);
}

/// A workflow can run although its start came back failed, its reply lost on
/// every attempt. The run then holds no workflow under that call, so a report
/// that arrives after is refused, and its usage is neither recorded nor
/// charged. A report that arrived before the start failed keeps its charge:
/// the workflow did run.
#[tokio::test]
async fn a_failed_start_refuses_a_later_usage_and_keeps_an_earlier_one() {
    for reported_first in [false, true] {
        let fx = created(1, Some(AgentFanInPolicy::All), task_definition()).await;
        answer(&fx, AgentRunEffectKind::ModelCall, None).await;
        let invocation = invocations(&fx).await.remove(0);
        let report =
            outcome(&invocation, AgentWorkflowTerminalStatus::Completed).with_usage(WORKFLOW);
        let lost = AgentRunEffectOutcome::exhausted("start-reply-lost", "no attempt answered");

        if reported_first {
            assert_applied(&apply(&fx, report).await);
            answer(&fx, AgentRunEffectKind::WorkflowStartCall, Some(lost)).await;
            assert!(recorded(&fx, &invocation).await.usage_charged);
        } else {
            answer(&fx, AgentRunEffectKind::WorkflowStartCall, Some(lost)).await;
            let mut run = fx.run();
            run.recover(fx.now()).await.expect("the run recovers");
            let refused = Box::pin(run.apply(report, &fx.router, fx.now()))
                .await
                .expect_err("the run owns no such workflow");
            assert_eq!(refused.code(), "workflow-result-not-owned");
        }
        let run = run_of(&fx).await;
        let cell = run
            .loop_state
            .workflow_invocation(&invocation)
            .expect("the run holds the invocation");
        assert!(
            matches!(cell.status, AgentWorkflowInvocationStatus::Failed { .. }),
            "{:?}",
            cell.status
        );
        assert_eq!(cell.result.is_some(), reported_first);

        fx.pump().await.expect("the loop comes to rest");
        assert_eq!(run_of(&fx).await.status, AgentRunStatus::Completed);
        assert_eq!(
            spent(&fx).await.1,
            if reported_first { 506 } else { 6 },
            "reported first: {reported_first}"
        );
    }
}

/// Proof 3. The first recorded outcome charges, once. A re-send answered from
/// the operation log charges nothing, and nor does one that reaches the
/// recorded outcome under another id, whatever usage it carries.
#[tokio::test]
async fn a_re_sent_outcome_charges_nothing() {
    let fx = calling(2, Some(AgentFanInPolicy::All), task_definition()).await;
    let invocation = invocations(&fx).await.remove(0);
    let command = outcome(&invocation, AgentWorkflowTerminalStatus::Completed).with_usage(WORKFLOW);
    assert_applied(&apply(&fx, command.clone()).await);
    let charged = spent(&fx).await;
    assert_eq!(charged, (1_200, 500), "the run still waits on the other");

    let doubled = AgentModelUsage {
        cost_micros: 1_000,
        ..WORKFLOW
    };
    for resend in [command.clone(), command.clone().with_usage(doubled)] {
        let reply = apply(&fx, resend).await;
        assert!(
            matches!(reply, AgentRunEntityReply::Duplicate { .. }),
            "{reply:?}"
        );
    }
    assert_applied(&apply(&fx, past_the_log(command.with_usage(doubled))).await);

    assert_eq!(spent(&fx).await, charged, "charged once");
    assert_eq!(recorded(&fx, &invocation).await.usage, Some(WORKFLOW));
}

/// Proof 3, where the first outcome carried no usage. The outcome is what is
/// recorded once, so a usage sent after it is too late.
#[tokio::test]
async fn a_usage_sent_after_the_outcome_is_not_charged() {
    let fx = calling(2, Some(AgentFanInPolicy::All), task_definition()).await;
    let invocation = invocations(&fx).await.remove(0);
    let bare = outcome(&invocation, AgentWorkflowTerminalStatus::Completed);
    assert_applied(&apply(&fx, bare.clone()).await);

    apply(&fx, bare.clone().with_usage(WORKFLOW)).await;
    apply(&fx, past_the_log(bare.with_usage(WORKFLOW))).await;

    assert_eq!(spent(&fx).await, (0, 0), "the run still waits on the other");
    let result = recorded(&fx, &invocation).await;
    assert_eq!((result.usage, result.usage_charged), (None, false));
}

/// Proof 4, the owner's pick. The run starts a workflow, does not wait for it,
/// and ends on its accepted result, so its spend has gone to its task. The
/// usage that arrives then is recorded and marked as not charged, and neither
/// total moves, now or on a later pass.
#[tokio::test]
async fn a_usage_that_arrives_after_the_run_ended_is_recorded_only() {
    let fx = calling(1, None, task_definition()).await;
    assert_eq!(run_of(&fx).await.status, AgentRunStatus::Completed);
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let before = (spent(&fx).await, task_spent(&fx).await);
    assert_eq!(before.0, (30, 6), "its two turns");
    let invocation = invocations(&fx).await.remove(0);

    let reply = apply(
        &fx,
        outcome(&invocation, AgentWorkflowTerminalStatus::Completed).with_usage(WORKFLOW),
    )
    .await;
    assert_applied(&reply);
    fx.pump().await.expect("the run rests");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    let result = recorded(&fx, &invocation).await;
    assert_eq!(result.status, AgentWorkflowTerminalStatus::Completed);
    assert_eq!(
        (result.usage, result.usage_charged),
        (Some(WORKFLOW), false)
    );
    assert_eq!((spent(&fx).await, task_spent(&fx).await), before);
}

/// Proof 4, for another end that leaves a workflow working: the run is out of
/// time while it waits. The goal view shows the usage, and that the run was not
/// charged for it.
#[tokio::test]
async fn a_usage_that_arrives_after_the_run_ran_out_is_recorded_only() {
    let definition = task_definition().with_budgets(AgentBudgetCeilings {
        max_wall_clock_millis: Some(60_000),
        ..AgentBudgetCeilings::unbounded()
    });
    let fx = calling(1, Some(AgentFanInPolicy::All), definition).await;
    let invocation = invocations(&fx).await.remove(0);
    let deadline = run_of(&fx)
        .await
        .loop_state
        .budget()
        .deadline()
        .expect("the run has a deadline");
    fx.clock.fetch_max(deadline.as_millis(), Ordering::SeqCst);
    let fire = AgentRunEntityCommand::FireCheckpointTimers {
        operation_id: AgentOperationId::for_agent(
            AgentOperationKind::CheckpointResolution,
            &common::agent_scope(),
            "out-of-time",
        )
        .expect("the operation id derives"),
    };
    assert_applied(&apply(&fx, fire).await);
    assert_eq!(run_of(&fx).await.status, AgentRunStatus::Failed);
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let before = (spent(&fx).await, task_spent(&fx).await);
    assert_eq!(before.0, (15, 3), "the turn it ended in (issue #357)");
    assert_eq!((before.1.tokens, before.1.cost_micros), (15, 3));

    let report = outcome(&invocation, AgentWorkflowTerminalStatus::Cancelled).with_usage(WORKFLOW);
    assert_applied(&apply(&fx, report).await);
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    assert_eq!((spent(&fx).await, task_spent(&fx).await), before);

    let view = assemble_agent_goal_view(
        &fx.tasks,
        &fx.runs,
        &TenantId::new(TENANT),
        &AgentGoalId::for_root_task(task_scope().task()),
        &AgentSchemaPolicy::default(),
        None,
        fx.now(),
    )
    .await
    .expect("the view assembles")
    .expect("the goal exists");
    let shown = view.runs[0]
        .collaboration
        .workflow_invocations
        .iter()
        .find(|shown| shown.invocation == invocation)
        .and_then(|shown| shown.result.as_ref())
        .expect("the view shows the outcome");
    assert_eq!((shown.usage, shown.usage_charged), (Some(WORKFLOW), false));
}

/// Proof 5. A cancelled run waits for its workflow, and its outcome is what
/// ends the run. The usage is charged before the run ends, so the spend the
/// run reports carries it, with what the turn it was cancelled in billed
/// (issue #357).
#[tokio::test]
async fn a_run_that_is_winding_down_is_charged_before_it_ends() {
    let fx = calling(1, Some(AgentFanInPolicy::All), task_definition()).await;
    let invocation = invocations(&fx).await.remove(0);
    apply(
        &fx,
        AgentRunEntityCommand::Cancel {
            operation_id: AgentOperationId::for_agent(
                AgentOperationKind::Cancellation,
                &common::agent_scope(),
                "stop",
            )
            .expect("the operation id derives"),
            reason: "operator".to_string(),
        },
    )
    .await;
    assert_eq!(run_of(&fx).await.status, AgentRunStatus::Cancelling);

    let reply = apply(
        &fx,
        outcome(&invocation, AgentWorkflowTerminalStatus::Cancelled).with_usage(WORKFLOW),
    )
    .await;
    assert_applied(&reply);
    assert_eq!(run_of(&fx).await.status, AgentRunStatus::Cancelled);
    assert!(recorded(&fx, &invocation).await.usage_charged);
    fx.pump().await.expect("the run rests");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");

    assert_eq!(spent(&fx).await, (1_200 + 15, 500 + 3));
    let ledger = task_spent(&fx).await;
    assert_eq!((ledger.tokens, ledger.cost_micros), (1_215, 503));
}

/// Proof 6, the command. One written before issue #308 decodes with no usage
/// and encodes to the bytes it had. One with a usage round-trips.
#[test]
fn a_command_with_no_usage_keeps_its_bytes() {
    const BEFORE: &str = r#"{"record-workflow-result":{"operation_id":"workflow-result/acme/workflow-invocation-411d969117575115b5bcc76555cd824c97d8171ed098721d91d216daaee154ca/result","invocation":"workflow-invocation-411d969117575115b5bcc76555cd824c97d8171ed098721d91d216daaee154ca","child_run":"child-run-1","status":"completed","terminal_reason":null,"result_ref":null,"result_digest":null,"telemetry":{"trace_parent":null,"trace_state":null,"baggage":{},"span_links":[]}}}"#;
    let command: AgentRunEntityCommand =
        serde_json::from_str(BEFORE).expect("a command written before issue #308 decodes");
    assert!(matches!(
        command,
        AgentRunEntityCommand::RecordWorkflowResult { usage: None, .. }
    ));
    assert_eq!(
        serde_json::to_string(&command).expect("the command encodes"),
        BEFORE
    );

    let billed = command.with_usage(WORKFLOW);
    let encoded = serde_json::to_string(&billed).expect("the command encodes");
    let decoded: AgentRunEntityCommand =
        serde_json::from_str(&encoded).expect("the command decodes");
    assert_eq!(decoded, billed);
}

/// Proof 6, the record.
#[test]
fn a_record_with_no_usage_keeps_its_bytes() {
    const BEFORE: &str = r#"{"status":"completed","terminal_reason":null,"result_ref":null,"result_digest":null,"descendants_created":0,"recorded_at":7}"#;
    let mut result: AgentWorkflowChildResult =
        serde_json::from_str(BEFORE).expect("a record written before issue #308 decodes");
    assert_eq!((result.usage, result.usage_charged), (None, false));
    assert_eq!(result.recorded_at, AgentTimestampMillis::new(7));
    assert_eq!(
        serde_json::to_string(&result).expect("the record encodes"),
        BEFORE
    );

    result.usage = Some(WORKFLOW);
    result.usage_charged = true;
    let encoded = serde_json::to_string(&result).expect("the record encodes");
    let decoded: AgentWorkflowChildResult =
        serde_json::from_str(&encoded).expect("the record decodes");
    assert_eq!(decoded, result);
}

/// A usage is set only on the command that reports a workflow's outcome.
#[test]
fn a_usage_is_set_only_on_a_workflows_outcome() {
    let cancel = AgentRunEntityCommand::Cancel {
        operation_id: AgentOperationId::for_agent(
            AgentOperationKind::Cancellation,
            &common::agent_scope(),
            "stop",
        )
        .expect("the operation id derives"),
        reason: "operator".to_string(),
    };
    assert_eq!(cancel.clone().with_usage(WORKFLOW), cancel);
}
