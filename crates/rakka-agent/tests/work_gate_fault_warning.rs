//! The work gate's fault warning (issue #315).
//!
//! A fault is counted on `rakka.agent.work_gate.faults` every time. Its log
//! event names the tenant beside the task, the agent and the origin. It is a
//! warning for the task's first fault in the gate's outage and debug after
//! that, until the gate gives a usable answer, which ends the outage. Every
//! driver wired with the same gate shares the outage, so a deployment that
//! builds a task facade per command still warns once per task.
//!
//! Each test has its own gate and its own task id, because the log capture
//! is one buffer for the whole binary.

mod common;

use common::{agent_id, task_definition, Fixture, TENANT};
use rakka_agent::testkit::{
    CapturingSubscriber, ScriptedDispatcher, ScriptedWorkAnswer, ScriptedWorkGate,
};
use rakka_agent::{
    AgentOperationId, AgentOperationKind, AgentTaskContent, AgentTaskCreation,
    AgentTaskEntityCommand, AgentTaskId, AgentTaskScope, TenantId,
};
use rakka_core::InMemoryMetricsRecorder;
use serde_json::json;
use std::sync::Arc;

const FAULTS: &str = "rakka.agent.work_gate.faults";
const MESSAGE: &str = "the deployment's work gate gave no usable answer";

fn failing() -> Arc<ScriptedWorkGate> {
    ScriptedWorkGate::new(ScriptedWorkAnswer::Fail("unreachable".to_string()))
}

fn scope(task: &str) -> AgentTaskScope {
    AgentTaskScope::new(
        TenantId::new(TENANT),
        AgentTaskId::new(task).expect("the task id is valid"),
    )
    .expect("the task scope is valid")
}

/// A plain creation of root work for the fixture agent at `scope`.
fn creation(scope: &AgentTaskScope) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(
            AgentOperationKind::TaskCreation,
            [TENANT, scope.task().as_str(), "1"],
        )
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
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    }
}

/// The fault events captured for `task`, each as its level and its fields.
fn fault_events(logs: &CapturingSubscriber, task: &str) -> Vec<(String, String)> {
    let named = format!("task=\"{task}\"");
    logs.events()
        .into_iter()
        .filter(|line| line.contains(MESSAGE) && line.contains(&named))
        .map(|line| {
            let mut parts = line.splitn(4, '|');
            let _target = parts.next();
            let level = parts.next().unwrap_or_default().to_string();
            let _message = parts.next();
            (level, parts.next().unwrap_or_default().to_string())
        })
        .collect()
}

fn count(events: &[(String, String)], level: &str) -> usize {
    events.iter().filter(|(seen, _)| seen == level).count()
}

/// A fixture whose every task driver is wired with `gate` and `metrics`.
async fn fixture(gate: &Arc<ScriptedWorkGate>, metrics: &Arc<InMemoryMetricsRecorder>) -> Fixture {
    let fx = Fixture::new(ScriptedDispatcher::new())
        .with_metrics(metrics.clone())
        .with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx
}

#[tokio::test]
async fn a_fault_warning_names_the_tenant() {
    let logs = CapturingSubscriber::install_global();
    let gate = failing();
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = fixture(&gate, &metrics).await;
    let task = scope("fault-names-tenant");

    fx.apply_task_command_at(&task, creation(&task))
        .await
        .expect("a fault fails nothing");

    let events = fault_events(&logs, task.task().as_str());
    let (level, fields) = events.first().expect("the fault is logged");
    assert_eq!(level, "WARN");
    assert!(
        fields.contains(&format!("tenant=\"{TENANT}\"")),
        "the warning names the tenant: {fields}"
    );
}

#[tokio::test]
async fn a_task_warns_once_per_outage_and_counts_every_fault() {
    let logs = CapturingSubscriber::install_global();
    let gate = failing();
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = fixture(&gate, &metrics).await;
    let task = scope("fault-warns-once");

    // The creation and two settle passes, each through a facade built for
    // it and dropped, as a deployment that builds one per command does.
    fx.apply_task_command_at(&task, creation(&task))
        .await
        .expect("a fault fails nothing");
    for _pass in 0..2 {
        fx.settle_task_at(&task)
            .await
            .expect("a settle pass carries on past a fault");
    }

    let events = fault_events(&logs, task.task().as_str());
    assert_eq!(count(&events, "WARN"), 1, "one warning: {events:?}");
    assert!(
        count(&events, "DEBUG") >= 2,
        "every later fault logs at debug: {events:?}"
    );
    assert_eq!(
        metrics.snapshot().counter_total(FAULTS),
        gate.calls() as f64,
        "every fault is counted"
    );
    assert_eq!(events.len(), gate.calls(), "every fault is logged");
}

#[tokio::test]
async fn the_gates_first_answer_ends_the_outage() {
    let logs = CapturingSubscriber::install_global();
    let gate = failing();
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = fixture(&gate, &metrics).await;
    let task = scope("fault-outage-ends");

    fx.apply_task_command_at(&task, creation(&task))
        .await
        .expect("a fault fails nothing");
    fx.settle_task_at(&task).await.expect("the pass carries on");
    assert_eq!(count(&fault_events(&logs, task.task().as_str()), "WARN"), 1);

    // The gate answers (a hold is an answer), and then fails again: a new
    // outage, so the task warns again.
    gate.answer(ScriptedWorkAnswer::Hold("monthly-allowance".to_string()));
    fx.settle_task_at(&task).await.expect("the pass carries on");
    gate.answer(ScriptedWorkAnswer::Fail("unreachable".to_string()));
    fx.settle_task_at(&task).await.expect("the pass carries on");

    assert_eq!(
        count(&fault_events(&logs, task.task().as_str()), "WARN"),
        2,
        "the second outage warns again"
    );
}
