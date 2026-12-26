//! The work gate's fault warning (issue #315).
//!
//! A fault is counted on `rakka.agent.work_gate.faults` every time. Its log
//! event names the tenant beside the task, the agent and the origin. It is a
//! warning for the task's first fault and debug after that, until the gate
//! gives a usable answer about that task, or until the warning's 15-minute
//! window passes and the next fault warns again. An answer about another task
//! ends no outage of this one. Every driver wired with the same gate shares
//! the record, so a deployment that builds a task facade per command still
//! warns once per task.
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
    AgentTaskEntityCommand, AgentTaskId, AgentTaskScope, AgentWorkAdmission, AgentWorkGate,
    AgentWorkGateError, AgentWorkGateFuture, AgentWorkRequest, TenantId,
};
use rakka_core::InMemoryMetricsRecorder;
use serde_json::json;
use std::sync::atomic::Ordering;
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
    fixture_with(gate.clone(), metrics).await
}

/// [`fixture`], under any gate.
async fn fixture_with(
    gate: Arc<dyn AgentWorkGate>,
    metrics: &Arc<InMemoryMetricsRecorder>,
) -> Fixture {
    let fx = Fixture::new(ScriptedDispatcher::new())
        .with_metrics(metrics.clone())
        .with_work_gate(gate);
    fx.instantiate_agent().await;
    fx
}

/// A gate that cannot answer about one task and holds every other: a partial
/// outage, such as one tenant's policy store being down.
struct FailsFor(AgentTaskScope);

impl AgentWorkGate for FailsFor {
    fn admit<'a>(&'a self, request: &'a AgentWorkRequest) -> AgentWorkGateFuture<'a> {
        let failing = request.task == self.0;
        Box::pin(async move {
            if failing {
                Err(AgentWorkGateError::new("unreachable"))
            } else {
                Ok(AgentWorkAdmission::Hold {
                    code: "monthly-allowance".to_string(),
                })
            }
        })
    }
}

/// How long a task's warning stands while it keeps faulting with no answer
/// about it: 15 minutes, as `docs/rakka-agents.md` says.
const WARNING_WINDOW_MILLIS: u64 = 15 * 60 * 1000;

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
async fn an_answer_about_the_task_ends_its_outage() {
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

    // The gate answers about the task (a hold is an answer), and then fails
    // again: a new outage for the task, so it warns again.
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

#[tokio::test]
async fn an_answer_about_another_task_does_not_end_this_tasks_outage() {
    // A partial outage: the gate answers about one task and cannot answer
    // about another. Each answer about the first must not make the second
    // warn again, or a partial outage logs as much as no limit at all.
    let logs = CapturingSubscriber::install_global();
    let failing = scope("fault-partial-down");
    let answered = scope("fault-partial-up");
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = fixture_with(Arc::new(FailsFor(failing.clone())), &metrics).await;

    fx.apply_task_command_at(&failing, creation(&failing))
        .await
        .expect("a fault fails nothing");
    fx.apply_task_command_at(&answered, creation(&answered))
        .await
        .expect("a hold creates the task");
    for _pass in 0..2 {
        fx.settle_task_at(&answered)
            .await
            .expect("the held task settles");
        fx.settle_task_at(&failing)
            .await
            .expect("a settle pass carries on past a fault");
    }

    let events = fault_events(&logs, failing.task().as_str());
    assert!(events.len() >= 3, "every fault is logged: {events:?}");
    assert_eq!(
        count(&events, "WARN"),
        1,
        "the failing task warns once: {events:?}"
    );
    assert!(fault_events(&logs, answered.task().as_str()).is_empty());
}

#[tokio::test]
async fn a_task_still_faulting_after_its_window_warns_again() {
    // A long outage is not reported once and then forgotten: a task still
    // faulting when its warning's window has passed warns again.
    let logs = CapturingSubscriber::install_global();
    let gate = failing();
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = fixture(&gate, &metrics).await;
    let task = scope("fault-window-passes");

    fx.apply_task_command_at(&task, creation(&task))
        .await
        .expect("a fault fails nothing");
    fx.clock
        .fetch_add(WARNING_WINDOW_MILLIS / 2, Ordering::SeqCst);
    fx.settle_task_at(&task).await.expect("the pass carries on");
    assert_eq!(
        count(&fault_events(&logs, task.task().as_str()), "WARN"),
        1,
        "within the window, a fault logs at debug"
    );

    fx.clock.fetch_add(WARNING_WINDOW_MILLIS, Ordering::SeqCst);
    fx.settle_task_at(&task).await.expect("the pass carries on");
    assert_eq!(
        count(&fault_events(&logs, task.task().as_str()), "WARN"),
        2,
        "past the window, the next fault warns again"
    );
}
