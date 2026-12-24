//! Creation refuses an evaluator no run can reach (issue #293).
//!
//! Under a configured evaluator, only that evaluator's verdict can decide a
//! goal on its criteria, and only a run sends one: the root's own run, or an
//! epoch's. A human-owned root never has a run of its own, so one that has no
//! epochs either could never be decided on its criteria. Its creation is
//! refused `task-goal-evaluator-without-run`, on the command and on the
//! creation exchange alike.

mod common;

use common::*;
use rakka_agent::testkit::ScriptedDispatcher;
use rakka_agent::{
    load_agent_task_state, AgentEntityAddress, AgentExchangeEnvelope, AgentExchangeKind,
    AgentExchangePayload, AgentGoalMode, AgentOperationId, AgentOperationKind, AgentRunId,
    AgentRunScope, AgentSchemaPolicy, AgentTaskContent, AgentTaskCreation, AgentTaskEntityCommand,
    AgentTaskEntityReply, AgentTaskEntityStore, AgentTaskError, AgentTaskOwnership,
    AGENT_TASK_CREATION_PAYLOAD_TYPE,
};
use rakka_agent_workflow::AgentCorrelationId;
use serde_json::json;

const REFUSED: &str = "task-goal-evaluator-without-run";

/// A root's creation: human- or agent-owned, under `goal_mode`, with the goal
/// contract `spec`.
fn root_creation(
    ownership: AgentTaskOwnership,
    goal_mode: AgentGoalMode,
    spec: rakka_agent::AgentGoalSpec,
) -> AgentTaskCreation {
    let human = ownership == AgentTaskOwnership::Human;
    AgentTaskCreation {
        definition: task_definition().with_ownership(ownership),
        input: AgentTaskContent::inline(json!({ "goal": 1 })).expect("the input is inline-bounded"),
        assignee: (!human).then(agent_id),
        team: None,
        goal: Some(goal_id()),
        goal_mode,
        goal_spec: Some(Box::new(goal_spec_draft(spec, true))),
        parent: None,
        dependencies: Vec::new(),
        escrow: None,
        wake: None,
        delegation: None,
        telemetry: Default::default(),
    }
}

fn creation_command(creation: AgentTaskCreation) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("the operation id derives"),
        creation: Box::new(creation),
    }
}

async fn world() -> Fixture {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx
}

/// Whether the root's record holds a created task.
async fn created(fx: &Fixture) -> bool {
    load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .is_some_and(|state| state.task().is_some())
}

async fn refused_code(fx: &Fixture, creation: AgentTaskCreation) -> String {
    match fx.apply_task_command(creation_command(creation)).await {
        Err(error) => error.code().to_string(),
        Ok(other) => panic!("expected a refusal, got {other:?}"),
    }
}

async fn assert_applied(fx: &Fixture, creation: AgentTaskCreation) {
    let reply = fx.apply_task_command(creation_command(creation)).await;
    assert!(
        matches!(reply, Ok(AgentTaskEntityReply::Applied { .. })),
        "{reply:?}"
    );
    assert!(created(fx).await);
}

#[tokio::test]
async fn a_human_owned_finite_root_with_an_evaluator_is_refused() {
    let fx = world().await;
    let code = refused_code(
        &fx,
        root_creation(
            AgentTaskOwnership::Human,
            AgentGoalMode::Finite,
            goal_spec_with_evaluator(),
        ),
    )
    .await;
    assert_eq!(code, REFUSED);
    assert!(!created(&fx).await, "nothing is stored");
}

#[tokio::test]
async fn a_human_owned_finite_root_without_an_evaluator_is_created() {
    let fx = world().await;
    assert_applied(
        &fx,
        root_creation(
            AgentTaskOwnership::Human,
            AgentGoalMode::Finite,
            goal_spec(),
        ),
    )
    .await;
}

#[tokio::test]
async fn a_human_owned_continuous_root_with_an_epoch_and_an_evaluator_is_created() {
    let fx = world().await;
    assert_applied(
        &fx,
        root_creation(
            AgentTaskOwnership::Human,
            continuous_goal_mode(wake_policy()),
            goal_spec_with_evaluator(),
        ),
    )
    .await;
}

#[tokio::test]
async fn a_human_owned_continuous_root_with_no_epoch_and_an_evaluator_is_refused() {
    let fx = world().await;
    let code = refused_code(
        &fx,
        root_creation(
            AgentTaskOwnership::Human,
            continuous_goal_mode_with_epoch(wake_policy(), None),
            goal_spec_with_evaluator(),
        ),
    )
    .await;
    assert_eq!(code, REFUSED);
    assert!(!created(&fx).await, "nothing is stored");
}

#[tokio::test]
async fn an_agent_owned_finite_root_with_an_evaluator_is_created() {
    let fx = world().await;
    assert_applied(
        &fx,
        root_creation(
            AgentTaskOwnership::Agent,
            AgentGoalMode::Finite,
            goal_spec_with_evaluator(),
        ),
    )
    .await;
}

/// The creation exchange takes the same door: a run that creates such a root
/// is refused with the same code, and no task is created. The refusal itself
/// is kept, in the journal, so a replay answers the same.
#[tokio::test]
async fn a_creation_exchange_without_provenance_is_refused_the_same() {
    let fx = world().await;
    let operation_id = AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
        .expect("the operation id derives");
    let creator = AgentRunScope::new(
        tenant(),
        agent_id(),
        AgentRunId::new("creating-run").expect("the run id is valid"),
    )
    .expect("the run scope is valid");
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::Creation,
        AgentEntityAddress::Run(creator),
        AgentEntityAddress::Task(task_scope()),
        AgentExchangePayload::encode(
            AGENT_TASK_CREATION_PAYLOAD_TYPE,
            &root_creation(
                AgentTaskOwnership::Human,
                AgentGoalMode::Finite,
                goal_spec_with_evaluator(),
            ),
        )
        .expect("the creation encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        fx.now(),
    )
    .expect("the envelope builds");

    let mut task = AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    );
    task.recover(fx.now()).await.expect("the task recovers");
    let reply = task
        .accept(&envelope, &fx.router, fx.now())
        .await
        .expect("the creation is answered");

    assert_eq!(reply.result().status().rejection_code(), Some(REFUSED));
    assert!(!created(&fx).await, "no task is created");
}

/// The error names the evaluator no run can reach.
#[test]
fn the_refusal_names_the_evaluator() {
    let error = AgentTaskError::GoalEvaluatorWithoutRun {
        evaluator: rakka_agent::AgentPolicyRef::new("ticket-evaluator")
            .expect("the policy ref is valid"),
    };
    assert_eq!(error.code(), REFUSED);
    assert!(error.to_string().contains("ticket-evaluator"), "{error}");
}
