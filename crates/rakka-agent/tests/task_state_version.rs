//! The schema version of the durable task record (issue #254).
//!
//! Version 2 adds the run-failed terminal reason, the count of retries a task
//! has used, and the retry limit a definition sets. A record is stamped by its
//! content: it is written at version 2 only once it holds one of those, and a
//! record that holds none of them is stored at version 1 with the bytes it had
//! before, so an older build keeps reading and writing it.

use rakka_agent::testkit::{ScriptedDispatcher, ScriptedWorkAnswer, ScriptedWorkGate};
use rakka_agent::{
    load_agent_task_state, AgentAssignmentRefusalReason, AgentEpochSpec, AgentExchangeParticipant,
    AgentFailureReason, AgentId, AgentOperationId, AgentOperationKind, AgentRecordKind, AgentRunId,
    AgentSchemaCompatibility, AgentSchemaPolicy, AgentTaskEntityCommand, AgentTaskEntityReply,
    AgentTaskError, AgentTaskLimits, AgentTaskParticipant, AgentTaskState, AgentTaskStatus,
    AgentTaskTerminalReason, CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION,
    INITIAL_AGENT_TASK_STATE_SCHEMA_VERSION,
};
use rakka_agent_workflow::{AgentTimestampMillis, StateSchemaVersion};
use rakka_persistence::DurableStateStore;
use serde_json::{json, Value};

mod common;

use common::*;

/// A completed task's stored record, captured before this change existed. It
/// must never be edited: a difference means a record with none of the new
/// content changed shape.
const COMPLETED_TASK_BEFORE_ISSUE_254: &str = include_str!("task_state_v1_completed.json");

/// The task record as the store holds it now.
async fn stored(fx: &Fixture) -> AgentTaskState {
    fx.tasks
        .load(&task_scope().persistence_id())
        .await
        .expect("the task record loads")
        .expect("the task record exists")
        .state
}

fn version_of(state: &AgentTaskState) -> u32 {
    serde_json::to_value(state).expect("the state serializes")["schema_version"]
        .as_u64()
        .expect("the version is a number") as u32
}

fn limits_with_retries(retries: u32) -> AgentTaskLimits {
    AgentTaskLimits::new().with_max_run_retries(retries)
}

/// `state` with `edit` applied to its serialized form, the way a record an
/// earlier or later build wrote would look.
fn edited(state: &AgentTaskState, edit: impl FnOnce(&mut Value)) -> AgentTaskState {
    let mut value = serde_json::to_value(state).expect("the state serializes");
    edit(&mut value);
    serde_json::from_value(value).expect("the edited record decodes")
}

/// What the write path does to a record before it is stored.
fn sealed(before: &AgentTaskState, mut after: AgentTaskState) -> AgentTaskState {
    AgentTaskParticipant.seal(before, &mut after, AgentTimestampMillis::new(9));
    after
}

fn run_failed_json() -> Value {
    json!({ "run-failed": {
        "agent": "support-agent", "run": "ticket-1-gen-1", "code": "effect-failed"
    } })
}

#[tokio::test]
async fn a_task_with_no_new_content_stays_at_version_1_with_its_old_bytes() {
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(proposing_turn()));
    fx.instantiate_agent().await;
    fx.create_task().await;
    let created = stored(&fx).await;
    assert_eq!(version_of(&created), 1);

    fx.pump().await.expect("the run completes");
    let completed = stored(&fx).await;
    assert_eq!(fx.task_snapshot().await.status, AgentTaskStatus::Completed);
    assert_eq!(version_of(&completed), 1);

    // The real stored bytes equal the bytes captured before the change, so no
    // key was added, moved or re-valued, not merely none of the two new names.
    let bytes = serde_json::to_string(&completed).expect("the state serializes");
    assert_eq!(bytes, COMPLETED_TASK_BEFORE_ISSUE_254);
    for name in ["max_run_retries", "run_retries"] {
        assert!(!bytes.contains(name), "{name} is omitted at zero");
    }

    // And an old record decodes and encodes to the same bytes again.
    let old: AgentTaskState =
        serde_json::from_str(COMPLETED_TASK_BEFORE_ISSUE_254).expect("the old record decodes");
    assert_eq!(
        serde_json::to_string(&old).expect("the state serializes"),
        COMPLETED_TASK_BEFORE_ISSUE_254
    );
}

#[tokio::test]
async fn a_definition_that_opts_in_is_stored_at_version_2() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_task_with(task_definition().with_limits(limits_with_retries(1)))
        .await;

    let state = stored(&fx).await;
    assert_eq!(version_of(&state), 2);
    let value = serde_json::to_value(&state).expect("the state serializes");
    assert_eq!(value["task"]["definition"]["limits"]["max_run_retries"], 1);
}

#[tokio::test]
async fn an_epoch_definition_that_opts_in_raises_its_root() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    let epoch = AgentEpochSpec {
        definition: task_definition().with_limits(limits_with_retries(1)),
        assignee: agent_id(),
        observation_scope: None,
    };
    fx.create_continuous_task_with_mode(continuous_goal_mode_with_epoch(
        wake_policy(),
        Some(epoch),
    ))
    .await;

    let root = stored(&fx).await;
    let task = root.task().expect("the root exists");
    assert_eq!(
        task.definition.limits.max_run_retries, 0,
        "only the epoch's definition opts in"
    );
    assert_eq!(version_of(&root), 2);
}

#[tokio::test]
async fn a_continuous_root_whose_epoch_does_not_opt_in_stays_at_version_1() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_continuous_task().await;
    assert_eq!(version_of(&stored(&fx).await), 1);
}

#[tokio::test]
async fn a_version_1_build_refuses_a_version_2_task() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_task_with(task_definition().with_limits(limits_with_retries(1)))
        .await;

    let version_1_build = AgentSchemaPolicy::default().with_compatibility(
        AgentRecordKind::TaskState,
        AgentSchemaCompatibility::n_plus_one(StateSchemaVersion::new(1)),
    );
    let error = load_agent_task_state(&fx.tasks, &task_scope(), &version_1_build)
        .await
        .expect_err("a version-1 build must not load a version-2 task");
    assert_eq!(error.code(), "schema-version-ahead");

    load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("this build loads it");
}

#[tokio::test]
async fn a_version_1_record_still_loads_and_keeps_its_version_on_a_plain_write() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_task().await;
    assert_eq!(version_of(&stored(&fx).await), 1);

    // A write that adds none of the new content: a person cancels the task.
    fx.apply_task_command(AgentTaskEntityCommand::Cancel {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Cancellation,
            [TENANT, task_scope().task().as_str(), "cancel"],
        )
        .expect("the operation id derives"),
        reason: "operator".to_string(),
    })
    .await
    .expect("the cancel applies");

    let after = stored(&fx).await;
    assert_eq!(version_of(&after), 1);
    let version_1_build = AgentSchemaPolicy::default().with_compatibility(
        AgentRecordKind::TaskState,
        AgentSchemaCompatibility::n_plus_one(StateSchemaVersion::new(1)),
    );
    load_agent_task_state(&fx.tasks, &task_scope(), &version_1_build)
        .await
        .expect("a version-1 build still loads it");
}

#[tokio::test]
async fn the_seal_raises_a_record_that_holds_new_content_and_never_lowers_one() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_task().await;
    let plain = stored(&fx).await;

    // Nothing new: version 1 stays 1.
    assert_eq!(version_of(&sealed(&plain, plain.clone())), 1);

    // The run-failed terminal reason.
    let failed = edited(&plain, |value| {
        value["task"]["status"] = json!("failed");
        value["task"]["terminal_reason"] = run_failed_json();
    });
    assert_eq!(version_of(&failed), 1, "decoding does not stamp");
    assert_eq!(version_of(&sealed(&plain, failed)), 2);

    // A retry count.
    let retried = edited(&plain, |value| value["task"]["run_retries"] = json!(1));
    assert_eq!(version_of(&sealed(&plain, retried)), 2);

    // A version already at 2 is never lowered by a record with nothing new.
    let ahead = edited(&plain, |value| value["schema_version"] = json!(2));
    assert_eq!(version_of(&sealed(&plain, ahead)), 2);

    assert_eq!(
        INITIAL_AGENT_TASK_STATE_SCHEMA_VERSION,
        StateSchemaVersion::new(1)
    );
    assert_eq!(
        CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION,
        AgentRecordKind::TaskState.current_schema_version()
    );
}

#[test]
fn a_retry_limit_must_be_below_the_assignment_limit() {
    let definition = |assignments: u32, retries: u32| {
        task_definition().with_limits(
            AgentTaskLimits::new()
                .with_max_assignments(assignments)
                .with_max_run_retries(retries),
        )
    };

    let error = definition(3, 3)
        .validate()
        .expect_err("three retries of three assignments can never all happen");
    assert_eq!(error.code(), "invalid-task-definition");
    definition(3, 2)
        .validate()
        .expect("two retries of three assignments is valid");
    definition(3, 0).validate().expect("no retries is valid");

    // The zero-assignments refusal is reported first.
    let error = definition(0, 1)
        .validate()
        .expect_err("zero assignments is refused");
    assert!(error.to_string().contains("at least one assignment"));
}

#[test]
fn run_failed_reads_back() {
    let reason = bare_run_failed();
    assert_eq!(reason.code(), "run-failed");
    assert_eq!(reason.status(), AgentTaskStatus::Failed);

    // Both optional fields are omitted when there is nothing to say.
    let value = serde_json::to_value(&reason).expect("the reason serializes");
    assert_eq!(value, run_failed_json());
    let back: AgentTaskTerminalReason = serde_json::from_value(value).expect("it decodes");
    assert_eq!(back, reason);

    let full = AgentTaskTerminalReason::RunFailed {
        agent: AgentId::new("support-agent").expect("agent id"),
        run: AgentRunId::new("ticket-1-gen-1").expect("run id"),
        code: "effect-failed".to_string(),
        cause: Some("the tool refused".to_string()),
        reason: AgentFailureReason::new("tool-refused"),
    };
    let value = serde_json::to_value(&full).expect("the reason serializes");
    assert_eq!(value["run-failed"]["cause"], "the tool refused");
    assert_eq!(value["run-failed"]["reason"]["code"], "tool-refused");
    let back: AgentTaskTerminalReason = serde_json::from_value(value).expect("it decodes");
    assert_eq!(back, full);
    assert_eq!(back.status(), AgentTaskStatus::Failed);
}

/// A run-failed reason with neither optional field.
fn bare_run_failed() -> AgentTaskTerminalReason {
    AgentTaskTerminalReason::RunFailed {
        agent: AgentId::new("support-agent").expect("agent id"),
        run: AgentRunId::new("ticket-1-gen-1").expect("run id"),
        code: "effect-failed".to_string(),
        cause: None,
        reason: None,
    }
}

/// A continuous root whose epoch definition allows `retries` retries of
/// `assignments` assignments, created through the entity. Returns the answer.
async fn create_root_with_epoch_limits(
    fx: &Fixture,
    assignments: u32,
    retries: u32,
) -> Result<AgentTaskEntityReply, AgentTaskError> {
    let epoch = AgentEpochSpec {
        definition: task_definition().with_limits(
            AgentTaskLimits::new()
                .with_max_assignments(assignments)
                .with_max_run_retries(retries),
        ),
        assignee: agent_id(),
        observation_scope: None,
    };
    fx.apply_task_command(continuous_control_creation_command(
        continuous_goal_mode_with_epoch(wake_policy(), Some(epoch)),
    ))
    .await
}

/// The limits are all that is wrong with it: the next test creates the same
/// root with one retry fewer.
#[tokio::test]
async fn a_root_whose_epoch_definition_is_invalid_is_refused_and_not_created() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    let refusal = create_root_with_epoch_limits(&fx, 3, 3)
        .await
        .expect_err("three retries of three assignments is refused");
    assert_eq!(refusal.code(), "invalid-task-definition");

    // The record could be written but never read back, so nothing is.
    assert!(
        fx.tasks
            .load(&task_scope().persistence_id())
            .await
            .expect("the store loads")
            .is_none(),
        "no task record is created"
    );
}

#[tokio::test]
async fn a_root_whose_epoch_definition_is_valid_stores_a_record_that_reads_back() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    let reply = create_root_with_epoch_limits(&fx, 3, 2)
        .await
        .expect("the creation applies");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));

    let state = stored(&fx).await;
    assert_eq!(version_of(&state), 2);
    let bytes = serde_json::to_string(&state).expect("the state serializes");
    let back: AgentTaskState = serde_json::from_str(&bytes).expect("the record decodes");
    assert_eq!(
        serde_json::to_string(&back).expect("the state serializes"),
        bytes
    );
}

/// A fixture whose gate holds every new task, with the task created.
async fn held_fixture() -> Fixture {
    let gate = ScriptedWorkGate::new(ScriptedWorkAnswer::Hold("monthly-allowance".into()));
    let fx = Fixture::new(ScriptedDispatcher::new()).with_work_gate(gate);
    fx.instantiate_agent().await;
    fx.create_task().await;
    fx
}

fn held_refusal_json() -> Value {
    json!({ "agent": AGENT, "reason": "work-held", "detail": "monthly-allowance", "refused_at": 1 })
}

#[tokio::test]
async fn a_held_task_is_stored_at_version_3() {
    let fx = held_fixture().await;
    let state = stored(&fx).await;
    let refusal = state
        .task()
        .and_then(|task| task.last_refusal.as_ref())
        .expect("the hold is on record");
    assert_eq!(refusal.reason, AgentAssignmentRefusalReason::WorkHeld);
    assert_eq!(version_of(&state), 3);
}

#[tokio::test]
async fn a_version_2_build_refuses_a_version_3_task() {
    let fx = held_fixture().await;
    let version_2_build = AgentSchemaPolicy::default().with_compatibility(
        AgentRecordKind::TaskState,
        AgentSchemaCompatibility::new(StateSchemaVersion::new(2), StateSchemaVersion::new(1)),
    );
    let error = load_agent_task_state(&fx.tasks, &task_scope(), &version_2_build)
        .await
        .expect_err("a version-2 build must not load a version-3 task");
    assert_eq!(error.code(), "schema-version-ahead");

    load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("this build loads it");
}

#[tokio::test]
async fn version_1_and_version_2_records_still_load_under_the_default_policy() {
    // A version-1 record, kept at version 1 by a plain write.
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_task().await;
    assert_eq!(version_of(&stored(&fx).await), 1);
    let loaded = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("a version-1 record loads");
    assert_eq!(version_of(&loaded.expect("the record exists")), 1);

    // A version-2 record (retry content).
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_task_with(task_definition().with_limits(limits_with_retries(1)))
        .await;
    assert_eq!(version_of(&stored(&fx).await), 2);
    let loaded = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("a version-2 record loads");
    assert_eq!(version_of(&loaded.expect("the record exists")), 2);

    // A plain write keeps it at 2.
    fx.apply_task_command(AgentTaskEntityCommand::Cancel {
        operation_id: AgentOperationId::new(
            AgentOperationKind::Cancellation,
            [TENANT, task_scope().task().as_str(), "cancel"],
        )
        .expect("the operation id derives"),
        reason: "operator".to_string(),
    })
    .await
    .expect("the cancel applies");
    assert_eq!(version_of(&stored(&fx).await), 2);
}

#[tokio::test]
async fn the_seal_stamps_2_for_retry_content_and_3_only_for_a_hold() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.create_task().await;
    let plain = stored(&fx).await;

    // Retry content stays at 2.
    let retried = edited(&plain, |value| value["task"]["run_retries"] = json!(1));
    assert_eq!(version_of(&sealed(&plain, retried)), 2);

    // A hold stamps 3, from version 1 and from version 2.
    let held = edited(&plain, |value| {
        value["task"]["last_refusal"] = held_refusal_json();
    });
    assert_eq!(version_of(&sealed(&plain, held.clone())), 3);
    let retried_and_held = edited(&plain, |value| {
        value["task"]["run_retries"] = json!(1);
        value["task"]["last_refusal"] = held_refusal_json();
    });
    assert_eq!(version_of(&sealed(&plain, retried_and_held)), 3);

    // A different refusal is not version-3 content.
    let refused = edited(&plain, |value| {
        value["task"]["last_refusal"] =
            json!({ "agent": AGENT, "reason": "agent-not-active", "detail": "x", "refused_at": 1 });
    });
    assert_eq!(version_of(&sealed(&plain, refused)), 1);

    // A version-3 record keeps 3 when the hold is replaced or cleared.
    let sealed_held = sealed(&plain, held);
    let cleared = edited(&sealed_held, |value| {
        value["task"]["last_refusal"] = Value::Null;
    });
    assert_eq!(version_of(&sealed(&sealed_held, cleared)), 3);
}
