//! Fail-closed schema compatibility for persisted agent records.
//!
//! Specification: section 20. A durable record written by a binary this one does
//! not understand is rejected rather than interpreted with guessed semantics, and
//! that check runs on the load path — not only where a record is constructed —
//! because that is where an N/N+1 rolling update actually meets a foreign record.

use std::collections::BTreeSet;

use rakka_agent::schema::CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION;
use rakka_agent::testkit::ScriptedDispatcher;
use rakka_agent::{
    load_agent_entity_state, load_agent_run_state, load_agent_task_state, AgentAdmissionEvaluator,
    AgentAdmissionRequirement, AgentAuthorityEnvelope, AgentBudgetCeilings, AgentBudgetGrant,
    AgentDefinition, AgentDefinitionId, AgentDefinitionRevision, AgentEntityCommand,
    AgentEntityReply, AgentEntityState, AgentEntityStore, AgentEscrowLedger, AgentId,
    AgentOperationClass, AgentOperationId, AgentOperationKind, AgentRecordKind,
    AgentRevisionNumber, AgentRevisionProvenance, AgentRunStatus, AgentRunTerminalStampBackfill,
    AgentSchemaCompatibility, AgentSchemaPolicy, AgentScope, AgentSettings, AgentSettingsChange,
    AgentTaskDefinition, AutonomyAdmissionDecision, SettingsRevision, TenantId,
    VersionedAgentRecord, CURRENT_AGENT_DEFINITION_SCHEMA_VERSION,
    CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION, CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION,
    CURRENT_AGENT_SETTINGS_SCHEMA_VERSION, CURRENT_AGENT_SETUP_SCHEMA_VERSION,
    INITIAL_AGENT_ENTITY_STATE_SCHEMA_VERSION, INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
    INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION,
};
use rakka_agent_workflow::{
    AgentAuditEventId, AgentCausationId, AgentTimestampMillis, PrincipalRef, StateSchemaVersion,
};
use rakka_persistence::{DurableStateStore, InMemoryDurableStateStore, Revision};
use serde_json::{json, Value};

mod common;

type Store = InMemoryDurableStateStore<AgentEntityState>;

fn scope() -> AgentScope {
    AgentScope::new(
        TenantId::new("acme"),
        AgentId::new("support-agent").expect("agent id should be valid"),
    )
    .expect("agent scope should be valid")
}

fn provenance() -> AgentRevisionProvenance {
    AgentRevisionProvenance {
        principal: PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "control-plane".to_string(),
            display_name: None,
        },
        accepted_at: AgentTimestampMillis::new(1),
        causation_id: AgentCausationId::new("cause-1"),
        audit_ref: AgentAuditEventId::new("audit-1"),
    }
}

fn state() -> AgentEntityState {
    let definition = AgentDefinition::new(
        AgentDefinitionId::new("support-v1").expect("definition id should be valid"),
        "Resolves customer support tickets end to end.",
        AgentAuthorityEnvelope::empty(),
    )
    .expect("definition should be valid");
    let definition = AgentDefinitionRevision::initial(definition, provenance());
    let settings = SettingsRevision::initial(&definition, AgentSettings::default(), provenance())
        .expect("initial settings should be accepted");
    AgentEntityState::new(scope(), definition, settings, AgentTimestampMillis::new(1))
}

/// Rewrites one schema version inside a persisted record, the way a newer or
/// older peer binary would have written it.
fn state_with_schema_version(pointer: &[&str], version: u64) -> AgentEntityState {
    let mut value: Value = serde_json::to_value(state()).expect("state should serialize");
    let mut cursor = &mut value;
    for key in pointer {
        cursor = cursor
            .get_mut(*key)
            .unwrap_or_else(|| panic!("the persisted record should carry a {key} field"));
    }
    *cursor = json!(version);
    serde_json::from_value(value).expect("the tampered record should still deserialize")
}

async fn store_with(state: AgentEntityState) -> Store {
    let store = Store::new();
    store
        .compare_and_set(&scope().persistence_id(), Revision::INITIAL, state)
        .await
        .expect("the record should persist");
    store
}

#[test]
fn the_default_policy_reads_the_version_it_writes_and_refuses_a_newer_one() {
    let policy = AgentSchemaPolicy::default();

    // Every record kind, so a milestone that adds one cannot forget to give it a
    // window.
    for kind in AgentRecordKind::ALL {
        let current = kind.current_schema_version();
        assert!(
            policy.check(kind, current).is_ok(),
            "{kind} must read the version it writes"
        );
        assert_eq!(
            policy
                .check(kind, StateSchemaVersion::new(current.get() + 1))
                .expect_err("a record from a newer peer must fail closed")
                .code(),
            "schema-version-ahead"
        );
    }

    assert_eq!(
        CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION,
        AgentRecordKind::EntityState.current_schema_version()
    );
    assert_eq!(
        CURRENT_AGENT_DEFINITION_SCHEMA_VERSION,
        AgentRecordKind::DefinitionRevision.current_schema_version()
    );
    assert_eq!(
        CURRENT_AGENT_SETTINGS_SCHEMA_VERSION,
        AgentRecordKind::SettingsRevision.current_schema_version()
    );
    assert_eq!(
        CURRENT_AGENT_SETUP_SCHEMA_VERSION,
        AgentRecordKind::SetupRevision.current_schema_version()
    );
}

#[test]
fn a_record_older_than_the_supported_window_fails_closed() {
    // A binary at version 3 reads 3 and 2. A record still at version 1 must be
    // backfilled before this deployment rolls, not read with guessed semantics.
    let policy = AgentSchemaPolicy::default().with_compatibility(
        AgentRecordKind::EntityState,
        AgentSchemaCompatibility::n_plus_one(StateSchemaVersion::new(3)),
    );
    let window = policy.compatibility(AgentRecordKind::EntityState);
    assert_eq!(window.current(), StateSchemaVersion::new(3));
    assert_eq!(window.minimum_supported(), StateSchemaVersion::new(2));

    assert!(policy
        .check(AgentRecordKind::EntityState, StateSchemaVersion::new(2))
        .is_ok());
    assert_eq!(
        policy
            .check(AgentRecordKind::EntityState, StateSchemaVersion::new(1))
            .expect_err("a record below the window must fail closed")
            .code(),
        "schema-version-too-old"
    );
}

#[tokio::test]
async fn loading_an_entity_state_from_a_newer_binary_fails_closed() {
    let ahead = u64::from(CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION.get()) + 1;
    let store = store_with(state_with_schema_version(&["schema_version"], ahead)).await;

    let error = load_agent_entity_state(&store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect_err("a state record from a newer binary must not be interpreted");
    assert_eq!(error.code(), "schema-version-ahead");
}

#[tokio::test]
async fn a_nested_definition_or_settings_version_is_checked_too() {
    // The entity state, its definition revision, and its settings revision version
    // independently. A state whose envelope is readable but whose nested definition
    // is not must still fail closed.
    let store = store_with(state_with_schema_version(
        &["definition", "schema_version"],
        7,
    ))
    .await;
    let error = load_agent_entity_state(&store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect_err("a definition revision from a newer binary must not be interpreted");
    assert_eq!(error.code(), "schema-version-ahead");

    let store = store_with(state_with_schema_version(
        &["settings", "schema_version"],
        7,
    ))
    .await;
    let error = load_agent_entity_state(&store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect_err("a settings revision from a newer binary must not be interpreted");
    assert_eq!(error.code(), "schema-version-ahead");
}

/// The entity state with an admission decision on record, as the entity
/// persists it after `Admit`, with the decision's schema version rewritten.
fn admitted_state_with_admission_version(version: u32) -> AgentEntityState {
    let decision = AutonomyAdmissionDecision::new(
        [AgentOperationClass::BoundedAsync].into_iter().collect(),
        AgentRevisionNumber::INITIAL,
        AgentRevisionNumber::INITIAL,
        AgentAuthorityEnvelope::empty(),
        AgentAdmissionEvaluator::Service("risk-policy-service".to_string()),
        AgentAdmissionRequirement::ALL.into_iter().collect(),
        AgentTimestampMillis::new(2),
    )
    .expect("an admission naming every requirement is complete");
    let mut value: Value = serde_json::to_value(state()).expect("state should serialize");
    let mut admission = serde_json::to_value(&decision).expect("the decision serializes");
    assert_eq!(
        admission["schema_version"],
        json!(AgentRecordKind::AdmissionDecision
            .current_schema_version()
            .get()),
        "the doctored path must reach the decision's schema version"
    );
    admission["schema_version"] = json!(version);
    value["admission"] = admission;
    serde_json::from_value(value).expect("the tampered record should still deserialize")
}

#[tokio::test]
async fn a_nested_admission_decision_version_is_checked_too() {
    // The admission decision is the record that authorizes unattended work,
    // and it is rewritten by `Admit` and erased by `Retract`. A decision from
    // a newer binary must fail closed at load, exactly like the definition and
    // settings beside it; the same record at the current version loads.
    let current = AgentRecordKind::AdmissionDecision
        .current_schema_version()
        .get();
    let store = store_with(admitted_state_with_admission_version(current)).await;
    let loaded = load_agent_entity_state(&store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect("a current admission decision loads")
        .expect("the record exists");
    assert!(
        loaded.admission().is_some(),
        "the fixture records an admission"
    );

    let store = store_with(admitted_state_with_admission_version(current + 1)).await;
    let error = load_agent_entity_state(&store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect_err("an admission decision from a newer binary must not be interpreted");
    assert_eq!(error.code(), "schema-version-ahead");
}

#[tokio::test]
async fn the_entity_store_recovery_path_fails_closed_as_well() {
    // The read path used by assignment and the recovery path used by the entity
    // actor apply the same check, so neither can advance against a record it
    // cannot interpret.
    let ahead = u64::from(CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION.get()) + 1;
    let store = store_with(state_with_schema_version(&["schema_version"], ahead)).await;

    let mut entity = AgentEntityStore::new(scope(), store);
    let error = entity
        .recover()
        .await
        .expect_err("recovery must not interpret a record from a newer binary");
    assert_eq!(error.code(), "schema-version-ahead");
}

#[tokio::test]
async fn a_supported_record_loads() {
    let store = store_with(state()).await;

    let loaded = load_agent_entity_state(&store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect("a current record should load")
        .expect("the record exists");
    assert_eq!(loaded.scope(), &scope());

    let missing = load_agent_entity_state(&Store::new(), &scope(), &AgentSchemaPolicy::default())
        .await
        .expect("an absent record is not an error");
    assert!(missing.is_none());
}

// ---------------------------------------------------------------------------
// The run's active limit, and the versions of the records that hold it
// (issue #257).
//
// A record is stamped by what it holds. A run whose grant carries
// `max_active_millis` is stamped run-state version 3 when it accepts its
// assignment, and a ledger whose limits carry it is stamped escrow version 2,
// so a build that does not know the limit refuses the record rather than
// rewriting it without the limit. Everything else stays at the version it had.
// ---------------------------------------------------------------------------

/// The active limit the tests give a run. Nothing reads it for behaviour
/// here, so its size does not matter.
const ACTIVE_MS: u64 = 60_000;

/// The fixture's task definition, with the active limit or without it.
fn task_definition(active: Option<u64>) -> AgentTaskDefinition {
    common::task_definition().with_budgets(AgentBudgetCeilings {
        max_loop_iterations: Some(3),
        max_active_millis: active,
        ..AgentBudgetCeilings::unbounded()
    })
}

/// A task created under [`task_definition`] whose run has accepted its
/// assignment, and will propose an answer in its first turn.
async fn assigned_run(active: Option<u64>) -> common::Fixture {
    let fx = common::Fixture::new(ScriptedDispatcher::new().with_turn(common::proposing_turn()));
    fx.instantiate_agent().await;
    fx.create_task_with(task_definition(active)).await;
    let run = fx.run_snapshot().await.expect("the run accepted");
    assert_eq!(
        run.budget.limits().max_active_millis,
        active,
        "the run's grant carries the definition's active limit, or none"
    );
    fx
}

/// Runs the run to its end, which must be a completion.
async fn run_to_completion(fx: &common::Fixture) {
    fx.pump().await.expect("the loop runs to completion");
    let run = fx.run_snapshot().await.expect("the run exists");
    assert_eq!(run.status, AgentRunStatus::Completed);
}

/// The run's stored record as JSON, read without a schema check, so a stamp
/// the code never wrote cannot be asserted into existence.
async fn stored_run(fx: &common::Fixture) -> Value {
    let record = fx
        .runs
        .load(&common::run_scope().persistence_id())
        .await
        .expect("the run record loads")
        .expect("the run record exists");
    serde_json::to_value(&record.state).expect("the run state serializes")
}

/// The schema version the run's stored record carries.
async fn stored_run_version(fx: &common::Fixture) -> u64 {
    stored_run(fx).await["schema_version"]
        .as_u64()
        .expect("the record carries a numeric schema version")
}

/// The task's stored record as JSON, read without a schema check.
async fn stored_task(fx: &common::Fixture) -> Value {
    let record = fx
        .tasks
        .load(&common::task_scope().persistence_id())
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    serde_json::to_value(&record.state).expect("the task state serializes")
}

/// Rewrites the run's stored record with `edit`, the way an older build would
/// have left it.
async fn rewrite_run(fx: &common::Fixture, edit: impl FnOnce(&mut Value)) {
    let id = common::run_scope().persistence_id();
    let record = fx
        .runs
        .load(&id)
        .await
        .expect("the run record loads")
        .expect("the run record exists");
    let mut value = serde_json::to_value(&record.state).expect("the run state serializes");
    edit(&mut value);
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.runs
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
}

/// A reader whose window for `kind` is `n_plus_one(current)`, as a build
/// that writes `current` reads.
fn reader_at(kind: AgentRecordKind, current: u32) -> AgentSchemaPolicy {
    AgentSchemaPolicy::default().with_compatibility(
        kind,
        AgentSchemaCompatibility::n_plus_one(StateSchemaVersion::new(current)),
    )
}

#[test]
fn the_version_constants_name_both_stamps() {
    assert_eq!(
        INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION,
        StateSchemaVersion::new(2)
    );
    assert_eq!(
        CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION,
        StateSchemaVersion::new(3)
    );
    assert_eq!(
        CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION,
        AgentRecordKind::RunState.current_schema_version()
    );
    assert_eq!(
        INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
        StateSchemaVersion::new(1)
    );
    assert_eq!(
        CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
        StateSchemaVersion::new(3)
    );
    assert_eq!(
        CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
        AgentRecordKind::EscrowLedger.current_schema_version()
    );
    // The escrow ledger reads versions 1 to 3: most tasks still hold version 1.
    let escrow = AgentSchemaPolicy::default().compatibility(AgentRecordKind::EscrowLedger);
    assert_eq!(escrow.minimum_supported(), StateSchemaVersion::new(1));
    assert_eq!(escrow.current(), StateSchemaVersion::new(3));
}

#[tokio::test]
async fn a_run_without_the_active_limit_stays_at_version_2() {
    let fx = assigned_run(None).await;
    assert_eq!(
        stored_run_version(&fx).await,
        2,
        "a run with no active limit holds nothing version 3 adds"
    );

    run_to_completion(&fx).await;
    assert_eq!(
        stored_run_version(&fx).await,
        2,
        "the end gives it the version 2 field, and nothing more"
    );
}

#[tokio::test]
async fn a_run_with_the_active_limit_is_stamped_3_at_acceptance() {
    let fx = assigned_run(Some(ACTIVE_MS)).await;
    assert_eq!(
        stored_run_version(&fx).await,
        3,
        "the acceptance that gives the run the limit stamps the version that knows it"
    );

    run_to_completion(&fx).await;
    assert_eq!(
        stored_run_version(&fx).await,
        3,
        "the end raises a stamp to at least version 2, and never lowers one"
    );
}

#[tokio::test]
async fn a_version_2_reader_refuses_a_version_3_run() {
    let version_2_reader = reader_at(AgentRecordKind::RunState, 2);

    let limited = assigned_run(Some(ACTIVE_MS)).await;
    let error = load_agent_run_state(&limited.runs, &common::run_scope(), &version_2_reader)
        .await
        .expect_err("a build that would drop the active limit must not load the run");
    assert_eq!(error.code(), "schema-version-ahead");

    // The same reader still reads a run that holds nothing version 3 adds.
    let unlimited = assigned_run(None).await;
    load_agent_run_state(&unlimited.runs, &common::run_scope(), &version_2_reader)
        .await
        .expect("a run without the limit stays readable by a version 2 build")
        .expect("the run exists");
}

#[tokio::test]
async fn the_default_policy_still_reads_a_version_1_run() {
    let window = AgentSchemaPolicy::default().compatibility(AgentRecordKind::RunState);
    assert_eq!(window.minimum_supported(), StateSchemaVersion::new(1));
    assert_eq!(window.current(), StateSchemaVersion::new(3));

    // A live run an older build created, before the run state's version 2.
    let fx = assigned_run(None).await;
    rewrite_run(&fx, |value| value["schema_version"] = json!(1)).await;
    let loaded = load_agent_run_state(
        &fx.runs,
        &common::run_scope(),
        &AgentSchemaPolicy::default(),
    )
    .await
    .expect("a version 1 run loads under the default policy")
    .expect("the run exists");
    assert_eq!(loaded.schema_version(), StateSchemaVersion::new(1));

    // Its end raises it to the version that holds the terminal stamp.
    run_to_completion(&fx).await;
    assert_eq!(stored_run_version(&fx).await, 2);

    // A run that ended under an older build: version 1, no terminal stamp.
    // The backfill must still read it, and raises it to 2, not to 3.
    rewrite_run(&fx, |value| {
        value["schema_version"] = json!(1);
        value["run"]
            .as_object_mut()
            .expect("an ended run has a materialized record")
            .remove("terminal_at")
            .expect("the ended run stamped its terminal time");
    })
    .await;
    let report = AgentRunTerminalStampBackfill::new(fx.runs.clone())
        .stamp([common::run_scope()])
        .await
        .expect("the backfill reads the version 1 record");
    assert_eq!(report.stamped, 1, "the backfill repaired it: {report:?}");
    assert!(
        stored_run(&fx).await["run"]["terminal_at"].is_u64(),
        "the repaired record carries its terminal stamp"
    );
    assert_eq!(
        stored_run_version(&fx).await,
        2,
        "the repair gives the record the version 2 field, and nothing version 3 adds"
    );
}

#[tokio::test]
async fn the_terminal_stamp_backfill_never_lowers_a_version_3_run() {
    // A run with the active limit that ended without a terminal stamp: the
    // backfill gives it the stamp and keeps the version it holds.
    let fx = assigned_run(Some(ACTIVE_MS)).await;
    run_to_completion(&fx).await;
    rewrite_run(&fx, |value| {
        value["run"]
            .as_object_mut()
            .expect("an ended run has a materialized record")
            .remove("terminal_at")
            .expect("the ended run stamped its terminal time");
    })
    .await;
    assert_eq!(stored_run_version(&fx).await, 3);

    let report = AgentRunTerminalStampBackfill::new(fx.runs.clone())
        .stamp([common::run_scope()])
        .await
        .expect("the backfill reads the version 3 record");
    assert_eq!(report.stamped, 1, "the backfill repaired it: {report:?}");
    assert!(
        stored_run(&fx).await["run"]["terminal_at"].is_u64(),
        "the repaired record carries its terminal stamp"
    );
    assert_eq!(
        stored_run_version(&fx).await,
        3,
        "the repair raises a stamp to version 2 at most, and never lowers one"
    );
}

#[tokio::test]
async fn an_escrow_ledger_is_stamped_2_only_with_the_active_limit() {
    let limited = AgentEscrowLedger::new(AgentBudgetGrant::from_ceilings(&AgentBudgetCeilings {
        max_active_millis: Some(ACTIVE_MS),
        ..AgentBudgetCeilings::unbounded()
    }));
    assert_eq!(limited.schema_version(), StateSchemaVersion::new(2));
    let unlimited = AgentEscrowLedger::new(AgentBudgetGrant::from_ceilings(
        &AgentBudgetCeilings::unbounded(),
    ));
    assert_eq!(unlimited.schema_version(), StateSchemaVersion::new(1));

    // On the load path: the task holds the ledger, and checks it.
    let version_1_reader = reader_at(AgentRecordKind::EscrowLedger, 1);

    let fx = assigned_run(Some(ACTIVE_MS)).await;
    let task = stored_task(&fx).await;
    assert_eq!(task["task"]["escrow"]["schema_version"], json!(2));
    assert_eq!(
        task["schema_version"],
        json!(1),
        "the task state itself is not stamped"
    );
    let error = load_agent_task_state(&fx.tasks, &common::task_scope(), &version_1_reader)
        .await
        .expect_err("a build that would drop the ledger's active limit must not load the task");
    assert_eq!(error.code(), "schema-version-ahead");

    let fx = assigned_run(None).await;
    let task = stored_task(&fx).await;
    assert_eq!(task["task"]["escrow"]["schema_version"], json!(1));
    load_agent_task_state(&fx.tasks, &common::task_scope(), &version_1_reader)
        .await
        .expect("a ledger without the limit stays readable by a version 1 build")
        .expect("the task exists");
}

/// A task created under `task_tool_calls` whose run is assigned to an agent
/// allowed `agent_tool_calls`.
async fn assigned_to_an_agent(agent_tool_calls: u32, task_tool_calls: u32) -> common::Fixture {
    let fx = common::Fixture::new(ScriptedDispatcher::new());
    let mut envelope = AgentAuthorityEnvelope::empty();
    envelope
        .task_definitions
        .insert(common::task_definition_id());
    envelope.budgets.max_tool_calls = Some(agent_tool_calls);
    fx.instantiate_agent_with_envelope(envelope).await;
    fx.create_task_with(common::task_definition().with_budgets(AgentBudgetCeilings {
        max_tool_calls: Some(task_tool_calls),
        ..AgentBudgetCeilings::unbounded()
    }))
    .await;
    fx
}

/// An agent narrower than its task gives the run a cap, which stamps the
/// task's ledger version 3 (issue #257). A build whose ledger window ends at
/// version 2 would drop the cap on its next write, so it refuses the task.
#[tokio::test]
async fn a_task_whose_ledger_holds_a_cap_is_refused_by_a_version_2_reader() {
    let version_2_reader = reader_at(AgentRecordKind::EscrowLedger, 2);

    let capped = assigned_to_an_agent(4, 50).await;
    let task = stored_task(&capped).await;
    assert_eq!(task["task"]["escrow"]["schema_version"], json!(3));
    assert_eq!(
        task["schema_version"],
        json!(1),
        "the task state itself is not stamped"
    );
    let error = load_agent_task_state(&capped.tasks, &common::task_scope(), &version_2_reader)
        .await
        .expect_err("a build that would drop the run's cap must not load the task");
    assert_eq!(error.code(), "schema-version-ahead");
    load_agent_task_state(
        &capped.tasks,
        &common::task_scope(),
        &AgentSchemaPolicy::default(),
    )
    .await
    .expect("this build reads the capped ledger")
    .expect("the task exists");

    // The same reader still reads a task no wider than its agent: no cap.
    let uncapped = assigned_to_an_agent(100, 50).await;
    assert_eq!(
        stored_task(&uncapped).await["task"]["escrow"]["schema_version"],
        json!(1)
    );
    load_agent_task_state(&uncapped.tasks, &common::task_scope(), &version_2_reader)
        .await
        .expect("a ledger without a cap stays readable by a version 2 build")
        .expect("the task exists");
}

// ---------------------------------------------------------------------------
// The agent's own record (issue #257).
//
// Two envelopes in the agent's record can carry `max_active_millis`: its
// definition's, and the one its admission decision admitted. A setup is not
// held in the record. The write that first gives either the limit stamps the
// record version 2, so a build that does not know the limit refuses it rather
// than rewriting it without the limit. An agent without it stays at version 1.
// ---------------------------------------------------------------------------

/// The agent record a build without the active limit (`ee47f7b3`) wrote
/// through `Instantiate` and `Admit`, captured byte for byte from what it
/// stored, with the inputs `instantiate_agent(None)` and
/// `admit_agent(1, None, "admit")` give.
const AGENT_RECORD_BEFORE: &str = r#"{"schema_version":1,"scope":"acme/support-agent","status":"active","lifecycle_revision":1,"definition":{"schema_version":1,"revision":1,"definition":{"definition_id":"support-v1","description":"Resolves customer support tickets end to end.","instructions":null,"envelope":{"tools":{},"model_profiles":[],"workflow_tools":[],"task_definitions":[],"collaborators":[],"knowledge_spaces":[],"environments":[],"credential_bindings":[],"coordination_capabilities":[],"operation_classes":[],"mandatory_guardrails":[],"budgets":{"max_loop_iterations":null,"max_model_calls":null,"max_tool_calls":null,"max_effects":null,"max_effect_attempts":null,"max_tokens":null,"max_cost_micros":null,"max_wall_clock_millis":null,"max_concurrent_effects":null}},"policies":{"approval":null,"authorization":null,"escalation":null,"guardrail":null,"retention":null}},"provenance":{"principal":{"principal_type":"service","principal_id":"control-plane","display_name":null},"accepted_at":1,"causation_id":"cause-1","audit_ref":"audit-1"}},"settings":{"schema_version":1,"revision":1,"settings":{"instructions":null,"model_profile":null,"sampling":{"temperature_milli":null,"top_p_milli":null,"max_output_tokens":null},"retrieval_limit":null,"revoked_tools":[],"revoked_credential_bindings":[],"guardrail_policy":null,"loop_state_schema_version":null,"memory_schema_version":null},"changes":[],"provenance":{"principal":{"principal_type":"service","principal_id":"control-plane","display_name":null},"accepted_at":1,"causation_id":"cause-1","audit_ref":"audit-1"}},"admission":{"schema_version":1,"operation_classes":["interactive"],"definition_revision":1,"settings_revision":1,"setup_revision":null,"admitted_envelope":{"tools":{},"model_profiles":[],"workflow_tools":[],"task_definitions":[],"collaborators":[],"knowledge_spaces":[],"environments":[],"credential_bindings":[],"coordination_capabilities":[],"operation_classes":[],"mandatory_guardrails":[],"budgets":{"max_loop_iterations":null,"max_model_calls":null,"max_tool_calls":null,"max_effects":null,"max_effect_attempts":null,"max_tokens":null,"max_cost_micros":null,"max_wall_clock_millis":null,"max_concurrent_effects":null}},"evaluator":{"service":"admission-policy"},"verified":[],"constraints":[],"created_at":2,"expires_at":null},"admission_retraction":null,"admission_revision":2,"admission_provenance":null,"applied_operations":[{"operation_id":"command/acme/support-agent/instantiate","outcome":{"status":"active","lifecycle_revision":1,"definition_revision":1,"settings_revision":1,"admission_revision":1}},{"operation_id":"command/acme/support-agent/admit","outcome":{"status":"active","lifecycle_revision":1,"definition_revision":1,"settings_revision":1,"admission_revision":2}}],"updated_at":2}"#;

/// An agent envelope that grants nothing, with the active limit or without
/// it.
fn agent_envelope(active: Option<u64>) -> AgentAuthorityEnvelope {
    let mut envelope = AgentAuthorityEnvelope::empty();
    envelope.budgets.max_active_millis = active;
    envelope
}

fn agent_operation(key: &str) -> AgentOperationId {
    AgentOperationId::for_agent(AgentOperationKind::Command, &scope(), key)
        .expect("the operation id derives")
}

fn agent_definition(active: Option<u64>) -> AgentDefinition {
    AgentDefinition::new(
        AgentDefinitionId::new("support-v1").expect("definition id should be valid"),
        "Resolves customer support tickets end to end.",
        agent_envelope(active),
    )
    .expect("definition should be valid")
}

fn instantiate_agent(active: Option<u64>) -> AgentEntityCommand {
    AgentEntityCommand::Instantiate {
        operation_id: agent_operation("instantiate"),
        definition: Box::new(agent_definition(active)),
        settings: Box::new(AgentSettings::default()),
        provenance: Box::new(provenance()),
    }
}

fn publish_agent(active: Option<u64>, key: &str) -> AgentEntityCommand {
    AgentEntityCommand::PublishDefinition {
        operation_id: agent_operation(key),
        definition: Box::new(agent_definition(active)),
        provenance: Box::new(provenance()),
        expected_revision: None,
    }
}

/// An interactive admission of definition revision `definition` and the
/// first settings, admitting an envelope with the active limit or without
/// it.
fn admit_agent(definition: u64, active: Option<u64>, key: &str) -> AgentEntityCommand {
    let decision = AutonomyAdmissionDecision::new(
        BTreeSet::from([AgentOperationClass::Interactive]),
        AgentRevisionNumber::new(definition),
        AgentRevisionNumber::INITIAL,
        agent_envelope(active),
        AgentAdmissionEvaluator::Service("admission-policy".to_string()),
        BTreeSet::new(),
        AgentTimestampMillis::new(2),
    )
    .expect("an interactive admission is valid");
    AgentEntityCommand::Admit {
        operation_id: agent_operation(key),
        decision: Box::new(decision),
        expected_admission_revision: None,
        provenance: None,
    }
}

fn update_agent_settings(key: &str) -> AgentEntityCommand {
    AgentEntityCommand::UpdateSettings {
        operation_id: agent_operation(key),
        expected_revision: AgentRevisionNumber::INITIAL,
        changes: vec![AgentSettingsChange::RetrievalLimit(4)],
        provenance: Box::new(provenance()),
    }
}

fn retract_agent(key: &str) -> AgentEntityCommand {
    AgentEntityCommand::Retract {
        operation_id: agent_operation(key),
        reason: "re-evaluating".to_string(),
        provenance: Box::new(provenance()),
    }
}

/// Applies `command`, which must be taken, to the agent over `store`.
async fn command_agent(store: &Store, command: AgentEntityCommand) {
    let mut agent = AgentEntityStore::new(scope(), store.clone());
    agent.recover().await.expect("the agent recovers");
    let reply = agent.apply(command).await.expect("the command applies");
    assert!(
        matches!(reply, AgentEntityReply::Applied { .. }),
        "the command is applied: {reply:?}"
    );
}

/// The agent's stored record as JSON, read without a schema check, so a
/// stamp the code never wrote cannot be asserted into existence.
async fn stored_agent(store: &Store) -> Value {
    let record = store
        .load(&scope().persistence_id())
        .await
        .expect("the agent record loads")
        .expect("the agent record exists");
    serde_json::to_value(&record.state).expect("the agent state serializes")
}

/// The schema version the agent's stored record carries.
async fn stored_agent_version(store: &Store) -> u64 {
    stored_agent(store).await["schema_version"]
        .as_u64()
        .expect("the record carries a numeric schema version")
}

/// Whether the agent's stored record carries an active limit anywhere.
async fn stored_agent_carries_the_limit(store: &Store) -> bool {
    stored_agent(store)
        .await
        .to_string()
        .contains("max_active_millis")
}

#[test]
fn the_agent_version_constants_name_both_stamps() {
    assert_eq!(
        INITIAL_AGENT_ENTITY_STATE_SCHEMA_VERSION,
        StateSchemaVersion::new(1)
    );
    assert_eq!(
        CURRENT_AGENT_ENTITY_STATE_SCHEMA_VERSION,
        StateSchemaVersion::new(2)
    );
    // The agent keeps N/N+1: version 1 stays inside its window.
    let window = AgentSchemaPolicy::default().compatibility(AgentRecordKind::EntityState);
    assert_eq!(window.minimum_supported(), StateSchemaVersion::new(1));
    assert_eq!(window.current(), StateSchemaVersion::new(2));
}

#[tokio::test]
async fn an_agent_without_the_active_limit_stays_at_version_1() {
    let store = Store::new();
    command_agent(&store, instantiate_agent(None)).await;
    assert_eq!(stored_agent_version(&store).await, 1, "at instantiation");
    command_agent(&store, publish_agent(None, "publish")).await;
    assert_eq!(stored_agent_version(&store).await, 1, "after a publish");
    command_agent(&store, admit_agent(2, None, "admit")).await;
    assert_eq!(stored_agent_version(&store).await, 1, "after an admission");
    command_agent(&store, update_agent_settings("settings")).await;
    assert_eq!(
        stored_agent_version(&store).await,
        1,
        "after a settings update"
    );
    command_agent(&store, retract_agent("retract")).await;
    assert_eq!(stored_agent_version(&store).await, 1, "after a retraction");
    assert!(!stored_agent_carries_the_limit(&store).await);
}

#[tokio::test]
async fn an_agent_whose_definition_carries_the_active_limit_is_stamped_2() {
    let store = Store::new();
    command_agent(&store, instantiate_agent(Some(ACTIVE_MS))).await;
    assert_eq!(
        stored_agent_version(&store).await,
        2,
        "an instantiation whose definition carries the limit"
    );

    let store = Store::new();
    command_agent(&store, instantiate_agent(None)).await;
    assert_eq!(stored_agent_version(&store).await, 1);
    command_agent(&store, publish_agent(Some(ACTIVE_MS), "publish")).await;
    assert_eq!(
        stored_agent_version(&store).await,
        2,
        "the publish that gives the definition the limit"
    );
}

/// A state built outside the entity, with the public constructor, is
/// stamped by what it holds as the entity stamps it.
#[test]
fn a_state_built_with_the_active_limit_is_stamped_2() {
    let state_with = |active: Option<u64>| {
        let definition = AgentDefinitionRevision::initial(agent_definition(active), provenance());
        let settings =
            SettingsRevision::initial(&definition, AgentSettings::default(), provenance())
                .expect("initial settings should be accepted");
        AgentEntityState::new(scope(), definition, settings, AgentTimestampMillis::new(1))
    };
    assert_eq!(
        state_with(Some(ACTIVE_MS)).schema_version(),
        StateSchemaVersion::new(2)
    );
    assert_eq!(
        state_with(None).schema_version(),
        StateSchemaVersion::new(1)
    );
}

/// The admission's admitted envelope narrows the definition's, and may bound
/// active time where the definition leaves it unbounded.
#[tokio::test]
async fn an_agent_whose_admission_narrows_to_the_active_limit_is_stamped_2() {
    let store = Store::new();
    command_agent(&store, instantiate_agent(None)).await;
    assert_eq!(stored_agent_version(&store).await, 1);
    command_agent(&store, admit_agent(1, Some(ACTIVE_MS), "admit")).await;
    assert_eq!(
        stored_agent_version(&store).await,
        2,
        "the admission that admits an envelope with the limit"
    );
}

#[tokio::test]
async fn an_agent_at_version_2_is_never_lowered() {
    // A publish that takes the limit out of the definition.
    let store = Store::new();
    command_agent(&store, instantiate_agent(Some(ACTIVE_MS))).await;
    command_agent(&store, publish_agent(None, "publish")).await;
    assert!(
        !stored_agent_carries_the_limit(&store).await,
        "the record no longer carries the limit"
    );
    assert_eq!(
        stored_agent_version(&store).await,
        2,
        "a publish without the limit keeps the stamp"
    );

    // A retraction that drops the admission that carried it.
    let store = Store::new();
    command_agent(&store, instantiate_agent(None)).await;
    command_agent(&store, admit_agent(1, Some(ACTIVE_MS), "admit")).await;
    command_agent(&store, retract_agent("retract")).await;
    assert!(
        !stored_agent_carries_the_limit(&store).await,
        "the record no longer carries the limit"
    );
    assert_eq!(
        stored_agent_version(&store).await,
        2,
        "a retraction keeps the stamp"
    );
}

#[tokio::test]
async fn a_version_1_reader_refuses_a_version_2_agent() {
    let version_1_reader = reader_at(AgentRecordKind::EntityState, 1);

    let limited = Store::new();
    command_agent(&limited, instantiate_agent(Some(ACTIVE_MS))).await;
    let error = load_agent_entity_state(&limited, &scope(), &version_1_reader)
        .await
        .expect_err("a build that would drop the active limit must not load the agent");
    assert_eq!(error.code(), "schema-version-ahead");
    // Its entity cannot recover the record either, so no command it takes
    // can rewrite it.
    let mut entity =
        AgentEntityStore::new(scope(), limited.clone()).with_schema_policy(version_1_reader);
    let error = entity
        .recover()
        .await
        .expect_err("a build that would drop the active limit must not recover the agent");
    assert_eq!(error.code(), "schema-version-ahead");

    // The same reader still reads an agent that holds nothing version 2 adds.
    let unlimited = Store::new();
    command_agent(&unlimited, instantiate_agent(None)).await;
    load_agent_entity_state(&unlimited, &scope(), &version_1_reader)
        .await
        .expect("an agent without the limit stays readable by a version 1 build")
        .expect("the agent exists");
}

#[tokio::test]
async fn a_version_1_agent_an_older_build_wrote_still_loads() {
    // The record the older build stored, loaded by default.
    let older: AgentEntityState =
        serde_json::from_str(AGENT_RECORD_BEFORE).expect("the older record decodes");
    let store = store_with(older).await;
    let loaded = load_agent_entity_state(&store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect("a version 1 agent loads under the default policy")
        .expect("the agent exists");
    assert_eq!(loaded.schema_version(), StateSchemaVersion::new(1));
    assert!(loaded.admission().is_some(), "with its admission");
    // A write that adds no limit keeps it at version 1.
    command_agent(&store, update_agent_settings("settings")).await;
    assert_eq!(stored_agent_version(&store).await, 1);

    // This build writes the same agent byte for byte as the older build did.
    let store = Store::new();
    command_agent(&store, instantiate_agent(None)).await;
    command_agent(&store, admit_agent(1, None, "admit")).await;
    let record = store
        .load(&scope().persistence_id())
        .await
        .expect("the agent record loads")
        .expect("the agent record exists");
    assert_eq!(
        serde_json::to_string(&record.state).expect("the agent state serializes"),
        AGENT_RECORD_BEFORE,
        "an agent without the limit encodes as before"
    );
}
