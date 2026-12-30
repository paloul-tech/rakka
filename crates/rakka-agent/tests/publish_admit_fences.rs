//! The fences on `PublishDefinition` and `Admit` (issue #71 item 6).
//!
//! A publish can name the definition revision it expects, and an admission the
//! admission revision it expects; a mismatch is refused rather than applied
//! over a revision the caller never saw. Both fences are optional: a command
//! that names none applies exactly as before, with the same bytes on the wire.
//! An admission can also carry provenance, which the entity records with it.

use std::collections::BTreeSet;

use rakka_agent::{
    load_agent_entity_state, AgentAdmissionEvaluator, AgentAdmissionRequirement,
    AgentAuthorityEnvelope, AgentDefinition, AgentDefinitionId, AgentEntityCommand,
    AgentEntityError, AgentEntityOutcome, AgentEntityReply, AgentEntitySnapshot, AgentEntityState,
    AgentEntityStore, AgentId, AgentModelProfileId, AgentOperationClass, AgentOperationId,
    AgentOperationKind, AgentRevisionNumber, AgentRevisionProvenance, AgentSchemaPolicy,
    AgentScope, AgentSettings, AgentSettingsChange, AgentToolDeclaration, AgentToolId,
    AutonomyAdmissionDecision, TenantId, AGENT_ADMISSION_DETAIL_MAX_LENGTH, AGENT_TERMINATED_CODE,
};
use rakka_agent_workflow::{
    AgentAuditEventId, AgentCausationId, AgentTimestampMillis, PrincipalRef,
};
use rakka_persistence::InMemoryDurableStateStore;

type Store = InMemoryDurableStateStore<AgentEntityState>;

fn scope() -> AgentScope {
    AgentScope::new(
        TenantId::new("acme"),
        AgentId::new("fenced-agent").expect("agent id should be valid"),
    )
    .expect("agent scope should be valid")
}

fn provenance(at: u64) -> AgentRevisionProvenance {
    AgentRevisionProvenance {
        principal: PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "operator-1".to_string(),
            display_name: None,
        },
        accepted_at: AgentTimestampMillis::new(at),
        causation_id: AgentCausationId::new(format!("cause-{at}")),
        audit_ref: AgentAuditEventId::new(format!("audit-{at}")),
    }
}

fn definition(description: &str) -> AgentDefinition {
    let mut envelope = AgentAuthorityEnvelope::empty();
    envelope
        .model_profiles
        .insert(AgentModelProfileId::new("frontier").expect("model profile id should be valid"));
    envelope.tools.insert(
        AgentToolId::new("search").expect("tool id should be valid"),
        AgentToolDeclaration::new(rakka_agent::AgentEffectSafetyClass::ReadOnly),
    );
    AgentDefinition::new(
        AgentDefinitionId::new("fenced-v1").expect("definition id should be valid"),
        description,
        envelope,
    )
    .expect("definition should be valid")
}

fn op(discriminator: &str) -> AgentOperationId {
    AgentOperationId::for_agent(AgentOperationKind::Command, &scope(), discriminator)
        .expect("operation id should be derivable")
}

/// An interactive admission decision: it names no unattended class, so it
/// needs no structural requirement and verifies against any definition.
fn interactive_decision(
    definition_revision: u64,
    settings_revision: u64,
    created_at: u64,
) -> AutonomyAdmissionDecision {
    AutonomyAdmissionDecision::new(
        [AgentOperationClass::Interactive].into_iter().collect(),
        AgentRevisionNumber::new(definition_revision),
        AgentRevisionNumber::new(settings_revision),
        definition("golden").envelope,
        AgentAdmissionEvaluator::Service("admission-policy".to_string()),
        BTreeSet::new(),
        AgentTimestampMillis::new(created_at),
    )
    .expect("an interactive admission decision should be valid")
}

async fn instantiated(store: &Store) -> AgentEntityStore<Store> {
    let mut agent = AgentEntityStore::new(scope(), store.clone());
    agent.recover().await.expect("the agent should recover");
    agent
        .apply(AgentEntityCommand::Instantiate {
            operation_id: op("instantiate"),
            definition: Box::new(definition("Answers questions.")),
            settings: Box::new(AgentSettings::default()),
            provenance: Box::new(provenance(1)),
        })
        .await
        .expect("the agent should instantiate");
    agent
}

async fn load(store: &Store) -> AgentEntityState {
    load_agent_entity_state(store, &scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the agent state should load")
        .expect("the agent should exist")
}

// The bytes both commands encoded to before issue #71 item 6 added their
// fields, captured at `bb15ecaf` by printing the commands the golden tests
// below build. A command that names none of the new fields must still
// encode to exactly these, and these must still decode.
const PUBLISH_DEFINITION_BEFORE: &str = r#"{"publish-definition":{"operation_id":"command/acme/fenced-agent/publish-golden","definition":{"definition_id":"fenced-v1","description":"golden","instructions":null,"envelope":{"tools":{"search":{"safety":"read-only","capabilities":[],"credential_binding":null,"execution_policy":null,"environments":[]}},"model_profiles":["frontier"],"workflow_tools":[],"task_definitions":[],"collaborators":[],"knowledge_spaces":[],"environments":[],"credential_bindings":[],"coordination_capabilities":[],"operation_classes":[],"mandatory_guardrails":[],"budgets":{"max_loop_iterations":null,"max_model_calls":null,"max_tool_calls":null,"max_effects":null,"max_effect_attempts":null,"max_tokens":null,"max_cost_micros":null,"max_wall_clock_millis":null,"max_concurrent_effects":null}},"policies":{"approval":null,"authorization":null,"escalation":null,"guardrail":null,"retention":null}},"provenance":{"principal":{"principal_type":"user","principal_id":"operator-1","display_name":null},"accepted_at":2,"causation_id":"cause-2","audit_ref":"audit-2"}}}"#;

const ADMIT_BEFORE: &str = r#"{"admit":{"operation_id":"command/acme/fenced-agent/admit-golden","decision":{"schema_version":1,"operation_classes":["interactive"],"definition_revision":1,"settings_revision":1,"setup_revision":null,"admitted_envelope":{"tools":{"search":{"safety":"read-only","capabilities":[],"credential_binding":null,"execution_policy":null,"environments":[]}},"model_profiles":["frontier"],"workflow_tools":[],"task_definitions":[],"collaborators":[],"knowledge_spaces":[],"environments":[],"credential_bindings":[],"coordination_capabilities":[],"operation_classes":[],"mandatory_guardrails":[],"budgets":{"max_loop_iterations":null,"max_model_calls":null,"max_tool_calls":null,"max_effects":null,"max_effect_attempts":null,"max_tokens":null,"max_cost_micros":null,"max_wall_clock_millis":null,"max_concurrent_effects":null}},"evaluator":{"service":"admission-policy"},"verified":[],"constraints":[],"created_at":3,"expires_at":null}}}"#;

fn publish(
    discriminator: &str,
    description: &str,
    expected_revision: Option<AgentRevisionNumber>,
) -> AgentEntityCommand {
    AgentEntityCommand::PublishDefinition {
        operation_id: op(discriminator),
        definition: Box::new(definition(description)),
        provenance: Box::new(provenance(2)),
        expected_revision,
    }
}

fn applied(reply: AgentEntityReply) -> AgentEntityOutcome {
    match reply {
        AgentEntityReply::Applied { outcome } => outcome,
        other => panic!("expected an applied transition, got {other:?}"),
    }
}

#[tokio::test]
async fn a_publish_expecting_the_current_definition_revision_applies() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;

    let outcome = applied(
        agent
            .apply(publish(
                "publish-a",
                "Answers more questions.",
                Some(AgentRevisionNumber::INITIAL),
            ))
            .await
            .expect("a publish expecting the current revision applies"),
    );

    assert_eq!(outcome.definition_revision, AgentRevisionNumber::new(2));
}

#[tokio::test]
async fn a_publish_expecting_a_stale_definition_revision_is_refused_and_writes_nothing() {
    // The delayed publish: two publishes both read revision 1. The first
    // applies; the second, arriving late, must not publish over a revision
    // its sender never saw.
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    agent
        .apply(publish(
            "publish-a",
            "First.",
            Some(AgentRevisionNumber::INITIAL),
        ))
        .await
        .expect("the first publish applies");

    let error = agent
        .apply(publish(
            "publish-b",
            "Late.",
            Some(AgentRevisionNumber::INITIAL),
        ))
        .await
        .expect_err("a publish expecting a superseded revision is refused");
    assert_eq!(error.code(), "stale-definition-revision");
    assert!(
        error
            .to_string()
            .contains("expected definition revision 1 but revision 2 is current"),
        "{error}"
    );
    let state = load(&store).await;
    assert_eq!(state.definition().revision(), AgentRevisionNumber::new(2));
    assert_eq!(state.definition().definition().description, "First.");
    assert!(
        state
            .applied_operations()
            .outcome(&op("publish-b"))
            .is_none(),
        "a refused publish leaves no trace in the operation log"
    );

    // A refusal writes nothing, so the corrected retry under the same
    // operation id is still accepted.
    let outcome = applied(
        agent
            .apply(publish(
                "publish-b",
                "Late.",
                Some(AgentRevisionNumber::new(2)),
            ))
            .await
            .expect("the corrected retry applies"),
    );
    assert_eq!(outcome.definition_revision, AgentRevisionNumber::new(3));
}

#[tokio::test]
async fn a_publish_without_an_expectation_applies_unchecked() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;

    agent
        .apply(publish("publish-a", "First.", None))
        .await
        .expect("an unfenced publish applies");
    let outcome = applied(
        agent
            .apply(publish("publish-b", "Second.", None))
            .await
            .expect("an unfenced publish applies over any revision"),
    );

    assert_eq!(outcome.definition_revision, AgentRevisionNumber::new(3));
}

#[tokio::test]
async fn a_replayed_publish_answers_its_original_outcome_after_its_expectation_went_stale() {
    // The operation log answers before any check: a re-drive of a publish
    // that already applied is a duplicate, never a stale-revision refusal.
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    let first = publish("publish-a", "First.", Some(AgentRevisionNumber::INITIAL));
    agent
        .apply(first.clone())
        .await
        .expect("the first publish applies");
    agent
        .apply(publish(
            "publish-b",
            "Second.",
            Some(AgentRevisionNumber::new(2)),
        ))
        .await
        .expect("the second publish applies");

    let reply = agent
        .apply(first)
        .await
        .expect("a replay answers from the operation log");

    match reply {
        AgentEntityReply::Duplicate { outcome } => {
            assert_eq!(outcome.definition_revision, AgentRevisionNumber::new(2));
        }
        other => panic!("expected a duplicate, got {other:?}"),
    }
}

#[tokio::test]
async fn a_terminated_agent_refuses_a_stale_publish_as_terminated() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    agent
        .apply(AgentEntityCommand::Terminate {
            operation_id: op("terminate"),
            expected_lifecycle_revision: AgentRevisionNumber::INITIAL,
            provenance: Box::new(provenance(3)),
        })
        .await
        .expect("the agent terminates");

    let error = agent
        .apply(publish(
            "publish-a",
            "Too late.",
            Some(AgentRevisionNumber::new(9)),
        ))
        .await
        .expect_err("a terminated agent accepts no publish");

    assert_eq!(error.code(), AGENT_TERMINATED_CODE);
}

fn golden_publish(expected_revision: Option<AgentRevisionNumber>) -> AgentEntityCommand {
    AgentEntityCommand::PublishDefinition {
        operation_id: op("publish-golden"),
        definition: Box::new(definition("golden")),
        provenance: Box::new(provenance(2)),
        expected_revision,
    }
}

#[test]
fn a_publish_without_an_expectation_keeps_its_pre_change_bytes() {
    let unfenced = golden_publish(None);
    assert_eq!(
        serde_json::to_string(&unfenced).expect("the publish serializes"),
        PUBLISH_DEFINITION_BEFORE
    );
    let decoded: AgentEntityCommand = serde_json::from_str(PUBLISH_DEFINITION_BEFORE)
        .expect("a publish from an earlier build decodes");
    assert_eq!(decoded, unfenced);

    let fenced = golden_publish(Some(AgentRevisionNumber::new(4)));
    let encoded = serde_json::to_string(&fenced).expect("the fenced publish serializes");
    assert!(encoded.contains(r#""expected_revision":4"#), "{encoded}");
    let decoded: AgentEntityCommand =
        serde_json::from_str(&encoded).expect("the fenced publish decodes");
    assert_eq!(decoded, fenced);
}

fn admit_command(
    discriminator: &str,
    decision: AutonomyAdmissionDecision,
    expected_admission_revision: Option<AgentRevisionNumber>,
    provenance: Option<AgentRevisionProvenance>,
) -> AgentEntityCommand {
    AgentEntityCommand::Admit {
        operation_id: op(discriminator),
        decision: Box::new(decision),
        expected_admission_revision,
        provenance: provenance.map(Box::new),
    }
}

fn retract_command(discriminator: &str, reason: &str, at: u64) -> AgentEntityCommand {
    AgentEntityCommand::Retract {
        operation_id: op(discriminator),
        reason: reason.to_string(),
        provenance: Box::new(provenance(at)),
    }
}

async fn described(agent: &mut AgentEntityStore<Store>) -> AgentEntitySnapshot {
    match agent
        .apply(AgentEntityCommand::Describe)
        .await
        .expect("describe answers")
    {
        AgentEntityReply::Snapshot(Some(snapshot)) => *snapshot,
        other => panic!("expected a snapshot, got {other:?}"),
    }
}

#[tokio::test]
async fn an_admit_expecting_the_current_admission_revision_applies_and_advances_it() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    assert_eq!(
        load(&store).await.admission_revision(),
        AgentRevisionNumber::INITIAL
    );
    assert_eq!(
        described(&mut agent).await.admission_revision,
        AgentRevisionNumber::INITIAL
    );

    let outcome = applied(
        agent
            .apply(admit_command(
                "admit-a",
                interactive_decision(1, 1, 3),
                Some(AgentRevisionNumber::INITIAL),
                Some(provenance(5)),
            ))
            .await
            .expect("an admission expecting the current revision applies"),
    );

    assert_eq!(outcome.admission_revision, AgentRevisionNumber::new(2));
    let state = load(&store).await;
    assert!(state.admission().is_some());
    assert_eq!(state.admission_revision(), AgentRevisionNumber::new(2));
    assert_eq!(
        described(&mut agent).await.admission_revision,
        AgentRevisionNumber::new(2)
    );
}

#[tokio::test]
async fn an_admit_sent_before_a_retract_is_refused_after_it() {
    // The fail-open case the fence closes: an admission decided before a
    // retraction, and delivered after it, must not re-admit the agent.
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    let read = load(&store).await.admission_revision();

    let outcome = applied(
        agent
            .apply(retract_command("retract", "rotation", 4))
            .await
            .expect("the retraction applies"),
    );
    assert_eq!(outcome.admission_revision, AgentRevisionNumber::new(2));

    let error = agent
        .apply(admit_command(
            "admit-a",
            interactive_decision(1, 1, 3),
            Some(read),
            Some(provenance(5)),
        ))
        .await
        .expect_err("an admission from before the retraction is refused");
    assert_eq!(error.code(), "stale-admission-revision");
    assert!(
        error
            .to_string()
            .contains("expected admission revision 1 but revision 2 is current"),
        "{error}"
    );
    let state = load(&store).await;
    assert!(state.admission().is_none(), "the agent stays unadmitted");
    assert_eq!(
        state
            .admission_retraction()
            .expect("the retraction is kept")
            .reason,
        "rotation"
    );
    assert_eq!(state.admission_revision(), AgentRevisionNumber::new(2));

    // Without an expectation the admission applies unchecked, as before.
    agent
        .apply(admit_command(
            "admit-a",
            interactive_decision(1, 1, 3),
            None,
            Some(provenance(5)),
        ))
        .await
        .expect("an unfenced admission applies");
    assert!(load(&store).await.admission().is_some());
}

/// Publishes an unfenced second definition, so a decision that evaluated
/// definition revision 1 is stale.
async fn move_the_definition_on(agent: &mut AgentEntityStore<Store>) {
    agent
        .apply(publish("publish-next", "Moved on.", None))
        .await
        .expect("the definition moves on");
}

#[tokio::test]
async fn the_admission_expectation_is_checked_before_the_decision_revisions() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    move_the_definition_on(&mut agent).await;

    let error = agent
        .apply(admit_command(
            "admit-a",
            interactive_decision(1, 1, 3),
            Some(AgentRevisionNumber::new(5)),
            None,
        ))
        .await
        .expect_err("both the expectation and the decision are stale");

    assert!(
        error.to_string().contains("expected admission revision 5"),
        "the caller's stale view is reported first: {error}"
    );
}

#[tokio::test]
async fn a_matching_expectation_still_answers_a_stale_decision() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    move_the_definition_on(&mut agent).await;

    let error = agent
        .apply(admit_command(
            "admit-a",
            interactive_decision(1, 1, 3),
            Some(AgentRevisionNumber::INITIAL),
            None,
        ))
        .await
        .expect_err("the decision evaluated a superseded definition");

    assert_eq!(error.code(), "stale-admission-revision");
    assert!(
        error
            .to_string()
            .contains("evaluated definition revision 1"),
        "{error}"
    );
}

#[tokio::test]
async fn a_refused_admit_changes_neither_the_admission_revision_nor_its_provenance() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    agent
        .apply(admit_command(
            "admit-a",
            interactive_decision(1, 1, 3),
            Some(AgentRevisionNumber::INITIAL),
            Some(provenance(5)),
        ))
        .await
        .expect("the first admission applies");
    let unchanged = |state: &AgentEntityState| {
        assert_eq!(state.admission_revision(), AgentRevisionNumber::new(2));
        assert_eq!(state.admission_provenance(), Some(&provenance(5)));
    };

    let refused_with = |error: &AgentEntityError, code: &str, detail: &str| {
        assert_eq!(error.code(), code, "{error}");
        assert!(error.to_string().contains(detail), "{error}");
    };

    // A stale expectation.
    let error = agent
        .apply(admit_command(
            "admit-stale-expectation",
            interactive_decision(1, 1, 6),
            Some(AgentRevisionNumber::INITIAL),
            Some(provenance(6)),
        ))
        .await
        .expect_err("a stale expectation is refused");
    refused_with(
        &error,
        "stale-admission-revision",
        "expected admission revision 1",
    );
    unchanged(&load(&store).await);

    // A decision the definition fails: an unattended class against a
    // definition that names none of the policies unattended work needs.
    let unverifiable = AutonomyAdmissionDecision::new(
        [AgentOperationClass::BoundedAsync].into_iter().collect(),
        AgentRevisionNumber::INITIAL,
        AgentRevisionNumber::INITIAL,
        definition("golden").envelope,
        AgentAdmissionEvaluator::Service("admission-policy".to_string()),
        AgentAdmissionRequirement::ALL.into_iter().collect(),
        AgentTimestampMillis::new(7),
    )
    .expect("a complete unattended decision");
    let error = agent
        .apply(admit_command(
            "admit-unverifiable",
            unverifiable,
            Some(AgentRevisionNumber::new(2)),
            Some(provenance(7)),
        ))
        .await
        .expect_err("a decision the definition fails is refused");
    refused_with(&error, "admission-requirement-unmet", "bounded-budgets");
    unchanged(&load(&store).await);

    // A stale decision.
    move_the_definition_on(&mut agent).await;
    let error = agent
        .apply(admit_command(
            "admit-stale-decision",
            interactive_decision(1, 1, 8),
            Some(AgentRevisionNumber::new(2)),
            Some(provenance(8)),
        ))
        .await
        .expect_err("a stale decision is refused");
    refused_with(
        &error,
        "stale-admission-revision",
        "evaluated definition revision 1",
    );
    unchanged(&load(&store).await);
}

/// The admission revision counts admissions and retractions only: a settings
/// update, a suspension and a resume leave it, and the admission, alone.
#[tokio::test]
async fn settings_and_lifecycle_commands_leave_the_admission_revision_alone() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    agent
        .apply(admit_command(
            "admit-a",
            interactive_decision(1, 1, 3),
            None,
            Some(provenance(5)),
        ))
        .await
        .expect("the admission applies");
    let admitted = load(&store).await;
    assert_eq!(admitted.admission_revision(), AgentRevisionNumber::new(2));

    let commands = [
        AgentEntityCommand::UpdateSettings {
            operation_id: op("settings"),
            expected_revision: AgentRevisionNumber::INITIAL,
            changes: vec![AgentSettingsChange::ModelProfile(
                AgentModelProfileId::new("frontier").expect("model profile id should be valid"),
            )],
            provenance: Box::new(provenance(6)),
        },
        AgentEntityCommand::Suspend {
            operation_id: op("suspend"),
            expected_lifecycle_revision: AgentRevisionNumber::INITIAL,
            provenance: Box::new(provenance(7)),
        },
        AgentEntityCommand::Resume {
            operation_id: op("resume"),
            expected_lifecycle_revision: AgentRevisionNumber::new(2),
            provenance: Box::new(provenance(8)),
        },
    ];
    for command in commands {
        let name = format!("{command:?}");
        let outcome = applied(agent.apply(command).await.expect("the command applies"));
        assert_eq!(
            outcome.admission_revision,
            AgentRevisionNumber::new(2),
            "{name}"
        );
        let state = load(&store).await;
        assert_eq!(state.admission(), admitted.admission(), "{name}");
        assert_eq!(state.admission_provenance(), Some(&provenance(5)), "{name}");
    }
}

#[tokio::test]
async fn an_admit_records_its_provenance_and_a_retract_clears_it() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;

    agent
        .apply(admit_command(
            "admit-a",
            interactive_decision(1, 1, 6),
            None,
            Some(provenance(7)),
        ))
        .await
        .expect("the admission applies");
    let state = load(&store).await;
    assert_eq!(state.admission_provenance(), Some(&provenance(7)));
    assert_eq!(
        state.updated_at(),
        AgentTimestampMillis::new(7),
        "an admission that carries provenance is accepted at its time"
    );

    // Straight over the first admission, with no retraction between: the
    // earlier admission's provenance describes a different decision, so it
    // must not carry over.
    agent
        .apply(admit_command(
            "admit-b",
            interactive_decision(1, 1, 9),
            None,
            None,
        ))
        .await
        .expect("an admission without provenance applies");
    let state = load(&store).await;
    assert!(
        state.admission_provenance().is_none(),
        "an admission without provenance records none, not the previous one's"
    );
    assert_eq!(
        state.updated_at(),
        AgentTimestampMillis::new(9),
        "without provenance the decision's own time stands"
    );

    agent
        .apply(admit_command(
            "admit-c",
            interactive_decision(1, 1, 10),
            None,
            Some(provenance(11)),
        ))
        .await
        .expect("the admission applies");
    assert_eq!(
        load(&store).await.admission_provenance(),
        Some(&provenance(11))
    );

    agent
        .apply(retract_command("retract", "rotation", 12))
        .await
        .expect("the retraction applies");
    assert!(load(&store).await.admission_provenance().is_none());
}

#[tokio::test]
async fn a_retract_advances_the_admission_revision_on_an_agent_never_admitted() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;

    let outcome = applied(
        agent
            .apply(retract_command("retract", "never admitted", 4))
            .await
            .expect("the retraction applies"),
    );

    assert_eq!(outcome.admission_revision, AgentRevisionNumber::new(2));
}

#[tokio::test]
async fn a_retract_refused_for_its_reason_does_not_advance_the_admission_revision() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;

    agent
        .apply(retract_command(
            "retract",
            &"x".repeat(AGENT_ADMISSION_DETAIL_MAX_LENGTH + 1),
            4,
        ))
        .await
        .expect_err("an unbounded reason is refused");

    assert_eq!(
        load(&store).await.admission_revision(),
        AgentRevisionNumber::INITIAL
    );
}

#[tokio::test]
async fn a_replayed_admit_answers_its_original_outcome_after_a_later_retract() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    let admission = admit_command(
        "admit-a",
        interactive_decision(1, 1, 3),
        Some(AgentRevisionNumber::INITIAL),
        Some(provenance(5)),
    );
    agent
        .apply(admission.clone())
        .await
        .expect("the admission applies");
    let outcome = applied(
        agent
            .apply(retract_command("retract", "rotation", 6))
            .await
            .expect("the retraction applies"),
    );
    assert_eq!(outcome.admission_revision, AgentRevisionNumber::new(3));

    let reply = agent
        .apply(admission)
        .await
        .expect("a replay answers from the operation log");

    match reply {
        AgentEntityReply::Duplicate { outcome } => {
            assert_eq!(outcome.admission_revision, AgentRevisionNumber::new(2));
        }
        other => panic!("expected a duplicate, got {other:?}"),
    }
    assert!(
        load(&store).await.admission().is_none(),
        "a replay does not re-admit"
    );
}

fn golden_admit(
    expected_admission_revision: Option<AgentRevisionNumber>,
    provenance: Option<AgentRevisionProvenance>,
) -> AgentEntityCommand {
    admit_command(
        "admit-golden",
        interactive_decision(1, 1, 3),
        expected_admission_revision,
        provenance,
    )
}

#[test]
fn an_admit_without_its_new_fields_keeps_its_pre_change_bytes() {
    let unfenced = golden_admit(None, None);
    assert_eq!(
        serde_json::to_string(&unfenced).expect("the admission serializes"),
        ADMIT_BEFORE
    );
    let decoded: AgentEntityCommand =
        serde_json::from_str(ADMIT_BEFORE).expect("an admission from an earlier build decodes");
    assert_eq!(decoded, unfenced);

    let fenced = golden_admit(Some(AgentRevisionNumber::new(3)), Some(provenance(8)));
    let encoded = serde_json::to_string(&fenced).expect("the fenced admission serializes");
    assert!(
        encoded.contains(r#""expected_admission_revision":3"#),
        "{encoded}"
    );
    let decoded: AgentEntityCommand =
        serde_json::from_str(&encoded).expect("the fenced admission decodes");
    assert_eq!(decoded, fenced);
}

/// Removes `key` from every object in `value`, as a build before issue #71
/// item 6 would have written it: without the field at all.
fn strip(value: &mut serde_json::Value, key: &str) {
    match value {
        serde_json::Value::Object(map) => {
            map.remove(key);
            for child in map.values_mut() {
                strip(child, key);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                strip(item, key);
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn records_written_before_the_admission_revision_decode_to_its_defaults() {
    let store = Store::new();
    let mut agent = instantiated(&store).await;
    let outcome = applied(
        agent
            .apply(admit_command(
                "admit-a",
                interactive_decision(1, 1, 3),
                None,
                Some(provenance(5)),
            ))
            .await
            .expect("the admission applies"),
    );
    assert_eq!(outcome.admission_revision, AgentRevisionNumber::new(2));

    let mut state = serde_json::to_value(load(&store).await).expect("the state serializes");
    strip(&mut state, "admission_revision");
    strip(&mut state, "admission_provenance");
    let state: AgentEntityState =
        serde_json::from_value(state).expect("a state without the new fields decodes");
    assert_eq!(state.admission_revision(), AgentRevisionNumber::INITIAL);
    assert!(state.admission_provenance().is_none());
    assert_eq!(
        state
            .applied_operations()
            .outcome(&op("admit-a"))
            .expect("the admission is in the operation log")
            .admission_revision,
        AgentRevisionNumber::INITIAL
    );

    let mut snapshot =
        serde_json::to_value(described(&mut agent).await).expect("the snapshot serializes");
    strip(&mut snapshot, "admission_revision");
    let snapshot: AgentEntitySnapshot =
        serde_json::from_value(snapshot).expect("a snapshot without the field decodes");
    assert_eq!(snapshot.admission_revision, AgentRevisionNumber::INITIAL);

    let mut reply =
        serde_json::to_value(AgentEntityReply::Applied { outcome }).expect("the reply serializes");
    strip(&mut reply, "admission_revision");
    match serde_json::from_value(reply).expect("a reply without the field decodes") {
        AgentEntityReply::Applied { outcome } => {
            assert_eq!(outcome.admission_revision, AgentRevisionNumber::INITIAL);
        }
        other => panic!("expected an applied reply, got {other:?}"),
    }
}
