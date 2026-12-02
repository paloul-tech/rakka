//! The fences on `PublishDefinition` and `Admit` (issue #71 item 6).
//!
//! A publish can name the definition revision it expects, and an admission the
//! admission revision it expects; a mismatch is refused rather than applied
//! over a revision the caller never saw. Both fences are optional: a command
//! that names none applies exactly as before, with the same bytes on the wire.
//! An admission can also carry provenance, which the entity records with it.

use std::collections::BTreeSet;

use rakka_agent::{
    load_agent_entity_state, AgentAdmissionEvaluator, AgentAuthorityEnvelope, AgentDefinition,
    AgentDefinitionId, AgentEntityCommand, AgentEntityOutcome, AgentEntityReply, AgentEntityState,
    AgentEntityStore, AgentId, AgentModelProfileId, AgentOperationClass, AgentOperationId,
    AgentOperationKind, AgentRevisionNumber, AgentRevisionProvenance, AgentSchemaPolicy,
    AgentScope, AgentSettings, AgentToolDeclaration, AgentToolId, AutonomyAdmissionDecision,
    TenantId, AGENT_TERMINATED_CODE,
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
