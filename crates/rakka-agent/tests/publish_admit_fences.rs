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
    AgentDefinitionId, AgentEntityCommand, AgentEntityState, AgentEntityStore, AgentId,
    AgentModelProfileId, AgentOperationClass, AgentOperationId, AgentOperationKind,
    AgentRevisionProvenance, AgentSchemaPolicy, AgentScope, AgentSettings, AgentToolDeclaration,
    AgentToolId, AutonomyAdmissionDecision, TenantId,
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
        rakka_agent::AgentRevisionNumber::new(definition_revision),
        rakka_agent::AgentRevisionNumber::new(settings_revision),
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
