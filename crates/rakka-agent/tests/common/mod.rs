//! The shared task-and-run fixture the integration tests drive entities with.
//!
//! One durable store per entity class, one clock, and the router that carries
//! the assignment from the task to the run and the proposal back again.
//! Entities are created on demand and thrown away, because that is what a
//! sharded entity does: it is materialized on its owner, transitions, and
//! passivates. Nothing but the stores survives between calls — so every call
//! is already a restart.
//!
//! The fixture is generic over the model adapter its [`ScriptedDispatcher`]
//! answers with, and every durable store — task, agent, and run — is a
//! [`CrashingStateStore`], which behaves as a plain in-memory store until a
//! test arms a [`CrashPoint`] (`fx.runs.crash_at(..)`, `fx.tasks.crash_at(..)`,
//! `fx.agents.crash_at(..)`) — one fixture serves the happy path, the adapter
//! matrix, and the crash matrix alike.

// Each integration-test binary compiles this module independently and uses a
// different subset of it; what one binary leaves unused is not dead code.
#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rakka_agent::testkit::{
    run_entity, CrashingStateStore, DeferredExchangeRouter, DeterministicModelAdapter,
    InProcessRunEntityTransport, InProcessRunResultDelivery, InProcessTaskEntityTransport,
    InProcessWakeDelivery, KillSwitchProbe, RecordingToolExecutor, ScriptedCredentialResolver,
    ScriptedDispatcher, SharedAtomicWorkflowClock,
};
use rakka_agent::{
    delegation_result_operation_id, AgentA2aSendExecutor, AgentA2aSendFinding,
    AgentAuthorityEnvelope, AgentAuthorityRefusal, AgentBudgetAllocation, AgentBudgetCeilings,
    AgentBudgetDimension, AgentContinuousGoalSpec, AgentDefinition, AgentDefinitionId,
    AgentDelegationId, AgentDelegationRecord, AgentDelegationReport, AgentDelegationStatus,
    AgentDispatchAuthority, AgentDispatchDecision, AgentDispatchFuture, AgentDispatchPass,
    AgentDispatchToolExecutor, AgentEffectPolicies, AgentEffectSpec, AgentEntityAddress,
    AgentEntityAuthority, AgentEntityClass, AgentEntityCommand, AgentEntityState, AgentEntityStore,
    AgentEpochSpec, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
    AgentExchangeRouter, AgentFanInPolicy, AgentGoalId, AgentGoalMode, AgentId, AgentModelAdapter,
    AgentModelTurn, AgentOperationId, AgentOperationKind, AgentPolicyRef, AgentRevisionNumber,
    AgentRevisionProvenance, AgentRunEffect, AgentRunEffectDispatcher, AgentRunEffectSink,
    AgentRunEffectStatus, AgentRunEntityStore, AgentRunMemory, AgentRunScope, AgentRunSnapshot,
    AgentRunState, AgentRunStatus, AgentRunTerminalReason, AgentSchemaId, AgentSchemaRef,
    AgentScope, AgentSettings, AgentSettingsChange, AgentSetupRevision, AgentTaskContent,
    AgentTaskCreation, AgentTaskDefinition, AgentTaskDefinitionId, AgentTaskEntityCommand,
    AgentTaskEntityStore, AgentTaskId, AgentTaskResultCheck, AgentTaskResultRule, AgentTaskRuleId,
    AgentTaskScope, AgentTaskSnapshot, AgentTaskState, AgentTaskStatus, AgentToolAuthority,
    AgentToolBinding, AgentToolCallId, AgentToolCallRequest, AgentToolDeclaration,
    AgentToolDescriptor, AgentToolKind, AgentToolRegistry, AgentWakeBinding, AgentWakeOccurrence,
    AgentWakePolicy, AgentWakePolicyRevision, AgentWakeScanner, AgentWakeScannerSettings,
    AgentWakeTimerEntry, AgentWakeTimerStore, AgentWakeTimerStoreState, AgentWakeTriggerKind,
    InMemoryAgentRunEffectSink, InMemoryAgentTaskHistoryStore, ScheduleRevision, TenantId,
    WorkflowAgentRunEffectSink, AGENT_DELEGATION_RESULT_PAYLOAD_TYPE,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::substrate::WorkflowState;
use rakka_agent_workflow::{
    AgentAuditEventId, AgentCausationId, AgentCorrelationId, AgentDispatcherFleetSettings,
    AgentDispatcherFleetState, AgentDispatcherWorkerId, AgentEphemeralCredential,
    AgentTimestampMillis, PrincipalRef,
};

/// Durable store for the task entity class; a pass-through until a crash
/// point is armed.
pub type TaskStore = CrashingStateStore<AgentTaskState>;
/// Durable store for the agent entity class; a pass-through until a crash
/// point is armed.
pub type AgentStore = CrashingStateStore<AgentEntityState>;
/// Durable store for the run entity class; a pass-through until a crash point
/// is armed.
pub type RunStore = CrashingStateStore<AgentRunState>;
/// Durable store for the shared wake-timer index; a pass-through until a
/// crash point is armed.
pub type WakeStore = CrashingStateStore<AgentWakeTimerStoreState>;

/// The crash-armable team store every fixture wires.
pub type TeamStore = CrashingStateStore<rakka_agent::AgentTeamState>;
pub type ConversationStore = CrashingStateStore<rakka_agent::AgentConversationState>;
/// The wake delivery the scanner injects admission commands through.
pub type WakeDelivery = InProcessWakeDelivery<TaskStore, AgentStore, InMemoryAgentTaskHistoryStore>;
/// The scanner the wake tests drive.
pub type WakeScanner = AgentWakeScanner<WakeStore, WakeDelivery, SharedAtomicWorkflowClock>;

pub const TENANT: &str = "acme";
pub const AGENT: &str = "support-agent";
pub const TASK: &str = "ticket-1";
pub const TASK_DEFINITION: &str = "resolve-ticket";
pub const GOAL: &str = "nightly-reconciliation";

pub fn tenant() -> TenantId {
    TenantId::new(TENANT)
}

pub fn agent_id() -> AgentId {
    AgentId::new(AGENT).expect("agent id should be valid")
}

pub fn agent_scope() -> AgentScope {
    AgentScope::new(tenant(), agent_id()).expect("agent scope should be valid")
}

pub fn task_scope() -> AgentTaskScope {
    AgentTaskScope::new(
        tenant(),
        rakka_agent::AgentTaskId::new(TASK).expect("task id should be valid"),
    )
    .expect("task scope should be valid")
}

pub fn run_scope() -> AgentRunScope {
    let run = rakka_agent::run_id_for_assignment(
        task_scope().task(),
        rakka_agent::AgentAssignmentGeneration::new(1),
    )
    .expect("the run id should be derivable");
    AgentRunScope::new(tenant(), agent_id(), run).expect("run scope should be valid")
}

/// The `Instantiate` operation id for one scope, derived from the envelope
/// it applies.
///
/// Derived, never fixed: the agent entity answers a repeated `Instantiate`
/// under the *same* operation id as `Duplicate`-Ok without applying the new
/// envelope, while a different id refuses `AlreadyInstantiated`. A fixed
/// discriminator made every fixture helper's id identical, so a capability
/// helper called after a plain instantiate on the same scope silently
/// granted nothing while its `.expect` passed — and the test then asserted
/// against the guard it believed it had armed. Deriving the discriminator
/// from the envelope keeps same-envelope replays idempotent and makes a
/// differing-envelope re-instantiate fail loudly at the fixture.
pub fn instantiate_operation_id(
    scope: &AgentScope,
    envelope: &AgentAuthorityEnvelope,
) -> AgentOperationId {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    serde_json::to_string(envelope)
        .expect("the envelope serializes")
        .hash(&mut hasher);
    AgentOperationId::for_agent(
        AgentOperationKind::DefinitionUpdate,
        scope,
        format!("{:016x}", hasher.finish()),
    )
    .expect("operation id should be derivable")
}

pub fn task_definition_id() -> AgentTaskDefinitionId {
    AgentTaskDefinitionId::new(TASK_DEFINITION).expect("task definition id should be valid")
}

pub fn goal_id() -> AgentGoalId {
    AgentGoalId::new(GOAL).expect("goal id should be valid")
}

/// A minimal valid goal contract for the fixture goal: policy-sourced
/// criteria at the initial revision, unbounded budgets, and the default
/// (park) exhaustion policy.
pub fn goal_spec() -> rakka_agent::AgentGoalSpec {
    rakka_agent::AgentGoalSpec {
        owner: PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "goal-owner".to_string(),
            display_name: None,
        },
        objective: rakka_agent::AgentGoalObjective {
            artifact: None,
            summary: "resolve the fixture ticket to the owner's satisfaction".to_string(),
        },
        criteria: rakka_agent::AgentGoalCriteria {
            source: rakka_agent::AgentGoalCriteriaSource::Policy(
                AgentPolicyRef::new("ticket-resolved").expect("the policy ref is valid"),
            ),
            revision: AgentRevisionNumber::INITIAL,
            digest: None,
        },
        priority: None,
        deadline: None,
        cancellation: None,
        allocation: AgentBudgetAllocation::unbounded(),
        limits: rakka_agent::AgentBudgetLimits::unbounded(),
        delegation: None,
        fan_in: None,
        exhaustion: rakka_agent::AgentGoalExhaustionPolicy::default(),
        allowed_skills: Default::default(),
        allowed_tools: Default::default(),
        allowed_workflows: Default::default(),
        knowledge_spaces: Default::default(),
        environments: Default::default(),
        evaluator: None,
        required_evidence: Default::default(),
        escalation: None,
        terminal_decision: None,
        stagnation: None,
        stagnation_policy: Default::default(),
        settings_revision: None,
        policy_revision: None,
    }
}

/// The fixture goal contract with a configured completion evaluator and one
/// required evidence class: under it, a criteria decision may only arrive
/// through the goal-evaluation exchange.
pub fn goal_spec_with_evaluator() -> rakka_agent::AgentGoalSpec {
    let mut spec = goal_spec();
    spec.evaluator =
        Some(AgentPolicyRef::new("ticket-evaluator").expect("the policy ref is valid"));
    spec.required_evidence = ["artifact".to_string()].into_iter().collect();
    spec
}

/// The fixture goal contract with a stagnation policy: repeated-result trips
/// at `repeated` consecutive identical completions under `action`.
pub fn goal_spec_with_stagnation(
    repeated: u32,
    action: rakka_agent::AgentGoalStagnationAction,
) -> rakka_agent::AgentGoalSpec {
    let mut spec = goal_spec();
    spec.stagnation = Some(AgentPolicyRef::new("no-repeats").expect("the policy ref is valid"));
    spec.stagnation_policy = rakka_agent::AgentGoalStagnationPolicy {
        repeated_result_epochs: Some(repeated),
        no_progress_epochs: None,
        default: action,
        overrides: Default::default(),
    };
    spec
}

/// The creation draft instituting the fixture goal.
pub fn goal_spec_draft(
    spec: rakka_agent::AgentGoalSpec,
    activate: bool,
) -> rakka_agent::AgentGoalSpecDraft {
    rakka_agent::AgentGoalSpecDraft {
        spec,
        provenance: provenance(1),
        activate_on_creation: activate,
    }
}

/// The evaluation reference a criteria decision on the fixture goal rests on,
/// assessed at the initial criteria revision.
pub fn goal_evaluation() -> rakka_agent::AgentGoalEvaluationRef {
    rakka_agent::AgentGoalEvaluationRef {
        evaluator: AgentPolicyRef::new("ticket-evaluator").expect("the policy ref is valid"),
        criteria_revision: AgentRevisionNumber::INITIAL,
        evidence: None,
        digest: None,
        evaluation_id: None,
        method: None,
        evidence_items: Vec::new(),
    }
}

/// The evaluation request the fixture's coordinator commits: a deterministic
/// assertion as the configured evaluator, presenting one classed evidence
/// artifact at `criteria_revision`.
pub fn goal_evaluation_request(
    criteria_revision: AgentRevisionNumber,
) -> rakka_agent::AgentGoalEvaluationRequest {
    rakka_agent::AgentGoalEvaluationRequest {
        // The goal-bearing root task derives its goal identity from its own
        // value (open decision 14's resolved default), and the run is bound
        // to that derived id.
        goal: AgentGoalId::for_root_task(task_scope().task()),
        evaluator: AgentPolicyRef::new("ticket-evaluator").expect("the policy ref is valid"),
        criteria_revision,
        method: rakka_agent::AgentGoalEvaluationMethod::DeterministicAssertion {
            assertion: AgentPolicyRef::new("ticket-resolved").expect("the policy ref is valid"),
        },
        evidence: vec![rakka_agent::AgentGoalEvidenceRef {
            class: "artifact".to_string(),
            artifact: None,
            digest: None,
        }],
        requested_by: PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "goal-orchestrator".to_string(),
            display_name: None,
        },
    }
}

/// The creation command of a goal-bearing agent-owned root task: the goal id
/// is deliberately omitted, so creation derives it from the root task's own
/// value (open decision 14's resolved default).
pub fn goal_task_creation_command(
    definition: AgentTaskDefinition,
    draft: rakka_agent::AgentGoalSpecDraft,
) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("operation id should be derivable"),
        creation: Box::new(AgentTaskCreation {
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: Some(agent_id()),
            team: None,
            goal: None,
            goal_mode: Default::default(),
            goal_spec: Some(Box::new(draft)),
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    }
}

/// The coordination tool the delegation fixture declares.
pub const DELEGATION_TOOL: &str = "delegate";

/// The skill the fixture goal may delegate.
pub const SKILL: &str = "translation";

/// The specialist agent the fixture catalog resolves the skill to.
pub const SPECIALIST: &str = "translator";

/// The specialist's typed task definition.
pub const SPECIALIST_DEFINITION: &str = "translate-document";

pub fn delegation_tool_id() -> rakka_agent::AgentToolId {
    rakka_agent::AgentToolId::new(DELEGATION_TOOL).expect("tool id should be valid")
}

pub fn skill_id() -> rakka_agent::AgentCapabilityId {
    rakka_agent::AgentCapabilityId::new(SKILL).expect("capability id should be valid")
}

/// The target the fixture catalog resolves [`skill_id`] to.
pub fn delegation_target() -> rakka_agent::AgentDelegationTarget {
    rakka_agent::AgentDelegationTarget::new(
        AgentId::new(SPECIALIST).expect("agent id should be valid"),
        AgentTaskDefinitionId::new(SPECIALIST_DEFINITION).expect("definition id should be valid"),
    )
}

/// The delegation wiring the fixture run entity serves: the declared
/// coordination tool, a static catalog serving [`skill_id`], and the
/// delegation capability.
pub fn delegation_config() -> rakka_agent::AgentRunDelegationConfig {
    rakka_agent::AgentRunDelegationConfig::new(
        delegation_tool_id(),
        Arc::new(
            rakka_agent::StaticAgentDelegationCatalog::new()
                .with_target(skill_id(), delegation_target()),
        ),
        std::collections::BTreeSet::from([
            rakka_agent::AgentCoordinationCapabilityKind::Delegation,
        ]),
    )
    .expect("the delegation configuration declares the capability")
}

/// The coordination tool the handoff fixture declares.
pub const HANDOFF_TOOL: &str = "transfer";

/// The skill the fixture goal may hand off to.
pub const HANDOFF_SKILL: &str = "billing";

/// The agent the fixture catalog resolves the handoff skill to.
pub const HANDOFF_TARGET: &str = "billing-agent";

pub fn handoff_tool_id() -> rakka_agent::AgentToolId {
    rakka_agent::AgentToolId::new(HANDOFF_TOOL).expect("tool id should be valid")
}

pub fn handoff_skill_id() -> rakka_agent::AgentCapabilityId {
    rakka_agent::AgentCapabilityId::new(HANDOFF_SKILL).expect("capability id should be valid")
}

pub fn handoff_target_id() -> AgentId {
    AgentId::new(HANDOFF_TARGET).expect("agent id should be valid")
}

pub fn handoff_target_scope() -> AgentScope {
    AgentScope::new(tenant(), handoff_target_id()).expect("agent scope should be valid")
}

/// The target the fixture catalog resolves [`handoff_skill_id`] to: another
/// agent serving the *same* task definition — specification 8.9's contract
/// validation requires it.
pub fn handoff_target() -> rakka_agent::AgentDelegationTarget {
    rakka_agent::AgentDelegationTarget::new(handoff_target_id(), task_definition_id())
}

/// The run scope of the handoff target's generation-two run: the same task,
/// one generation later, under the target agent.
pub fn handoff_target_run_scope() -> AgentRunScope {
    let run = rakka_agent::run_id_for_assignment(
        task_scope().task(),
        rakka_agent::AgentAssignmentGeneration::new(2),
    )
    .expect("the run id should be derivable");
    AgentRunScope::new(tenant(), handoff_target_id(), run).expect("run scope should be valid")
}

/// The delegation-and-handoff wiring the fixture run entity serves: the
/// declared coordination tools, a static catalog serving both skills, and
/// both capabilities.
pub fn handoff_config() -> rakka_agent::AgentRunDelegationConfig {
    rakka_agent::AgentRunDelegationConfig::new(
        delegation_tool_id(),
        Arc::new(
            rakka_agent::StaticAgentDelegationCatalog::new()
                .with_target(skill_id(), delegation_target())
                .with_target(handoff_skill_id(), handoff_target()),
        ),
        std::collections::BTreeSet::from([
            rakka_agent::AgentCoordinationCapabilityKind::Delegation,
            rakka_agent::AgentCoordinationCapabilityKind::Handoff,
        ]),
    )
    .expect("the delegation configuration declares the capability")
    .with_handoff(rakka_agent::AgentHandoffPolicy::new(
        handoff_tool_id(),
        AgentRevisionNumber::INITIAL,
    ))
    .expect("the handoff configuration declares the capability")
}

/// The fixture goal contract allowing the handoff skill.
pub fn goal_spec_with_handoff() -> rakka_agent::AgentGoalSpec {
    let mut spec = goal_spec();
    spec.allowed_skills = std::collections::BTreeSet::from([skill_id(), handoff_skill_id()]);
    spec
}

/// The await verb the fan-in fixture declares.
pub const FAN_IN_TOOL: &str = "await_children";

/// The second skill the fan-out fixture may delegate, resolved to a second
/// specialist so scenario 27's "multiple specialist agents" is two distinct
/// targets, not one twice.
pub const SKILL_2: &str = "summarization";

/// The second specialist agent.
pub const SPECIALIST_2: &str = "summarizer";

pub fn fan_in_tool_id() -> rakka_agent::AgentToolId {
    rakka_agent::AgentToolId::new(FAN_IN_TOOL).expect("tool id should be valid")
}

pub fn skill_2_id() -> rakka_agent::AgentCapabilityId {
    rakka_agent::AgentCapabilityId::new(SKILL_2).expect("capability id should be valid")
}

/// The delegation wiring with the await verb declared and both specialist
/// skills resolvable.
pub fn delegation_config_with_fan_in() -> rakka_agent::AgentRunDelegationConfig {
    rakka_agent::AgentRunDelegationConfig::new(
        delegation_tool_id(),
        Arc::new(
            rakka_agent::StaticAgentDelegationCatalog::new()
                .with_target(skill_id(), delegation_target())
                .with_target(
                    skill_2_id(),
                    rakka_agent::AgentDelegationTarget::new(
                        AgentId::new(SPECIALIST_2).expect("agent id should be valid"),
                        AgentTaskDefinitionId::new("summarize-document")
                            .expect("definition id should be valid"),
                    ),
                ),
        ),
        std::collections::BTreeSet::from([
            rakka_agent::AgentCoordinationCapabilityKind::Delegation,
        ]),
    )
    .expect("the delegation configuration declares the capability")
    .with_fan_in_tool(fan_in_tool_id())
    .expect("the fan-in tool id does not collide")
}

/// The fixture goal contract narrowed to delegating [`skill_id`] only.
pub fn goal_spec_with_delegation() -> rakka_agent::AgentGoalSpec {
    let mut spec = goal_spec();
    spec.allowed_skills = std::collections::BTreeSet::from([skill_id()]);
    spec
}

/// The fixture goal contract allowing both specialist skills, with an
/// explicit fan-in policy and delegation ceilings for the fan-out tests.
pub fn goal_spec_with_fan_out(
    fan_in: Option<rakka_agent::AgentFanInPolicy>,
    delegation: Option<rakka_agent::AgentGoalDelegationBudget>,
) -> rakka_agent::AgentGoalSpec {
    let mut spec = goal_spec();
    spec.allowed_skills = std::collections::BTreeSet::from([skill_id(), skill_2_id()]);
    spec.fan_in = fan_in;
    spec.delegation = delegation;
    spec
}

/// The workflow tool the workflow fixture declares.
pub const WORKFLOW_TOOL: &str = "refund-flow";

/// The workflow type the descriptor pins.
pub const WORKFLOW_TYPE: &str = "refund";

/// The workflow definition version the descriptor pins.
pub const WORKFLOW_VERSION: &str = "v1";

pub fn workflow_tool_id() -> rakka_agent::AgentWorkflowToolId {
    rakka_agent::AgentWorkflowToolId::new(WORKFLOW_TOOL).expect("workflow tool id should be valid")
}

/// The capability the workflow fixture's descriptor declares.
pub const WORKFLOW_CAPABILITY: &str = "issue-refunds";

/// The versioned descriptor under which the fixture's compiled workflow
/// appears in the agent's toolset. Declares one required capability, so
/// tests can observe the descriptor's capability surface copied onto the
/// invocation record at commit.
pub fn workflow_tool_descriptor() -> rakka_agent::AgentWorkflowToolDescriptor {
    rakka_agent::AgentWorkflowToolDescriptor::new(
        workflow_tool_id(),
        WORKFLOW_TYPE,
        rakka_agent_workflow::WorkflowDefinitionVersion::new(WORKFLOW_VERSION),
        "Runs the compiled refund workflow.",
        schema("refund-input"),
        schema("refund-output"),
    )
    .expect("the workflow-tool descriptor should be valid")
    .with_capability(
        rakka_agent::AgentCapabilityId::new(WORKFLOW_CAPABILITY)
            .expect("the capability id should be valid"),
    )
    .expect("the descriptor should accept the capability")
}

/// The workflow-tool wiring the fixture run entity serves.
pub fn workflow_config() -> rakka_agent::AgentRunWorkflowConfig {
    rakka_agent::AgentRunWorkflowConfig::new()
        .with_descriptor(workflow_tool_descriptor())
        .expect("the workflow configuration should accept the descriptor")
}

/// The fixture goal contract narrowed to the declared workflow tool, over the
/// fan-out spec so mixed delegation-and-workflow turns stay authorized.
pub fn goal_spec_with_workflow(
    fan_in: Option<rakka_agent::AgentFanInPolicy>,
) -> rakka_agent::AgentGoalSpec {
    let mut spec = goal_spec_with_fan_out(fan_in, None);
    spec.allowed_workflows = std::collections::BTreeSet::from([workflow_tool_id()]);
    spec
}

/// The default continuous wake policy: durable-timer trigger, a bounded
/// per-epoch budget, and a one-minute epoch deadline — the resolved defaults
/// everywhere else.
pub fn wake_policy() -> AgentWakePolicy {
    let mut budget = AgentBudgetAllocation::unbounded();
    budget.set(AgentBudgetDimension::ModelCalls, Some(8));
    AgentWakePolicy::new([AgentWakeTriggerKind::DurableTimer], budget, Some(60_000))
        .expect("the wake policy should be valid")
}

/// A continuous goal mode over `policy` at the initial schedule revision,
/// with the standard epoch contract: each admitted occurrence runs the
/// fixture's task definition, assigned to the fixture agent.
pub fn continuous_goal_mode(policy: AgentWakePolicy) -> AgentGoalMode {
    continuous_goal_mode_with_epoch(
        policy,
        Some(AgentEpochSpec {
            definition: task_definition(),
            assignee: agent_id(),
            observation_scope: None,
        }),
    )
}

/// A continuous goal mode with an explicit — possibly absent — epoch
/// contract.
pub fn continuous_goal_mode_with_epoch(
    policy: AgentWakePolicy,
    epoch: Option<AgentEpochSpec>,
) -> AgentGoalMode {
    AgentGoalMode::Continuous(Box::new(AgentContinuousGoalSpec {
        schedule_revision: ScheduleRevision::INITIAL,
        wake_policy: AgentWakePolicyRevision::initial(policy, provenance(1))
            .expect("the wake policy revision should be valid"),
        health_condition: AgentPolicyRef::new("nightly-health")
            .expect("the policy ref should be valid"),
        epoch: epoch.map(Box::new),
    }))
}

/// The creation command of the fixture's human-owned continuous root control
/// task, for tests that drive it through fault windows themselves.
pub fn continuous_control_creation_command(goal_mode: AgentGoalMode) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("operation id should be derivable"),
        creation: Box::new(AgentTaskCreation {
            definition: task_definition().with_ownership(rakka_agent::AgentTaskOwnership::Human),
            input: AgentTaskContent::inline(serde_json::json!({ "goal": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
            team: None,
            goal: Some(goal_id()),
            goal_mode,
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

/// A person's result for the fixture's human-owned task, which completes it.
pub fn a_persons_result() -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::SubmitHumanResult {
        operation_id: rakka_agent::human_result_operation_id(
            &tenant(),
            task_scope().task(),
            "done",
        )
        .expect("the operation id derives"),
        submission: Box::new(rakka_agent::AgentHumanResultSubmission {
            principal: "user:operator".to_string(),
            definition_id: task_definition_id(),
            definition_version: AgentRevisionNumber::INITIAL,
            result_schema: schema("ticket-result"),
            content: AgentTaskContent::inline(serde_json::json!({ "answer": "closed by hand" }))
                .expect("the content is inline-bounded"),
            evidence: Vec::new(),
            causation_id: rakka_agent_workflow::AgentCausationId::new("cause-done"),
            submitted_at: AgentTimestampMillis::new(0),
        }),
    }
}

/// Delivers one exchange to the fixture's run through a facade of its own and
/// returns its reply.
pub async fn deliver_reply(
    fixture: &Fixture,
    envelope: &rakka_agent::AgentExchangeEnvelope,
) -> rakka_agent::AgentExchangeReply {
    let mut run = fixture.run();
    run.recover(fixture.now()).await.expect("recover");
    run.accept(envelope, &fixture.router, fixture.now())
        .await
        .expect("the delivery is answered")
}

/// The code an exchange was rejected under, or `None` when it was not.
pub fn refused_with(reply: &rakka_agent::AgentExchangeReply) -> Option<&str> {
    match reply.result().status() {
        rakka_agent::AgentExchangeStatus::Rejected { code, .. } => Some(code.as_str()),
        _ => None,
    }
}

/// `command`, a task creation, carrying `telemetry` as the creating request's
/// trace context (issue #225: a root's wake-wait segments are children of the
/// context its creation recorded). Any other command is returned unchanged.
pub fn with_creation_telemetry(
    command: AgentTaskEntityCommand,
    telemetry: rakka_agent_workflow::AgentTelemetryContext,
) -> AgentTaskEntityCommand {
    match command {
        AgentTaskEntityCommand::Create {
            operation_id,
            mut creation,
        } => {
            creation.telemetry = telemetry;
            AgentTaskEntityCommand::Create {
                operation_id,
                creation,
            }
        }
        other => other,
    }
}

/// The creation command of a human-owned continuous root control task that
/// also institutes the full goal contract.
pub fn continuous_goal_control_creation_command(
    goal_mode: AgentGoalMode,
    draft: rakka_agent::AgentGoalSpecDraft,
) -> AgentTaskEntityCommand {
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(AgentOperationKind::TaskCreation, [TENANT, TASK, "1"])
            .expect("operation id should be derivable"),
        creation: Box::new(AgentTaskCreation {
            definition: task_definition().with_ownership(rakka_agent::AgentTaskOwnership::Human),
            input: AgentTaskContent::inline(serde_json::json!({ "goal": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
            team: None,
            goal: Some(goal_id()),
            goal_mode,
            goal_spec: Some(Box::new(draft)),
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    }
}

/// The epoch task and run scopes one wake derives, under the fixture's tenant
/// and epoch assignee.
pub fn epoch_scopes_for(wake: &rakka_agent::AgentWakeId) -> (AgentTaskScope, AgentRunScope) {
    let task = rakka_agent::epoch_task_id_for_wake(wake).expect("the epoch task derives");
    let run =
        rakka_agent::run_id_for_assignment(&task, rakka_agent::AgentAssignmentGeneration::new(1))
            .expect("the epoch run derives");
    (
        AgentTaskScope::new(tenant(), task).expect("the epoch task scope is valid"),
        AgentRunScope::new(tenant(), agent_id(), run).expect("the epoch run scope is valid"),
    )
}

/// A scheduled wake binding for the fixture's goal, due at `due_at` under
/// `revision`.
pub fn scheduled_wake_binding(due_at: u64, revision: ScheduleRevision) -> AgentWakeBinding {
    AgentWakeBinding::new(
        tenant(),
        goal_id(),
        revision,
        AgentWakeOccurrence::Scheduled {
            due_at: AgentTimestampMillis::new(due_at),
        },
        AgentWakeTriggerKind::DurableTimer,
        AgentTimestampMillis::new(due_at),
        AgentRevisionNumber::INITIAL,
    )
    .expect("the wake binding should be valid")
}

pub fn schema(id: &str) -> AgentSchemaRef {
    AgentSchemaRef::new(
        AgentSchemaId::new(id).expect("schema id should be valid"),
        AgentRevisionNumber::INITIAL,
    )
}

/// The task requires a non-empty answer, and permits at most three autonomous
/// iterations. Both are deterministic facts the run must satisfy; neither is
/// something the model gets to decide.
pub fn task_definition() -> AgentTaskDefinition {
    AgentTaskDefinition::new(
        task_definition_id(),
        "Resolve one customer support ticket.",
        schema("ticket-input"),
        schema("ticket-result"),
    )
    .expect("task definition should be valid")
    .with_result_rule(AgentTaskResultRule::new(
        AgentTaskRuleId::new("answer-present").expect("rule id should be valid"),
        AgentTaskResultCheck::NonEmptyString {
            pointer: "/answer".to_string(),
        },
    ))
    .with_budgets(AgentBudgetCeilings {
        max_loop_iterations: Some(3),
        ..AgentBudgetCeilings::unbounded()
    })
}

/// [`task_definition`] with no budget ceiling: a goal whose ledger can pay for
/// every epoch a test admits.
///
/// A continuous goal admits an occurrence only when its ledger can pay for
/// the epoch (issue #179). The wake tests admit occurrences and never run
/// their epochs, so nothing they admit returns its budget; under the bounded
/// definition the first admission, or the goal's own run, holds all there is.
pub fn unbounded_task_definition() -> AgentTaskDefinition {
    task_definition().with_budgets(AgentBudgetCeilings::unbounded())
}

/// A model turn that makes one tool call, `call-1`, with `arguments`.
pub fn calling(tool: &str, arguments: serde_json::Value) -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Calling a tool.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("call-1").expect("the call id is valid"),
                rakka_agent::AgentToolId::new(tool).expect("the tool id is valid"),
                arguments,
            )
            .expect("the tool call is bounded"),
        )
}

/// A bounded model-visible descriptor for one test tool.
pub fn tool_descriptor(tool: &str) -> AgentToolDescriptor {
    tool_descriptor_of_kind(tool, AgentToolKind::Function)
}

/// The same descriptor under a chosen kind, for the tests whose subject is
/// what the *kind* decides — routing by declared kind, say.
pub fn tool_descriptor_of_kind(tool: &str, kind: AgentToolKind) -> AgentToolDescriptor {
    AgentToolDescriptor::new(
        rakka_agent::AgentToolId::new(tool).expect("tool id should be valid"),
        kind,
        "A test tool.",
        schema("tool-input"),
        schema("tool-output"),
    )
    .expect("the descriptor should be valid")
}

/// The model's call for one tool, with empty arguments.
pub fn tool_call(tool: &str) -> AgentToolCallRequest {
    AgentToolCallRequest::new(
        AgentToolCallId::new("call-1").expect("call id should be valid"),
        rakka_agent::AgentToolId::new(tool).expect("tool id should be valid"),
        serde_json::json!({}),
    )
    .expect("the call should be bounded")
}

/// The tool intent one call dispatches under: one non-idempotent attempt of
/// the named tool, exactly as the run commits it.
pub fn tool_intent(tool: &str) -> AgentRunEffect {
    let call = tool_call(tool);
    AgentRunEffect::new(
        &run_scope(),
        1,
        0,
        rakka_agent::AgentRunEffectRequest::Tool {
            call: Box::new(call),
        },
        &AgentEffectSpec::non_idempotent(),
        AgentRevisionNumber::INITIAL,
        AgentTimestampMillis::new(1),
    )
    .expect("the effect should derive")
}

/// Binds one test tool exactly as an effect spec classifies it, so the
/// registry, the commit-time policies, and the dispatch-time authority all
/// speak from the same declaration.
pub fn tool_binding_for_spec(tool: &str, spec: &AgentEffectSpec) -> AgentToolBinding {
    let mut declaration = AgentToolDeclaration::new(spec.safety_class);
    if let Some(credential) = &spec.credential_binding {
        declaration = declaration.with_credential_binding(credential.clone());
    }
    if let Some(policy) = &spec.execution_policy {
        declaration = declaration.with_execution_policy(policy.clone());
    }
    let mut binding = AgentToolBinding::new(tool_descriptor(tool), declaration, spec.max_attempts);
    if let Some(protocol) = &spec.reconciliation_protocol {
        binding = binding.with_reconciliation_protocol(protocol.clone());
    }
    if let Some(timeout) = spec.timeout_ms {
        binding = binding.with_timeout_ms(timeout);
    }
    binding
}

/// A registry holding one test tool under the given spec.
pub fn tool_registry_for_spec(tool: &str, spec: &AgentEffectSpec) -> AgentToolRegistry {
    AgentToolRegistry::new()
        .register(tool_binding_for_spec(tool, spec))
        .expect("the tool should register")
}

/// The definition envelope one registry's declarations imply: every registered
/// tool declared exactly as bound, with its credential binding authorized.
pub fn envelope_for_registry(registry: &AgentToolRegistry) -> AgentAuthorityEnvelope {
    let mut envelope = AgentAuthorityEnvelope::empty();
    envelope.task_definitions.insert(task_definition_id());
    for (tool, declaration) in registry.tool_declarations() {
        if let Some(credential) = &declaration.credential_binding {
            envelope.credential_bindings.insert(credential.clone());
        }
        envelope.tools.insert(tool, declaration);
    }
    envelope
}

pub fn provenance(at: u64) -> AgentRevisionProvenance {
    AgentRevisionProvenance {
        principal: PrincipalRef {
            principal_type: "service".to_string(),
            principal_id: "ingress".to_string(),
            display_name: None,
        },
        accepted_at: AgentTimestampMillis::new(at),
        causation_id: AgentCausationId::new(format!("cause-{at}")),
        audit_ref: AgentAuditEventId::new(format!("audit-{at}")),
    }
}

/// Rewrites the stored root control task's epoch definition to human-owned
/// (issue #238). This build refuses to create such a goal, so this is how a
/// test holds the record an earlier build could write. It finds the epoch
/// spec in the serialized record whatever shape the goal mode takes there.
pub async fn make_epoch_definition_human_owned(fx: &Fixture) {
    use rakka_persistence::DurableStateStore as _;

    fn human_owned_epoch(value: &mut serde_json::Value) -> bool {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(definition) = map
                    .get_mut("epoch")
                    .and_then(|epoch| epoch.get_mut("definition"))
                    .and_then(serde_json::Value::as_object_mut)
                {
                    definition.insert(
                        "ownership".to_string(),
                        serde_json::to_value(rakka_agent::AgentTaskOwnership::Human)
                            .expect("the ownership serializes"),
                    );
                    return true;
                }
                map.values_mut().any(human_owned_epoch)
            }
            serde_json::Value::Array(items) => items.iter_mut().any(human_owned_epoch),
            _ => false,
        }
    }
    let id = task_scope().persistence_id();
    let record = fx
        .tasks
        .load(&id)
        .await
        .expect("the task record loads")
        .expect("the task record exists");
    let mut value = serde_json::to_value(&record.state).expect("the task state serializes");
    assert!(
        human_owned_epoch(&mut value["task"]["goal_mode"]),
        "the root has an epoch spec to rewrite"
    );
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.tasks
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
    let stored = rakka_agent::load_agent_task_state(&fx.tasks, &task_scope(), &Default::default())
        .await
        .expect("the task state loads")
        .and_then(|state| state.task().cloned())
        .expect("the task exists");
    let epoch = stored
        .goal_mode
        .continuous()
        .and_then(|spec| spec.epoch.as_deref())
        .expect("the epoch spec survives");
    assert!(
        !epoch.definition.is_agent_owned(),
        "the stored epoch definition is human-owned"
    );
}

/// Terminates the agent at `scope` in `agents`, expecting the lifecycle
/// revision the agent holds now — what an operator's `terminate` does.
///
/// A free function rather than only a [`Fixture`] method, so a scripted
/// executor holding nothing but the store can terminate an agent from inside
/// a dispatch.
pub async fn terminate_agent_in(agents: &AgentStore, scope: AgentScope) {
    let mut agent = AgentEntityStore::new(scope.clone(), agents.clone());
    agent.recover().await.expect("the agent recovers");
    let expected_lifecycle_revision = agent
        .state()
        .expect("the state reads")
        .expect("the agent exists")
        .lifecycle_revision();
    let operation_id =
        AgentOperationId::for_agent(AgentOperationKind::LifecycleCommand, &scope, "terminate")
            .expect("operation id should be derivable");
    agent
        .apply(AgentEntityCommand::Terminate {
            operation_id,
            expected_lifecycle_revision,
            provenance: Box::new(provenance(93)),
        })
        .await
        .expect("the terminate applies");
}

/// A durable store whose every load fails while it is armed, and which
/// otherwise passes through to the crash-armable store it wraps: an outage of
/// one entity class's store, seen by one reader.
///
/// It also counts the loads asked of it, failed or not. The store it wraps
/// counts every reader's loads together, so a test that hands this store to
/// one entity alone can tell that entity's reads from every other's.
pub struct FailingLoadStore<S>
where
    S: rakka_persistence::DurableState,
{
    inner: CrashingStateStore<S>,
    failing: Arc<std::sync::atomic::AtomicBool>,
    loads: Arc<std::sync::atomic::AtomicUsize>,
}

impl<S> Clone for FailingLoadStore<S>
where
    S: rakka_persistence::DurableState,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            failing: self.failing.clone(),
            loads: self.loads.clone(),
        }
    }
}

impl<S> FailingLoadStore<S>
where
    S: rakka_persistence::DurableState,
{
    /// Wraps `inner`, passing every call through until [`Self::fail_loads`]
    /// arms it.
    pub fn over(inner: CrashingStateStore<S>) -> Self {
        Self {
            inner,
            failing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            loads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    /// Makes every later load fail (`true`) or pass through again (`false`).
    pub fn fail_loads(&self, failing: bool) {
        self.failing.store(failing, Ordering::SeqCst);
    }

    /// How many loads were asked of this store, failed ones included. A load
    /// that passes through is counted by the wrapped store too.
    pub fn loads(&self) -> usize {
        self.loads.load(Ordering::SeqCst)
    }
}

impl<S> rakka_persistence::DurableStateStore<S> for FailingLoadStore<S>
where
    S: rakka_persistence::DurableState,
{
    fn backend_name(&self) -> &'static str {
        "failing-load"
    }

    fn load<'a>(
        &'a self,
        persistence_id: &'a rakka_persistence::PersistenceId,
    ) -> rakka_persistence::StoreFuture<'a, Option<rakka_persistence::StateRecord<S>>> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        if self.failing.load(Ordering::SeqCst) {
            return Box::pin(async {
                Err(rakka_persistence::DurableError::store(
                    "failing-load",
                    "load failure injected",
                ))
            });
        }
        rakka_persistence::DurableStateStore::load(&self.inner, persistence_id)
    }

    fn compare_and_set<'a>(
        &'a self,
        persistence_id: &'a rakka_persistence::PersistenceId,
        expected_revision: rakka_persistence::Revision,
        state: S,
    ) -> rakka_persistence::StoreFuture<'a, rakka_persistence::StateRecord<S>> {
        rakka_persistence::DurableStateStore::compare_and_set(
            &self.inner,
            persistence_id,
            expected_revision,
            state,
        )
    }

    fn delete<'a>(
        &'a self,
        persistence_id: &'a rakka_persistence::PersistenceId,
        expected_revision: rakka_persistence::Revision,
    ) -> rakka_persistence::StoreFuture<'a, rakka_persistence::Revision> {
        rakka_persistence::DurableStateStore::delete(&self.inner, persistence_id, expected_revision)
    }
}

/// The task-and-run fixture, generic over the model adapter the dispatcher
/// answers model calls with and the durable sink the run's effects flush to.
pub struct Fixture<
    A: AgentModelAdapter = rakka_agent::testkit::DeterministicModelAdapter,
    S: AgentRunEffectSink = InMemoryAgentRunEffectSink,
> {
    pub tasks: TaskStore,
    pub agents: AgentStore,
    pub runs: RunStore,
    /// The shared wake-timer index the scanner recovers occurrences from.
    pub wakes: WakeStore,
    /// The delivery the scanner injects admission commands through; its fault
    /// queue injects the wake failure windows.
    pub wake_delivery: WakeDelivery,
    /// The parker every task entity parks controller-originated re-wakes
    /// through — over the same durable wake index the scanner scans.
    pub rewake_parker: std::sync::Arc<dyn rakka_agent::AgentWakeRewakeParker>,
    pub history: InMemoryAgentTaskHistoryStore,
    /// The team entity's durable store, crash-armable like every other.
    pub teams: TeamStore,
    /// The team history sink the team entities flush to.
    pub team_history: rakka_agent::InMemoryAgentTeamHistoryStore,
    /// The conversation entity's durable store, crash-armable like every
    /// other.
    pub conversations: ConversationStore,
    /// The conversation history sink the conversation entities flush to.
    pub conversation_history: rakka_agent::InMemoryAgentConversationHistoryStore,
    pub effects: S,
    pub policies: AgentEffectPolicies,
    pub router: AgentExchangeRouter,
    pub task_transport:
        InProcessTaskEntityTransport<TaskStore, AgentStore, InMemoryAgentTaskHistoryStore>,
    /// The transport the router delivers team-bound exchanges through.
    pub team_transport: rakka_agent::testkit::InProcessTeamEntityTransport<
        TeamStore,
        rakka_agent::InMemoryAgentTeamHistoryStore,
    >,
    /// The transport the router delivers conversation-bound exchanges
    /// through.
    pub conversation_transport: rakka_agent::testkit::InProcessConversationEntityTransport<
        ConversationStore,
        AgentStore,
        rakka_agent::InMemoryAgentConversationHistoryStore,
    >,
    /// The transport the router delivers run-bound exchanges through. Held so a
    /// test's memory wiring reaches the run entities the transport builds — the
    /// acceptance path advances the loop on those, not on the entity the test
    /// drives directly.
    pub run_transport: InProcessRunEntityTransport<RunStore, S>,
    pub dispatcher: ScriptedDispatcher<A>,
    pub clock: Arc<AtomicU64>,
    /// The session-memory backend the run entity is wired with, when a test
    /// enables it. Absent by default, so the run keeps only the opaque context
    /// reference and retains no session memory — the pre-slice-1.11 behavior.
    pub memory: Option<AgentRunMemory>,
    /// The decision-event sink the run entity is wired with, when a test
    /// enables it. Absent by default, so the run records no decision events —
    /// the pre-slice-1.13 behavior.
    pub decisions: Option<Arc<dyn rakka_agent::AgentDecisionEventSink>>,
    /// Which decision kinds the run entity writes once a sink is wired.
    /// `Version1` by default, the store's own default.
    pub decision_vocabulary: rakka_agent::AgentDecisionEventVocabulary,
    /// The bounded-segment sink the run entity is wired with, when a test
    /// enables it. Absent by default, so the run closes no segments.
    pub segments: Option<Arc<dyn rakka_agent::AgentSegmentSink>>,
    /// The metrics recorder the run entity is wired with, when a test enables
    /// it. Absent by default, so the run records no metrics.
    pub metrics: Option<Arc<dyn rakka_core::MetricsRecorder>>,
    /// The deployment work gate every driver of the fixture's tasks asks
    /// before an assignment decision (issue #305), when a test wires one.
    /// Empty by default, so every decision runs as it did before the gate.
    /// A shared slot, like the in-process transports' (issue #314): a driver
    /// made before [`Self::with_work_gate`] reads the gate wired after it.
    pub work_gate: WorkGateSlot,
    /// The delegation wiring the run entity serves, when a test enables it.
    /// Absent by default, so the run refuses the coordination tool.
    pub delegation: Option<rakka_agent::AgentRunDelegationConfig>,
    /// The workflow-tool wiring the run entity serves, when a test enables
    /// it. Absent by default, so workflow-tool calls take the generic path.
    pub workflow_tools: Option<rakka_agent::AgentRunWorkflowConfig>,
}

impl<A: AgentModelAdapter> Fixture<A> {
    pub fn new(dispatcher: ScriptedDispatcher<A>) -> Self {
        Self::with_sink(
            dispatcher,
            InMemoryAgentRunEffectSink::new(),
            AgentEffectPolicies::default(),
            Arc::new(AtomicU64::new(1)),
        )
    }
}

impl<A: AgentModelAdapter, S: AgentRunEffectSink> Fixture<A, S> {
    /// Builds the fixture over an explicit effect sink, effect policies, and a
    /// shared clock counter — what the dispatch-pipeline tests need.
    pub fn with_sink(
        dispatcher: ScriptedDispatcher<A>,
        effects: S,
        policies: AgentEffectPolicies,
        clock: Arc<AtomicU64>,
    ) -> Self {
        let tasks = TaskStore::new();
        let agents = AgentStore::new();
        let runs = RunStore::new();
        let wakes = WakeStore::new();
        let history = InMemoryAgentTaskHistoryStore::new();
        let teams = TeamStore::new();
        let team_history = rakka_agent::InMemoryAgentTeamHistoryStore::new();
        let conversations = ConversationStore::new();
        let conversation_history = rakka_agent::InMemoryAgentConversationHistoryStore::new();

        // The task and the run exchange with each other, so each transport needs
        // the router the other lives in. The deferred router is that late binding
        // and nothing more; the durable path is unchanged.
        let deferred = DeferredExchangeRouter::new();
        let task_transport = InProcessTaskEntityTransport::new(
            tasks.clone(),
            agents.clone(),
            history.clone(),
            deferred.as_router(),
            clock.clone(),
        );
        let run_transport = InProcessRunEntityTransport::new(
            runs.clone(),
            effects.clone(),
            deferred.as_router(),
            clock.clone(),
        )
        .with_effect_policies(policies.clone());
        let team_transport = rakka_agent::testkit::InProcessTeamEntityTransport::new(
            teams.clone(),
            team_history.clone(),
            deferred.as_router(),
            clock.clone(),
        );
        let conversation_transport =
            rakka_agent::testkit::InProcessConversationEntityTransport::new(
                conversations.clone(),
                agents.clone(),
                conversation_history.clone(),
                deferred.as_router(),
                clock.clone(),
            );
        let router = AgentExchangeRouter::new()
            .with_route(AgentEntityClass::Task, Arc::new(task_transport.clone()))
            .with_route(AgentEntityClass::Run, Arc::new(run_transport.clone()))
            .with_route(AgentEntityClass::Team, Arc::new(team_transport.clone()))
            .with_route(
                AgentEntityClass::Conversation,
                Arc::new(conversation_transport.clone()),
            );
        deferred.install(router.clone());
        let rewake_parker: std::sync::Arc<dyn rakka_agent::AgentWakeRewakeParker> =
            std::sync::Arc::new(rakka_agent::SharedWakeTimerParker::new(wakes.clone()));
        let wake_delivery = InProcessWakeDelivery::new(
            tasks.clone(),
            agents.clone(),
            history.clone(),
            router.clone(),
            clock.clone(),
        )
        .with_wake_timers(rewake_parker.clone());

        Self {
            tasks,
            agents,
            runs,
            wakes,
            wake_delivery,
            rewake_parker,
            history,
            teams,
            team_history,
            conversations,
            conversation_history,
            effects,
            policies,
            router,
            task_transport,
            team_transport,
            conversation_transport,
            run_transport,
            dispatcher,
            clock,
            memory: None,
            decisions: None,
            decision_vocabulary: rakka_agent::AgentDecisionEventVocabulary::Version1,
            segments: None,
            metrics: None,
            work_gate: WorkGateSlot::default(),
            delegation: None,
            workflow_tools: None,
        }
    }

    /// Wires the run entity with a session-memory backend, so the loop persists
    /// context snapshots and appends session memory as it cranks.
    ///
    /// The wiring reaches both the entities the test drives directly and the
    /// ones the router's transport builds — a run must be wired identically by
    /// every driver that advances its loop.
    #[must_use]
    pub fn with_memory(mut self, memory: AgentRunMemory) -> Self {
        self.run_transport.install_memory(memory.clone());
        self.memory = Some(memory);
        self
    }

    /// Wires the run entity to serve delegation, under the same every-driver
    /// rule as [`Self::with_memory`]: an entity that advances the loop
    /// unwired refuses the coordination tool.
    #[must_use]
    pub fn with_delegation(mut self, config: rakka_agent::AgentRunDelegationConfig) -> Self {
        self.run_transport.install_delegation(config.clone());
        self.delegation = Some(config);
        self
    }

    /// Wires the run entity to serve workflow tools, under the same
    /// every-driver rule as [`Self::with_memory`].
    #[must_use]
    pub fn with_workflow_tools(mut self, config: rakka_agent::AgentRunWorkflowConfig) -> Self {
        self.run_transport.install_workflow_tools(config.clone());
        self.workflow_tools = Some(config);
        self
    }

    /// Wires the run entity with a decision-event sink, under the same
    /// every-driver rule as [`Self::with_memory`].
    #[must_use]
    pub fn with_decision_events(
        mut self,
        sink: Arc<dyn rakka_agent::AgentDecisionEventSink>,
    ) -> Self {
        self.run_transport.install_decisions(sink.clone());
        self.decisions = Some(sink);
        self
    }

    /// Selects which decision kinds the run entity writes, under the same
    /// every-driver rule as [`Self::with_memory`].
    #[must_use]
    pub fn with_decision_event_vocabulary(
        mut self,
        vocabulary: rakka_agent::AgentDecisionEventVocabulary,
    ) -> Self {
        self.run_transport.install_decision_vocabulary(vocabulary);
        self.decision_vocabulary = vocabulary;
        self
    }

    /// Wires the run and task entities with a bounded-segment sink, under the
    /// same every-driver rule as [`Self::with_memory`].
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn rakka_agent::AgentSegmentSink>) -> Self {
        self.run_transport.install_segments(sink.clone());
        // The task entity's drivers too (issue #225): the facades below, the
        // exchange transport an epoch's result reaches the root through, and
        // the scanner's delivery.
        self.task_transport.install_segments(sink.clone());
        self.wake_delivery.install_segments(sink.clone());
        self.segments = Some(sink);
        self
    }

    /// Wires the run entity with a metrics recorder, under the same
    /// every-driver rule as [`Self::with_memory`].
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn rakka_core::MetricsRecorder>) -> Self {
        self.run_transport.install_metrics(metrics.clone());
        self.metrics = Some(metrics);
        self
    }

    /// Wires every driver of the fixture's tasks with a deployment work gate
    /// (issue #305), under the same every-driver rule as
    /// [`Self::with_segments`]: the facades below, the exchange transport an
    /// epoch's creation and a board claim reach a task through, and the
    /// scanner's delivery.
    #[must_use]
    pub fn with_work_gate(self, gate: Arc<dyn rakka_agent::AgentWorkGate>) -> Self {
        self.task_transport.install_work_gate(gate.clone());
        self.wake_delivery.install_work_gate(gate.clone());
        *self
            .work_gate
            .lock()
            .expect("the work-gate slot should not be poisoned") = Some(gate);
        self
    }

    /// A task entity at `scope`, wired the way every driver of the fixture's
    /// tasks is: the wake-timer parker, and the segment sink, metrics
    /// recorder and work gate a test enabled.
    pub fn task_store_at(
        &self,
        scope: AgentTaskScope,
    ) -> AgentTaskEntityStore<TaskStore, AgentStore, InMemoryAgentTaskHistoryStore> {
        let mut task = AgentTaskEntityStore::new(
            scope,
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        )
        .with_wake_timers(self.rewake_parker.clone());
        if let Some(segments) = &self.segments {
            task = task.with_segments(segments.clone());
        }
        if let Some(metrics) = &self.metrics {
            task = task.with_metrics(metrics.clone());
        }
        if let Some(gate) = wired_gate(&self.work_gate) {
            task = task.with_work_gate(gate);
        }
        task
    }

    pub fn now(&self) -> AgentTimestampMillis {
        AgentTimestampMillis::new(self.clock.fetch_add(1, Ordering::SeqCst))
    }

    pub async fn instantiate_agent(&self) {
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.task_definitions.insert(task_definition_id());
        self.instantiate_agent_with_envelope(envelope).await;
    }

    /// Instantiates the agent under an explicit authority envelope, for tests
    /// whose dispatches must pass the slice 1.8 authority gate.
    pub async fn instantiate_agent_with_envelope(&self, envelope: AgentAuthorityEnvelope) {
        self.instantiate_agent_with_envelope_at(agent_scope(), envelope)
            .await;
    }

    /// Instantiates an agent at an explicit scope — the handoff target the
    /// transfer tests offer the task to.
    pub async fn instantiate_agent_at(&self, scope: AgentScope) {
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.task_definitions.insert(task_definition_id());
        self.instantiate_agent_with_envelope_at(scope, envelope)
            .await;
    }

    /// Instantiates every named agent as a moderated-conversation
    /// participant: the plain envelope plus the `Moderation` coordination
    /// capability the turn door reads
    /// ([specification 8.8](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A conversation's roster is trusted application wiring and never an
    /// authority source of its own, so a speaker the roster admits but whose
    /// definition does not grant `Moderation` — including one with no durable
    /// record at all — is refused `conversation-moderation-unauthorized`.
    pub async fn instantiate_conversation_participants(&self, participants: &[&str]) {
        for participant in participants {
            let scope = AgentScope::new(
                tenant(),
                AgentId::new(*participant).expect("the agent id should be valid"),
            )
            .expect("the agent scope should be valid");
            let mut envelope = AgentAuthorityEnvelope::empty();
            envelope.task_definitions.insert(task_definition_id());
            envelope
                .coordination_capabilities
                .insert(rakka_agent::AgentCoordinationCapabilityKind::Moderation);
            self.instantiate_agent_with_envelope_at(scope, envelope)
                .await;
        }
    }

    /// Instantiates an agent that may claim work off a shared team board: the
    /// plain envelope plus the `Team` coordination capability the claim's
    /// assignment door reads
    /// ([specification 8.8](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Board membership is trusted application wiring and never an authority
    /// source of its own, so a member that skips this is refused
    /// `team-coordination-unauthorized` at the door and its board entry
    /// reopens.
    pub async fn instantiate_team_member_at(&self, scope: AgentScope) {
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.task_definitions.insert(task_definition_id());
        envelope
            .coordination_capabilities
            .insert(rakka_agent::AgentCoordinationCapabilityKind::Team);
        self.instantiate_agent_with_envelope_at(scope, envelope)
            .await;
    }

    /// Instantiates an agent at an explicit scope under an explicit envelope.
    ///
    /// The operation id derives from the envelope (see
    /// [`instantiate_operation_id`]), so re-instantiating the same scope
    /// under a *different* envelope refuses `AlreadyInstantiated` loudly
    /// instead of answering `Duplicate`-Ok and silently granting nothing.
    pub async fn instantiate_agent_with_envelope_at(
        &self,
        scope: AgentScope,
        envelope: AgentAuthorityEnvelope,
    ) {
        let operation_id = instantiate_operation_id(&scope, &envelope);
        let definition = AgentDefinition::new(
            AgentDefinitionId::new("support-v1").expect("definition id should be valid"),
            "Resolves customer support tickets end to end.",
            envelope,
        )
        .expect("the agent definition should be valid");

        let mut agent = AgentEntityStore::new(scope.clone(), self.agents.clone());
        agent.recover().await.expect("the agent should recover");
        agent
            .apply(AgentEntityCommand::Instantiate {
                operation_id,
                definition: Box::new(definition),
                settings: Box::new(AgentSettings::default()),
                provenance: Box::new(provenance(1)),
            })
            .await
            .expect("the agent should instantiate");
    }

    /// Terminates the agent at an explicit scope through its lifecycle
    /// protocol (issue #231).
    pub async fn terminate_agent_at(&self, scope: AgentScope) {
        terminate_agent_in(&self.agents, scope).await;
    }

    /// Terminates the fixture agent through its lifecycle protocol.
    pub async fn terminate_agent(&self) {
        self.terminate_agent_at(agent_scope()).await;
    }

    /// Suspends or resumes the fixture agent through its lifecycle protocol.
    pub async fn set_suspended(&self, suspended: bool, discriminator: &str) {
        let mut agent = AgentEntityStore::new(agent_scope(), self.agents.clone());
        agent.recover().await.expect("the agent recovers");
        let expected_lifecycle_revision = agent
            .state()
            .expect("the state reads")
            .expect("the agent exists")
            .lifecycle_revision();
        let operation_id = AgentOperationId::for_agent(
            AgentOperationKind::LifecycleCommand,
            &agent_scope(),
            discriminator,
        )
        .expect("operation id should be derivable");
        let command = if suspended {
            AgentEntityCommand::Suspend {
                operation_id,
                expected_lifecycle_revision,
                provenance: Box::new(provenance(91)),
            }
        } else {
            AgentEntityCommand::Resume {
                operation_id,
                expected_lifecycle_revision,
                provenance: Box::new(provenance(92)),
            }
        };
        agent
            .apply(command)
            .await
            .expect("the lifecycle command applies");
    }

    /// Creates the task. Its assignment decision commits with the creation, and
    /// the run-creation exchange it owes is driven to the run entity.
    pub async fn create_task(&self) {
        self.create_task_with(task_definition()).await;
    }

    /// Creates the task with an ingress trace context, the way the A2A surface
    /// stamps a traced send's creation.
    pub async fn create_task_traced(&self, telemetry: rakka_agent_workflow::AgentTelemetryContext) {
        self.create_task_inner(task_definition(), telemetry).await;
    }

    /// Creates the task under an explicit definition, for tests that need their
    /// own budget ceilings.
    pub async fn create_task_with(&self, definition: AgentTaskDefinition) {
        self.create_task_inner(definition, Default::default()).await;
    }

    async fn create_task_inner(
        &self,
        definition: AgentTaskDefinition,
        telemetry: rakka_agent_workflow::AgentTelemetryContext,
    ) {
        let mut task = self.task_store_at(task_scope());
        let now = self.now();
        task.recover(now).await.expect("the task should recover");
        let _reply = task
            .apply(
                AgentTaskEntityCommand::Create {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::TaskCreation,
                        [TENANT, TASK, "1"],
                    )
                    .expect("operation id should be derivable"),
                    creation: Box::new(AgentTaskCreation {
                        definition,
                        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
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
                        telemetry,
                        delegation: None,
                    }),
                },
                &self.router,
                now,
            )
            .await;
    }

    /// Creates the continuous root control task: the fixture goal, the default
    /// continuous wake policy, and the standard agent-owned definition.
    pub async fn create_continuous_task(&self) {
        self.create_continuous_task_with_mode(continuous_goal_mode(wake_policy()))
            .await;
    }

    /// Creates the continuous root control task as a human-owned controller:
    /// no assignee and no assignment machinery of its own, so the only runs
    /// in the world are the epochs its controller admits.
    pub async fn create_continuous_control_task(&self, goal_mode: AgentGoalMode) {
        let reply = self
            .apply_task_command(continuous_control_creation_command(goal_mode))
            .await
            .expect("the control task creation applies");
        assert!(
            matches!(reply, rakka_agent::AgentTaskEntityReply::Applied { .. }),
            "the control task is created, got {reply:?}"
        );
    }

    /// Creates the continuous root control task under an explicit goal mode.
    pub async fn create_continuous_task_with_mode(&self, goal_mode: AgentGoalMode) {
        let mut task = self.task_store_at(task_scope());
        let now = self.now();
        task.recover(now).await.expect("the task should recover");
        let _reply = task
            .apply(
                AgentTaskEntityCommand::Create {
                    operation_id: AgentOperationId::new(
                        AgentOperationKind::TaskCreation,
                        [TENANT, TASK, "1"],
                    )
                    .expect("operation id should be derivable"),
                    creation: Box::new(AgentTaskCreation {
                        // Agent-owned, so the task's own run holds a share of
                        // the goal's ledger beside the epochs. With no
                        // ceiling there is always enough for both.
                        definition: unbounded_task_definition(),
                        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                            .expect("the input is inline-bounded"),
                        assignee: Some(agent_id()),
                        team: None,
                        goal: Some(goal_id()),
                        goal_mode,
                        goal_spec: None,
                        parent: None,
                        dependencies: Vec::new(),
                        escrow: None,
                        wake: None,
                        delegation: None,
                        telemetry: Default::default(),
                    }),
                },
                &self.router,
                now,
            )
            .await;
    }

    /// Applies one command to the fixture task through a freshly materialized
    /// entity — every call is already a restart.
    pub async fn apply_task_command(
        &self,
        command: AgentTaskEntityCommand,
    ) -> Result<rakka_agent::AgentTaskEntityReply, rakka_agent::AgentTaskError> {
        let mut task = self.task_store_at(task_scope());
        let now = self.now();
        task.recover(now).await?;
        task.apply(command, &self.router, self.now()).await
    }

    /// A wake scanner over the fixture's durable wake index and its in-process
    /// delivery, on the fixture's shared clock.
    pub fn wake_scanner(&self) -> WakeScanner {
        AgentWakeScanner::with_clock_and_metrics(
            AgentWakeTimerStore::new(self.wakes.clone()),
            self.wake_delivery.clone(),
            SharedAtomicWorkflowClock::new(self.clock.clone()),
            AgentWakeScannerSettings::default(),
            Arc::new(rakka_core::NoopMetricsRecorder),
        )
    }

    /// Durably parks one scheduled occurrence for the fixture's goal and root
    /// control task, as the application's schedule layer would.
    pub async fn schedule_wake(&self, due_at: u64, revision: ScheduleRevision) -> AgentWakeBinding {
        let binding = scheduled_wake_binding(due_at, revision);
        let entry = AgentWakeTimerEntry::new(
            binding.clone(),
            task_scope().task().clone(),
            AgentTimestampMillis::new(due_at),
        );
        AgentWakeTimerStore::new(self.wakes.clone())
            .schedule_occurrence(entry)
            .await
            .expect("the occurrence should park");
        binding
    }

    /// A run entity over an explicit scope — the epoch runs the continuous
    /// tests drive.
    pub fn run_at(&self, scope: &AgentRunScope) -> AgentRunEntityStore<RunStore, S> {
        let mut entity = run_entity(scope, &self.runs, &self.effects)
            .with_effect_policies(self.policies.clone());
        if let Some(memory) = &self.memory {
            entity = entity.with_memory(memory.clone());
        }
        if let Some(decisions) = &self.decisions {
            entity = entity.with_decision_events(decisions.clone());
        }
        entity = entity.with_decision_event_vocabulary(self.decision_vocabulary);
        if let Some(segments) = &self.segments {
            entity = entity.with_segments(segments.clone());
        }
        if let Some(metrics) = &self.metrics {
            entity = entity.with_metrics(metrics.clone());
        }
        if let Some(delegation) = &self.delegation {
            entity = entity.with_delegation(delegation.clone());
        }
        if let Some(workflow_tools) = &self.workflow_tools {
            entity = entity.with_workflow_tools(workflow_tools.clone());
        }
        entity
    }

    /// Applies one command to a task entity at an explicit scope — the
    /// delegated child tasks the fan-out tests create and cancel.
    pub async fn apply_task_command_at(
        &self,
        scope: &AgentTaskScope,
        command: AgentTaskEntityCommand,
    ) -> Result<rakka_agent::AgentTaskEntityReply, rakka_agent::AgentTaskError> {
        let mut task = self.task_store_at(scope.clone());
        let now = self.now();
        task.recover(now).await?;
        task.apply(command, &self.router, self.now()).await
    }

    /// Settles one task entity at an explicit scope, the way a recovery sweep
    /// would.
    pub async fn settle_task_at(
        &self,
        scope: &AgentTaskScope,
    ) -> Result<rakka_agent::AgentTaskProgress, String> {
        let mut task = self.task_store_at(scope.clone());
        let now = self.now();
        task.recover(now)
            .await
            .map_err(|error| error.code().to_string())?;
        task.settle_side_effects(&self.router, self.now())
            .await
            .map_err(|error| error.code().to_string())
    }

    /// Applies one command to a team entity at an explicit scope, rebuilding
    /// the entity from durable state — every call is already a restart.
    pub async fn apply_team_command_at(
        &self,
        scope: &rakka_agent::AgentTeamScope,
        command: rakka_agent::AgentTeamEntityCommand,
    ) -> Result<rakka_agent::AgentTeamEntityReply, rakka_agent::AgentTeamError> {
        let mut team = rakka_agent::AgentTeamEntityStore::new(
            scope.clone(),
            self.teams.clone(),
            self.team_history.clone(),
        );
        if let Some(metrics) = &self.metrics {
            team = team.with_metrics(metrics.clone());
        }
        let now = self.now();
        team.recover(now).await?;
        team.apply(command, &self.router, self.now()).await
    }

    /// Settles one team entity at an explicit scope, the way a recovery
    /// sweep would: expiry observation, history flush, and the courier.
    pub async fn settle_team_at(
        &self,
        scope: &rakka_agent::AgentTeamScope,
    ) -> Result<rakka_agent::AgentTeamProgress, String> {
        let mut team = rakka_agent::AgentTeamEntityStore::new(
            scope.clone(),
            self.teams.clone(),
            self.team_history.clone(),
        );
        if let Some(metrics) = &self.metrics {
            team = team.with_metrics(metrics.clone());
        }
        let now = self.now();
        team.recover(now)
            .await
            .map_err(|error| error.code().to_string())?;
        team.settle_side_effects(&self.router, self.now())
            .await
            .map_err(|error| error.code().to_string())
    }

    /// The bounded projection of one team entity, rebuilt from durable state.
    pub async fn team_snapshot_at(
        &self,
        scope: &rakka_agent::AgentTeamScope,
    ) -> Option<rakka_agent::AgentTeamSnapshot> {
        let mut team = rakka_agent::AgentTeamEntityStore::new(
            scope.clone(),
            self.teams.clone(),
            self.team_history.clone(),
        );
        let now = self.now();
        team.recover(now).await.ok()?;
        team.snapshot().ok().flatten()
    }

    /// Applies one command to a conversation entity at an explicit scope,
    /// rebuilding the entity from durable state — every call is already a
    /// restart.
    pub async fn apply_conversation_command_at(
        &self,
        scope: &rakka_agent::AgentConversationScope,
        command: rakka_agent::AgentConversationEntityCommand,
    ) -> Result<rakka_agent::AgentConversationEntityReply, rakka_agent::AgentConversationError>
    {
        let mut conversation = rakka_agent::AgentConversationEntityStore::new(
            scope.clone(),
            self.conversations.clone(),
            self.agents.clone(),
            self.conversation_history.clone(),
        );
        if let Some(metrics) = &self.metrics {
            conversation = conversation.with_metrics(metrics.clone());
        }
        let now = self.now();
        conversation.recover(now).await?;
        conversation.apply(command, &self.router, self.now()).await
    }

    /// Settles one conversation entity at an explicit scope, the way a
    /// recovery sweep would: expiry observation, history flush, and the
    /// courier.
    pub async fn settle_conversation_at(
        &self,
        scope: &rakka_agent::AgentConversationScope,
    ) -> Result<rakka_agent::AgentConversationProgress, String> {
        let mut conversation = rakka_agent::AgentConversationEntityStore::new(
            scope.clone(),
            self.conversations.clone(),
            self.agents.clone(),
            self.conversation_history.clone(),
        );
        if let Some(metrics) = &self.metrics {
            conversation = conversation.with_metrics(metrics.clone());
        }
        let now = self.now();
        conversation
            .recover(now)
            .await
            .map_err(|error| error.code().to_string())?;
        conversation
            .settle_side_effects(&self.router, self.now())
            .await
            .map_err(|error| error.code().to_string())
    }

    /// The bounded projection of one conversation entity, rebuilt from
    /// durable state.
    pub async fn conversation_snapshot_at(
        &self,
        scope: &rakka_agent::AgentConversationScope,
    ) -> Option<rakka_agent::AgentConversationSnapshot> {
        let mut conversation = rakka_agent::AgentConversationEntityStore::new(
            scope.clone(),
            self.conversations.clone(),
            self.agents.clone(),
            self.conversation_history.clone(),
        );
        let now = self.now();
        conversation.recover(now).await.ok()?;
        conversation.snapshot().ok().flatten()
    }

    /// The serialized size of one conversation's persisted state — the whole
    /// record the compare-and-set writes, which is what the state bound
    /// governs.
    pub async fn conversation_state_bytes(
        &self,
        scope: &rakka_agent::AgentConversationScope,
    ) -> Option<usize> {
        use rakka_persistence::DurableStateStore;

        let record = self
            .conversations
            .load(&scope.persistence_id())
            .await
            .ok()??;
        serde_json::to_vec(&record.state)
            .ok()
            .map(|bytes| bytes.len())
    }

    /// How many history entries one conversation still owes its sink.
    pub async fn conversation_pending_history(
        &self,
        scope: &rakka_agent::AgentConversationScope,
    ) -> Option<usize> {
        use rakka_persistence::DurableStateStore;

        let record = self
            .conversations
            .load(&scope.persistence_id())
            .await
            .ok()??;
        Some(record.state.pending_history().len())
    }

    /// Drives the root controller, one epoch task, and that epoch's run until
    /// the epoch run terminates and every owed exchange settles — the
    /// recovery sweep of the continuous world. Every entity is rebuilt from
    /// durable state each round, so each round is already a restart.
    pub async fn pump_epoch(
        &self,
        epoch: &AgentTaskScope,
        run: &AgentRunScope,
    ) -> Result<(), String> {
        for _round in 0..64 {
            let mut outstanding = 0;
            for scope in [task_scope(), epoch.clone()] {
                let progress = self.settle_task_at(&scope).await?;
                outstanding += progress.outstanding;
            }

            let now = self.now();
            let mut entity = self.run_at(run);
            let (progress, answered, terminal) = match entity.recover(now).await {
                // The epoch's run may not exist yet: the creation and
                // assignment exchanges are still in flight.
                Err(_) => (Default::default(), 0, false),
                Ok(_) => {
                    let progress = entity
                        .settle_side_effects(&self.router, self.now())
                        .await
                        .map_err(|error| error.code().to_string())?;
                    let answered = self
                        .dispatcher
                        .drive(&mut entity, &self.router, self.now())
                        .await
                        .map_err(|error| error.code().to_string())?;
                    let terminal = entity
                        .state()
                        .ok()
                        .and_then(|state| state.status())
                        .is_some_and(rakka_agent::AgentRunStatus::is_terminal);
                    (progress, answered, terminal)
                }
            };

            if terminal && outstanding == 0 && progress.outstanding == 0 && answered == 0 {
                return Ok(());
            }
        }
        Err("the continuous world did not converge".to_string())
    }

    pub fn run(&self) -> AgentRunEntityStore<RunStore, S> {
        let mut entity = run_entity(&run_scope(), &self.runs, &self.effects)
            .with_effect_policies(self.policies.clone());
        if let Some(memory) = &self.memory {
            entity = entity.with_memory(memory.clone());
        }
        if let Some(decisions) = &self.decisions {
            entity = entity.with_decision_events(decisions.clone());
        }
        entity = entity.with_decision_event_vocabulary(self.decision_vocabulary);
        if let Some(segments) = &self.segments {
            entity = entity.with_segments(segments.clone());
        }
        if let Some(metrics) = &self.metrics {
            entity = entity.with_metrics(metrics.clone());
        }
        if let Some(delegation) = &self.delegation {
            entity = entity.with_delegation(delegation.clone());
        }
        if let Some(workflow_tools) = &self.workflow_tools {
            entity = entity.with_workflow_tools(workflow_tools.clone());
        }
        entity
    }

    /// Drives everything the task and the run owe until nothing moves.
    ///
    /// This is what a recovery sweep does, and what the entity does to itself
    /// after every transition. It reads only durable state, so calling it after a
    /// crash is the same operation as calling it after a success.
    ///
    /// It returns the first error it hits, which is how an injected crash
    /// surfaces.
    pub async fn pump(&self) -> Result<(), String> {
        for _round in 0..64 {
            let now = self.now();
            let mut task = self.task_store_at(task_scope());
            task.recover(now)
                .await
                .map_err(|error| error.code().to_string())?;
            task.settle_side_effects(&self.router, now)
                .await
                .map_err(|error| error.code().to_string())?;

            let now = self.now();
            let mut run = self.run();
            run.recover(now)
                .await
                .map_err(|error| error.code().to_string())?;
            let progress = run
                .settle_side_effects(&self.router, now)
                .await
                .map_err(|error| error.code().to_string())?;
            let answered = self
                .dispatcher
                .drive(&mut run, &self.router, self.now())
                .await
                .map_err(|error| error.code().to_string())?;

            let terminal = run
                .state()
                .ok()
                .and_then(|state| state.status())
                .is_some_and(AgentRunStatus::is_terminal);
            if terminal {
                return Ok(());
            }
            if progress.transitions == 0
                && progress.effects_dispatched == 0
                && progress.settled == 0
                && progress.failed == 0
                && answered == 0
            {
                return Ok(());
            }
        }
        Err("the loop did not quiesce".to_string())
    }

    /// Drives a run that has already ended until it holds no outstanding
    /// effect of `kind`. [`Self::pump`] stops at terminal; this is what an
    /// application that keeps pumping a terminal run's outbox does for the
    /// promotion or claim append it accepted inside the post-terminal window.
    pub async fn pump_post_terminal(
        &self,
        kind: rakka_agent::AgentRunEffectKind,
    ) -> Result<(), String> {
        for _round in 0..16 {
            let now = self.now();
            let mut run = self.run();
            run.recover(now)
                .await
                .map_err(|error| error.code().to_string())?;
            run.settle_side_effects(&self.router, now)
                .await
                .map_err(|error| error.code().to_string())?;
            self.dispatcher
                .drive(&mut run, &self.router, self.now())
                .await
                .map_err(|error| error.code().to_string())?;
            let outstanding = run
                .state()
                .map_err(|error| error.code().to_string())?
                .loop_state()
                .is_some_and(|loop_state| {
                    loop_state
                        .effects()
                        .iter()
                        .any(|effect| effect.kind() == kind && effect.is_outstanding())
                });
            if !outstanding {
                return Ok(());
            }
        }
        Err("the post-terminal effect did not settle".to_string())
    }

    pub async fn run_snapshot(&self) -> Option<AgentRunSnapshot> {
        let mut run = self.run();
        let now = self.now();
        run.recover(now).await.expect("the run should recover");
        run.snapshot().expect("the snapshot should read")
    }

    pub async fn task_snapshot(&self) -> AgentTaskSnapshot {
        let mut task = self.task_store_at(task_scope());
        let now = self.now();
        task.recover(now).await.expect("the task should recover");
        task.snapshot()
            .expect("the snapshot should read")
            .expect("the task exists")
    }
}

impl<A: AgentModelAdapter> Fixture<A, InMemoryAgentRunEffectSink> {
    pub fn dispatched_effects(&self) -> usize {
        self.effects.len(&run_scope())
    }
}

/// The whole sharded world: real agent, task, and run entity types registered
/// on one node's `ClusterSharding`, exchanging through the testkit's
/// `LocalShardedExchangeRoute` — the production sharded route's own local
/// arm, so the durable path is production's minus only the TCP transport.
///
/// Every durable store is a crash-armable pass-through, so a sharded test can
/// inject owner kills exactly as the direct-drive fixtures do. The world is
/// deliberately scope-free: a test derives its entity refs from its own
/// scopes via [`Self::agent_ref`], [`Self::task_ref`], and [`Self::run_ref`].
pub struct ShardedWorld {
    /// The actor system that owns every resident entity.
    pub system: rakka_core::ActorSystem,
    /// The sharding fabric all three entity types are registered on.
    pub sharding: rakka_sharding::ClusterSharding,
    /// Durable agent-entity store.
    pub agents: AgentStore,
    /// Durable task-entity store.
    pub tasks: TaskStore,
    /// Durable run-entity store.
    pub runs: RunStore,
    /// Durable team-entity store.
    pub teams: TeamStore,
    /// The team history sink the sharded team entities flush to.
    pub team_history: rakka_agent::InMemoryAgentTeamHistoryStore,
    /// Durable conversation-entity store.
    pub conversations: ConversationStore,
    /// The conversation history sink the sharded conversation entities
    /// flush to.
    pub conversation_history: rakka_agent::InMemoryAgentConversationHistoryStore,
    /// The scripted model/tool answers a test drives ready effects with.
    pub dispatcher: ScriptedDispatcher,
    /// The agent entity type's sharding registration.
    pub agent_registration: rakka_agent::AgentEntityRegistration,
    /// The task entity type's sharding registration.
    pub task_registration: rakka_agent::AgentTaskEntityRegistration,
    /// The run entity type's sharding registration.
    pub run_registration: rakka_agent::AgentRunEntityRegistration,
    /// The team entity type's sharding registration.
    pub team_registration: rakka_agent::AgentTeamEntityRegistration,
    /// The conversation entity type's sharding registration.
    pub conversation_registration: rakka_agent::AgentConversationEntityRegistration,
}

impl ShardedWorld {
    /// The ask timeout of the local sharded exchange routes.
    pub const ASK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

    /// Wires the three sharded entity types over fresh stores.
    ///
    /// `idle` is every type's idle-passivation window; `policies`, when
    /// given, become the run entity's effect policies.
    pub fn new(
        name: &str,
        idle: std::time::Duration,
        dispatcher: ScriptedDispatcher,
        policies: Option<AgentEffectPolicies>,
    ) -> Self {
        use rakka_agent::testkit::LocalShardedExchangeRoute;
        use rakka_agent::{
            agent_conversation_entity_type_key, agent_entity_type_key, agent_run_entity_type_key,
            agent_task_entity_type_key, agent_team_entity_type_key,
            init_agent_conversation_entity_sharding, init_agent_entity_sharding,
            init_agent_run_entity_sharding, init_agent_task_entity_sharding,
            init_agent_team_entity_sharding, AgentConversationEntityMessage,
            AgentConversationEntityShardingSettings, AgentEntityShardingSettings,
            AgentRunEntityMessage, AgentRunEntityShardingSettings, AgentTaskEntityMessage,
            AgentTaskEntityShardingSettings, AgentTeamEntityMessage,
            AgentTeamEntityShardingSettings,
        };

        let system = rakka_core::ActorSystem::new(name);
        let sharding = rakka_sharding::ClusterSharding::get(&system);
        let agents = AgentStore::new();
        let tasks = TaskStore::new();
        let runs = RunStore::new();
        let teams = TeamStore::new();
        let team_history = rakka_agent::InMemoryAgentTeamHistoryStore::new();
        let conversations = ConversationStore::new();
        let conversation_history = rakka_agent::InMemoryAgentConversationHistoryStore::new();
        let history = InMemoryAgentTaskHistoryStore::new();
        let effects = InMemoryAgentRunEffectSink::new();
        let clock = Arc::new(AtomicU64::new(1));

        // The routes need the registrations and the registrations need the
        // router: the deferred router is that late binding and nothing more.
        let deferred = DeferredExchangeRouter::new();
        let entity_clock = {
            let clock = clock.clone();
            Arc::new(move || AgentTimestampMillis::new(clock.fetch_add(1, Ordering::SeqCst)))
        };

        let agent_registration = init_agent_entity_sharding(
            &sharding,
            agents.clone(),
            AgentEntityShardingSettings::new(agent_entity_type_key()).with_idle_passivation(idle),
        )
        .expect("agent entity sharding initializes");
        let task_registration = init_agent_task_entity_sharding(
            &sharding,
            tasks.clone(),
            agents.clone(),
            history,
            deferred.as_router(),
            AgentTaskEntityShardingSettings::new(agent_task_entity_type_key())
                .with_idle_passivation(idle)
                .with_clock(entity_clock.clone()),
        )
        .expect("task entity sharding initializes");
        let mut run_settings = AgentRunEntityShardingSettings::new(agent_run_entity_type_key())
            .with_idle_passivation(idle)
            .with_clock(entity_clock);
        if let Some(policies) = policies {
            run_settings = run_settings.with_effect_policies(policies);
        }
        let run_registration = init_agent_run_entity_sharding(
            &sharding,
            runs.clone(),
            effects,
            deferred.as_router(),
            run_settings,
        )
        .expect("run entity sharding initializes");
        let team_registration = init_agent_team_entity_sharding(
            &sharding,
            teams.clone(),
            team_history.clone(),
            deferred.as_router(),
            AgentTeamEntityShardingSettings::new(agent_team_entity_type_key())
                .with_idle_passivation(idle)
                .with_clock({
                    let clock = clock.clone();
                    Arc::new(move || {
                        AgentTimestampMillis::new(clock.fetch_add(1, Ordering::SeqCst))
                    })
                }),
        )
        .expect("team entity sharding initializes");
        let conversation_registration = init_agent_conversation_entity_sharding(
            &sharding,
            conversations.clone(),
            agents.clone(),
            conversation_history.clone(),
            deferred.as_router(),
            AgentConversationEntityShardingSettings::new(agent_conversation_entity_type_key())
                .with_idle_passivation(idle)
                .with_clock({
                    let clock = clock.clone();
                    Arc::new(move || {
                        AgentTimestampMillis::new(clock.fetch_add(1, Ordering::SeqCst))
                    })
                }),
        )
        .expect("conversation entity sharding initializes");

        let router = AgentExchangeRouter::new()
            .with_route(
                AgentEntityClass::Task,
                Arc::new(LocalShardedExchangeRoute::new(
                    sharding.clone(),
                    task_registration.key().clone(),
                    Self::ASK_TIMEOUT,
                    |envelope, reply_to| AgentTaskEntityMessage::Exchange {
                        envelope: Box::new(envelope),
                        reply_to,
                    },
                )),
            )
            .with_route(
                AgentEntityClass::Run,
                Arc::new(LocalShardedExchangeRoute::new(
                    sharding.clone(),
                    run_registration.key().clone(),
                    Self::ASK_TIMEOUT,
                    |envelope, reply_to| AgentRunEntityMessage::Exchange {
                        envelope: Box::new(envelope),
                        reply_to,
                    },
                )),
            )
            .with_route(
                AgentEntityClass::Team,
                Arc::new(LocalShardedExchangeRoute::new(
                    sharding.clone(),
                    team_registration.key().clone(),
                    Self::ASK_TIMEOUT,
                    |envelope, reply_to| AgentTeamEntityMessage::Exchange {
                        envelope: Box::new(envelope),
                        reply_to,
                    },
                )),
            )
            .with_route(
                AgentEntityClass::Conversation,
                Arc::new(LocalShardedExchangeRoute::new(
                    sharding.clone(),
                    conversation_registration.key().clone(),
                    Self::ASK_TIMEOUT,
                    |envelope, reply_to| AgentConversationEntityMessage::Exchange {
                        envelope: Box::new(envelope),
                        reply_to,
                    },
                )),
            );
        deferred.install(router);

        Self {
            system,
            sharding,
            agents,
            tasks,
            runs,
            teams,
            team_history,
            conversations,
            conversation_history,
            dispatcher,
            agent_registration,
            task_registration,
            run_registration,
            team_registration,
            conversation_registration,
        }
    }

    /// The sharded ref for one agent scope.
    pub fn agent_ref(&self, scope: &AgentScope) -> rakka_agent::AgentEntityRef {
        rakka_agent::registered_agent_entity_ref(&self.agent_registration, scope)
    }

    /// Instantiates every named agent as a moderated-conversation
    /// participant on the real sharded agent entity — the `Fixture` helper of
    /// the same name, over the deployment-shaped wiring.
    ///
    /// The conversation entity reads these records durably rather than asking
    /// the entity, so they stay readable while every agent is passivated,
    /// which is exactly what the passivation tests need.
    pub async fn instantiate_conversation_participants(&self, participants: &[&str]) {
        for participant in participants {
            let scope = AgentScope::new(
                tenant(),
                AgentId::new(*participant).expect("the agent id should be valid"),
            )
            .expect("the agent scope should be valid");
            let mut envelope = AgentAuthorityEnvelope::empty();
            envelope.task_definitions.insert(task_definition_id());
            envelope
                .coordination_capabilities
                .insert(rakka_agent::AgentCoordinationCapabilityKind::Moderation);
            // Envelope-derived operation id, for the reason
            // `instantiate_operation_id` gives: a mixed-helper
            // re-instantiate must fail loudly, never silently grant
            // nothing.
            let operation_id = instantiate_operation_id(&scope, &envelope);
            let definition = AgentDefinition::new(
                AgentDefinitionId::new("support-v1").expect("the definition id should be valid"),
                "Resolves customer support tickets end to end.",
                envelope,
            )
            .expect("the agent definition should be valid");
            let mut agent = AgentEntityStore::new(scope.clone(), self.agents.clone());
            agent.recover().await.expect("the agent should recover");
            agent
                .apply(AgentEntityCommand::Instantiate {
                    operation_id,
                    definition: Box::new(definition),
                    settings: Box::new(AgentSettings::default()),
                    provenance: Box::new(provenance(1)),
                })
                .await
                .expect("the agent should instantiate");
        }
    }

    /// The sharded ref for one task scope.
    pub fn task_ref(&self, scope: &AgentTaskScope) -> rakka_agent::AgentTaskEntityRef {
        rakka_agent::registered_agent_task_entity_ref(&self.task_registration, scope)
    }

    /// The sharded ref for one run scope.
    pub fn run_ref(&self, scope: &AgentRunScope) -> rakka_agent::AgentRunEntityRef {
        rakka_agent::registered_agent_run_entity_ref(&self.run_registration, scope)
    }

    /// The sharded ref for one team scope.
    pub fn team_ref(&self, scope: &rakka_agent::AgentTeamScope) -> rakka_agent::AgentTeamEntityRef {
        rakka_agent::registered_agent_team_entity_ref(&self.team_registration, scope)
    }

    /// The sharded ref for one conversation scope.
    pub fn conversation_ref(
        &self,
        scope: &rakka_agent::AgentConversationScope,
    ) -> rakka_agent::AgentConversationEntityRef {
        rakka_agent::registered_agent_conversation_entity_ref(
            &self.conversation_registration,
            scope,
        )
    }

    /// How many entity actors of any class are resident on this node.
    pub fn resident_entities(&self) -> usize {
        let agent = self
            .sharding
            .registration_state(self.agent_registration.key())
            .expect("the agent registration exists")
            .local_entity_count();
        let task = self
            .sharding
            .registration_state(self.task_registration.key())
            .expect("the task registration exists")
            .local_entity_count();
        let run = self
            .sharding
            .registration_state(self.run_registration.key())
            .expect("the run registration exists")
            .local_entity_count();
        let team = self
            .sharding
            .registration_state(self.team_registration.key())
            .expect("the team registration exists")
            .local_entity_count();
        let conversation = self
            .sharding
            .registration_state(self.conversation_registration.key())
            .expect("the conversation registration exists")
            .local_entity_count();
        agent + task + run + team + conversation
    }
}

/// The in-fixture twin of the A2A handoff ingress: builds the deduplicated
/// `RecordHandoff` command from the record — exactly the claims the wire
/// cluster carries — and applies it to the task entity over the fixture's
/// durable stores. The exchanges the transfer owes stay in the journal for
/// the courier (`pump`) to drive, exactly as production drains an outbox.
/// A shared slot for the fixture's work gate (issue #314).
pub type WorkGateSlot = Arc<std::sync::Mutex<Option<Arc<dyn rakka_agent::AgentWorkGate>>>>;

/// The gate in `slot`, if a test wired one.
pub fn wired_gate(slot: &WorkGateSlot) -> Option<Arc<dyn rakka_agent::AgentWorkGate>> {
    slot.lock()
        .expect("the work-gate slot should not be poisoned")
        .clone()
}

pub struct ApplyingHandoffExecutor {
    tasks: TaskStore,
    agents: AgentStore,
    history: rakka_agent::InMemoryAgentTaskHistoryStore,
    rewake: Arc<dyn rakka_agent::AgentWakeRewakeParker>,
    /// The fixture's work-gate slot, so the transfer's own decision asks the
    /// gate as every other driver of the task does (issue #305), even one
    /// wired after this executor was made (issue #314).
    work_gate: WorkGateSlot,
    clock: Arc<AtomicU64>,
    pub seen: std::sync::Mutex<Vec<rakka_agent::AgentHandoffRecord>>,
}

impl ApplyingHandoffExecutor {
    pub fn over(fixture: &Fixture) -> Arc<Self> {
        Arc::new(Self {
            tasks: fixture.tasks.clone(),
            agents: fixture.agents.clone(),
            history: fixture.history.clone(),
            rewake: fixture.rewake_parker.clone(),
            work_gate: fixture.work_gate.clone(),
            clock: fixture.clock.clone(),
            seen: std::sync::Mutex::new(Vec::new()),
        })
    }

    pub fn request_for(
        record: &rakka_agent::AgentHandoffRecord,
    ) -> rakka_agent::AgentTaskHandoffRequest {
        rakka_agent::AgentTaskHandoffRequest {
            handoff: record.handoff.clone(),
            source_agent: record.source_run.agent().clone(),
            source_run: record.source_run.run().clone(),
            source_generation: record.source_generation,
            target: record.resolved.agent.clone(),
            target_task_definition: record.resolved.task_definition.clone(),
            result_schema: record.resolved.result_schema.clone(),
            reason: record.reason.clone(),
            policy_revision: record.policy_revision,
            context: record.context.clone(),
            knowledge_spaces: record.resolved.knowledge_spaces.clone(),
            read_capabilities: record.resolved.read_capabilities.clone(),
        }
    }

    pub async fn apply(
        &self,
        record: &rakka_agent::AgentHandoffRecord,
    ) -> rakka_agent::AgentA2aHandoffFinding {
        let scope = rakka_agent::AgentTaskScope::new(
            record.source_run.tenant().clone(),
            record.task.clone(),
        )
        .expect("the task scope is valid");
        let operation_id = rakka_agent::AgentOperationId::new(
            rakka_agent::AgentOperationKind::Handoff,
            [
                record.source_run.tenant().as_str(),
                record.task.as_str(),
                record.deduplication_key.as_str(),
            ],
        )
        .expect("the operation id derives");
        let mut store = rakka_agent::AgentTaskEntityStore::new(
            scope,
            self.tasks.clone(),
            self.agents.clone(),
            self.history.clone(),
        )
        .with_wake_timers(self.rewake.clone());
        if let Some(gate) = wired_gate(&self.work_gate) {
            store = store.with_work_gate(gate);
        }
        let now = rakka_agent_workflow::AgentTimestampMillis::new(
            self.clock.fetch_add(1, Ordering::SeqCst),
        );
        if let Err(error) = store.recover(now).await {
            return rakka_agent::AgentA2aHandoffFinding::Refused {
                code: error.code().to_string(),
                message: error.to_string(),
                reason: None,
            };
        }
        // The owed exchanges deliberately stay journaled: the executor
        // returns a receipt, and the courier drains the choreography later —
        // never synchronously from inside the send.
        let router = rakka_agent::AgentExchangeRouter::new();
        let reply = store
            .apply(
                rakka_agent::AgentTaskEntityCommand::RecordHandoff {
                    operation_id,
                    request: Box::new(Self::request_for(record)),
                },
                &router,
                rakka_agent_workflow::AgentTimestampMillis::new(
                    self.clock.fetch_add(1, Ordering::SeqCst),
                ),
            )
            .await;
        let echo = store.snapshot().ok().flatten().and_then(|snapshot| {
            snapshot
                .handoff
                .filter(|handoff| handoff.handoff == record.handoff)
                .map(|handoff| handoff.target_generation)
        });
        match reply {
            Ok(
                rakka_agent::AgentTaskEntityReply::Applied { .. }
                | rakka_agent::AgentTaskEntityReply::Duplicate { .. },
            ) => rakka_agent::AgentA2aHandoffFinding::Recorded {
                target_generation: echo.flatten(),
                peer_status: "working".to_string(),
            },
            Ok(other) => rakka_agent::AgentA2aHandoffFinding::Refused {
                code: "unexpected-reply".to_string(),
                message: format!("unexpected entity reply {other:?}"),
                reason: None,
            },
            // The probe posture: an error after the durable commit still
            // echoes the recorded transfer; only an unrecorded transfer is a
            // definitive refusal.
            Err(_) if echo.is_some() => rakka_agent::AgentA2aHandoffFinding::Recorded {
                target_generation: echo.flatten(),
                peer_status: "working".to_string(),
            },
            Err(error) => rakka_agent::AgentA2aHandoffFinding::Refused {
                code: error.code().to_string(),
                message: error.to_string(),
                reason: None,
            },
        }
    }
}

impl rakka_agent::AgentA2aHandoffSendExecutor for ApplyingHandoffExecutor {
    fn execute<'a>(
        &'a self,
        _scope: &'a rakka_agent::AgentRunScope,
        _intent: &'a rakka_agent::AgentRunEffect,
        handoff: &'a rakka_agent::AgentHandoffRecord,
        _credential: Option<&'a rakka_agent_workflow::AgentEphemeralCredential>,
    ) -> rakka_agent::AgentDispatchFuture<'a, rakka_agent::AgentA2aHandoffFinding> {
        self.seen
            .lock()
            .expect("the record log should not be poisoned")
            .push(handoff.clone());
        Box::pin(async move { Ok(self.apply(handoff).await) })
    }
}

/// A send executor that names each child after the skill it serves, so a
/// two-skill fan-out creates two distinct children.
///
/// The fan-out tests, the cancellation tests, and the recovery sweeps all
/// delegate through this one executor: a child's identity must be a pure
/// function of the skill, or a re-drive after a crash could not be told from
/// a second logical child.
pub struct SkillNamedExecutor {
    pub seen: std::sync::Mutex<Vec<AgentDelegationRecord>>,
    fail_skill: Option<&'static str>,
}

impl SkillNamedExecutor {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            seen: std::sync::Mutex::new(Vec::new()),
            fail_skill: None,
        })
    }

    /// An executor whose send for one skill is refused by the peer surface.
    pub fn failing(skill: &'static str) -> Arc<Self> {
        Arc::new(Self {
            seen: std::sync::Mutex::new(Vec::new()),
            fail_skill: Some(skill),
        })
    }

    /// How many sends the executor was asked to perform.
    pub fn invocations(&self) -> usize {
        self.seen
            .lock()
            .expect("the record log should not be poisoned")
            .len()
    }

    /// The distinct delegation identities the executor was asked to send.
    ///
    /// This, not [`Self::invocations`], is the at-most-once assertion a crash
    /// sweep wants: a redispatched send is a retry of one logical delegation,
    /// and the derived identity is what proves it never became a second child.
    pub fn delegations(&self) -> std::collections::BTreeSet<AgentDelegationId> {
        self.seen
            .lock()
            .expect("the record log should not be poisoned")
            .iter()
            .map(|record| record.delegation.clone())
            .collect()
    }
}

/// The child task identity the peer surface derives for one skill.
pub fn child_task_for(skill: &str) -> AgentTaskId {
    AgentTaskId::new(format!("child-{skill}")).expect("task id should be valid")
}

impl AgentA2aSendExecutor for SkillNamedExecutor {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        delegation: &'a AgentDelegationRecord,
        _credential: Option<&'a AgentEphemeralCredential>,
    ) -> AgentDispatchFuture<'a, AgentA2aSendFinding> {
        let recorded = delegation.clone();
        let skill = delegation.requested_skill.as_str().to_string();
        let refused = self.fail_skill == Some(skill.as_str());
        Box::pin(async move {
            // Recorded when the send runs, not when its future is built. Built
            // outside the async block, a dispatch path that constructs this
            // future and abandons it unpolled — an armed store crash between
            // the intent commit and the await, a cancelled dispatch, a timeout
            // — logged an invocation for a send that never reached the peer,
            // while `cancellation_recovery.rs` and `delegation_limits.rs`
            // assert at-most-once semantics off this very log.
            self.seen
                .lock()
                .expect("the record log should not be poisoned")
                .push(recorded);
            if refused {
                return Ok(AgentA2aSendFinding::Refused {
                    code: "peer-unavailable".to_string(),
                    message: "the specialist surface refused the send".to_string(),
                    reason: None,
                });
            }
            Ok(AgentA2aSendFinding::Sent {
                child_task: child_task_for(&skill),
                child_run: None,
                peer_status: "submitted".to_string(),
            })
        })
    }
}

/// The turn that fans out to both specialists and closes the group.
pub fn fan_out_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Fanning out to both specialists and awaiting them.")
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("delegate-1").expect("call id should be valid"),
                delegation_tool_id(),
                serde_json::json!({ "skill": SKILL, "input": { "text": "hello" } }),
            )
            .expect("the tool call is bounded"),
        )
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("delegate-2").expect("call id should be valid"),
                delegation_tool_id(),
                serde_json::json!({ "skill": SKILL_2, "input": { "text": "hello" } }),
            )
            .expect("the tool call is bounded"),
        )
        .with_tool_call(
            AgentToolCallRequest::new(
                AgentToolCallId::new("await-1").expect("call id should be valid"),
                fan_in_tool_id(),
                serde_json::json!({}),
            )
            .expect("the tool call is bounded"),
        )
}

/// The turn the resumed parent proposes its own result from.
pub fn proposing_turn() -> AgentModelTurn {
    AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
        .with_text("Synthesizing the children's evidence.")
        .with_proposal(
            AgentTaskContent::inline(serde_json::json!({ "answer": "synthesized" }))
                .expect("the proposal is inline-bounded"),
        )
}

/// A fixture whose scripted model fans out and then proposes.
///
/// Keyed by turn number rather than by call order. A crash sweep re-asks a turn
/// whose commit was rolled back, and an order-keyed script answers that re-ask
/// with the *next* entry — the proposing turn for a re-asked turn 1, then an
/// empty turn once the queue drains — so the sweep would measure the script's
/// position rather than the run's recovery. `fan_in_recovery.rs` builds this
/// same world by hand for exactly that reason.
pub fn fan_out_fixture(executor: Arc<SkillNamedExecutor>) -> Fixture {
    Fixture::new(
        ScriptedDispatcher::with_adapter(
            DeterministicModelAdapter::new()
                .with_turn_for(1, fan_out_turn())
                .with_turn_for(2, proposing_turn()),
        )
        .with_a2a_send_executor(executor),
    )
    .with_delegation(delegation_config_with_fan_in())
}

/// Instantiates the agent and creates the fan-out goal task.
pub async fn create_fan_out_task(fixture: &Fixture, policy: Option<AgentFanInPolicy>) {
    fixture.instantiate_agent().await;
    fixture
        .apply_task_command(goal_task_creation_command(
            task_definition(),
            goal_spec_draft(goal_spec_with_fan_out(policy, None), true),
        ))
        .await
        .expect("the goal task should create");
}

/// [`create_fan_out_task`] under a trace context, so the run's segments
/// carry durable span identities (issue #70).
pub async fn create_fan_out_task_traced(
    fixture: &Fixture,
    policy: Option<AgentFanInPolicy>,
    telemetry: rakka_agent_workflow::AgentTelemetryContext,
) {
    fixture.instantiate_agent().await;
    let mut command = goal_task_creation_command(
        task_definition(),
        goal_spec_draft(goal_spec_with_fan_out(policy, None), true),
    );
    if let AgentTaskEntityCommand::Create { creation, .. } = &mut command {
        creation.telemetry = telemetry;
    }
    fixture
        .apply_task_command(command)
        .await
        .expect("the goal task should create");
}

/// The committed members, read from the durable cells: `(delegation id,
/// created child task)` per settled cell, in deterministic map order.
pub async fn committed_children(fixture: &Fixture) -> Vec<(AgentDelegationId, AgentTaskId)> {
    let mut run = fixture.run();
    run.recover(fixture.now()).await.expect("recover");
    let state = run.state().expect("state");
    let loop_state = state.loop_state().expect("the loop is running");
    loop_state
        .delegations()
        .iter()
        .filter_map(|(id, cell)| match &cell.status {
            AgentDelegationStatus::ChildCreated { child_task, .. } => {
                Some((id.clone(), child_task.clone()))
            }
            _ => None,
        })
        .collect()
}

/// One child's terminal report, exactly as the child task's owed exchange
/// carries it.
pub fn child_result_envelope(
    fixture: &Fixture,
    delegation: &AgentDelegationId,
    child_task: &AgentTaskId,
    status: AgentTaskStatus,
) -> AgentExchangeEnvelope {
    let tenant = TenantId::new(TENANT);
    let operation_id =
        delegation_result_operation_id(&tenant, delegation).expect("the operation id derives");
    let report = AgentDelegationReport {
        delegation: delegation.clone(),
        child_task: child_task.clone(),
        child_run: None,
        status,
        terminal_reason: (status != AgentTaskStatus::Completed)
            .then(|| "cancellation-requested".to_string()),
        result_digest: (status == AgentTaskStatus::Completed).then(|| {
            AgentTaskContent::inline(serde_json::json!({ "answer": "done" }))
                .expect("the content is inline-bounded")
                .digest()
        }),
        descendants_created: 0,
    };
    let payload = AgentExchangePayload::encode(AGENT_DELEGATION_RESULT_PAYLOAD_TYPE, &report)
        .expect("the report encodes");
    let child_scope =
        AgentTaskScope::new(tenant, child_task.clone()).expect("the child scope is valid");
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::DelegationResult,
        AgentEntityAddress::Task(child_scope),
        AgentEntityAddress::Run(run_scope()),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        fixture.now(),
    )
    .expect("the envelope is valid")
}

/// Creates one real delegated child task under the provenance its creation
/// validated, human-owned so it terminates without the assignment machinery.
pub async fn create_real_child(
    fixture: &Fixture,
    delegation: &rakka_agent::AgentDelegationId,
    child_task: &AgentTaskId,
    skill: &str,
) {
    create_delegated_child(
        fixture,
        delegation,
        child_task,
        skill,
        task_definition().with_ownership(rakka_agent::AgentTaskOwnership::Human),
        None,
    )
    .await;
}

/// Creates one real delegated child task under `definition`, assigned to
/// `assignee` when one is given. [`create_real_child`] is the human-owned
/// form; an agent-owned child gets a run of its own.
pub async fn create_delegated_child(
    fixture: &Fixture,
    delegation: &rakka_agent::AgentDelegationId,
    child_task: &AgentTaskId,
    skill: &str,
    definition: AgentTaskDefinition,
    assignee: Option<AgentId>,
) {
    let tenant = TenantId::new(TENANT);
    let scope = AgentTaskScope::new(tenant, child_task.clone()).expect("the scope is valid");
    let provenance = rakka_agent::AgentTaskDelegationProvenance {
        environments: Default::default(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        delegation: delegation.clone(),
        parent_task: task_scope().task().clone(),
        parent_run: run_scope(),
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        requested_skill: rakka_agent::AgentCapabilityId::new(skill)
            .expect("capability id should be valid"),
        capability_scopes: Default::default(),
        credential_bindings: Vec::new(),
        result_schema: None,
        budget: None,
        deadline: None,
    };
    fixture
        .apply_task_command_at(
            &scope,
            rakka_agent::AgentTaskEntityCommand::Create {
                operation_id: rakka_agent::AgentOperationId::new(
                    rakka_agent::AgentOperationKind::TaskCreation,
                    [TENANT, child_task.as_str(), "1"],
                )
                .expect("the operation id derives"),
                creation: Box::new(rakka_agent::AgentTaskCreation {
                    definition,
                    input: AgentTaskContent::inline(serde_json::json!({ "text": "hello" }))
                        .expect("the input is inline-bounded"),
                    assignee,
                    team: None,
                    goal: None,
                    goal_mode: Default::default(),
                    goal_spec: None,
                    parent: Some(task_scope().task().clone()),
                    dependencies: Vec::new(),
                    escrow: None,
                    wake: None,
                    delegation: Some(Box::new(provenance)),
                    telemetry: Default::default(),
                }),
            },
        )
        .await
        .expect("the child task creates");
}

// Crash-armable, like every other store the fixture owns: the durable
// workflow substrate is where a dispatch attempt's failure detail actually
// lands, so a sweep that cannot kill a worker mid-write to it is not sweeping
// the surface it claims to. `effect_dispatch.rs` already declared these two
// aliases locally; this is the one copy.
pub type WorkflowStore = CrashingStateStore<WorkflowState>;
pub type FleetStore = CrashingStateStore<AgentDispatcherFleetState>;
pub type WorkflowSink = WorkflowAgentRunEffectSink<WorkflowStore, SharedAtomicWorkflowClock>;
pub type Pipeline =
    AgentRunEffectDispatcher<WorkflowStore, FleetStore, RunStore, SharedAtomicWorkflowClock>;

pub const LEASE_MS: u64 = 60_000;

/// An [`AgentDispatchAuthority`] decorator that backdates every issued
/// grant's expiry, so the dispatcher's own pre-attempt revalidation — not the
/// authority — is what refuses the attempt.
pub struct ExpiredGrantAuthority<Inner>(Inner);

impl<Inner: AgentDispatchAuthority> AgentDispatchAuthority for ExpiredGrantAuthority<Inner> {
    fn authorize<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        run: &'a AgentRunState,
        intent: &'a AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
        let inner = self.0.authorize(scope, run, intent, attempt, now);
        Box::pin(async move {
            match inner.await? {
                AgentDispatchDecision::Granted(mut granted) => {
                    granted.grant.expires_at =
                        AgentTimestampMillis::new(now.as_millis().saturating_sub(1));
                    Ok(AgentDispatchDecision::Granted(granted))
                }
                refused => Ok(refused),
            }
        })
    }

    fn review_tool_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        tool: Option<&'a rakka_agent::AgentToolId>,
        content: AgentTaskContent,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentToolResponseDecision> {
        // A wrapper forwards the boundary: the chain it wraps is the one that
        // must run.
        self.0.review_tool_response(scope, intent, tool, content)
    }

    fn review_model_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        turn: rakka_agent::AgentModelTurn,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentModelResponseDecision> {
        // A wrapper forwards the boundary: the chain it wraps is the one that
        // must run.
        self.0.review_model_response(scope, intent, turn)
    }
}

/// What a test's own review of a model answer decides.
pub type AnswerReview = Arc<
    dyn Fn() -> Result<rakka_agent::AgentModelResponseDecision, rakka_agent::AgentDispatchError>
        + Send
        + Sync,
>;

/// An [`AgentDispatchAuthority`] decorator that decides every model answer by
/// the test's own [`AnswerReview`], as a deployment's authority may.
pub struct ReviewingAuthority<Inner>(Inner, AnswerReview);

impl<Inner: AgentDispatchAuthority> AgentDispatchAuthority for ReviewingAuthority<Inner> {
    fn authorize<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        run: &'a AgentRunState,
        intent: &'a AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
        self.0.authorize(scope, run, intent, attempt, now)
    }

    fn review_tool_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        tool: Option<&'a rakka_agent::AgentToolId>,
        content: AgentTaskContent,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentToolResponseDecision> {
        self.0.review_tool_response(scope, intent, tool, content)
    }

    fn review_model_response<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _turn: rakka_agent::AgentModelTurn,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentModelResponseDecision> {
        let decided = (self.1)();
        Box::pin(async move { decided })
    }
}

/// An [`AgentDispatchAuthority`] decorator that grants a tool intent's call
/// under another call id: on a `Granted` decision for a tool intent, the
/// granted call is a copy of the intent's call with the id `relabelled-call`.
///
/// `AgentGrantedDispatch::tool_call` is a public field, so a custom authority
/// that transforms a call need not keep its id. This is that authority.
pub struct RelabelingAuthority<Inner>(pub Inner);

impl<Inner: AgentDispatchAuthority> AgentDispatchAuthority for RelabelingAuthority<Inner> {
    fn authorize<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        run: &'a AgentRunState,
        intent: &'a AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
        let inner = self.0.authorize(scope, run, intent, attempt, now);
        Box::pin(async move {
            match (inner.await?, &intent.request) {
                (
                    AgentDispatchDecision::Granted(mut granted),
                    rakka_agent::AgentRunEffectRequest::Tool { call },
                ) => {
                    let mut relabelled: Box<AgentToolCallRequest> = call.clone();
                    relabelled.call_id =
                        AgentToolCallId::new("relabelled-call").expect("the call id is valid");
                    granted.tool_call = Some(relabelled);
                    Ok(AgentDispatchDecision::Granted(granted))
                }
                (decision, _) => Ok(decision),
            }
        })
    }

    fn review_tool_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        tool: Option<&'a rakka_agent::AgentToolId>,
        content: AgentTaskContent,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentToolResponseDecision> {
        // A wrapper forwards the boundary: the chain it wraps is the one that
        // must run.
        self.0.review_tool_response(scope, intent, tool, content)
    }

    fn review_model_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        turn: rakka_agent::AgentModelTurn,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentModelResponseDecision> {
        // A wrapper forwards the boundary: the chain it wraps is the one that
        // must run.
        self.0.review_model_response(scope, intent, turn)
    }
}

/// A gate that answers one fixed refusal for every intent.
///
/// The refusal's code and message are *application*-authored on the real
/// trait, so this is how a test drives the refusal-settlement paths with
/// strings of its own choosing — which is the only way to see what those paths
/// persist.
pub struct FixedRefusalAuthority(pub AgentAuthorityRefusal);

impl AgentDispatchAuthority for FixedRefusalAuthority {
    fn authorize<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _run: &'a AgentRunState,
        _intent: &'a AgentRunEffect,
        _attempt: u32,
        _now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
        let refusal = self.0.clone();
        Box::pin(async move { Ok(AgentDispatchDecision::Refused(refusal)) })
    }

    fn review_tool_response<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        _tool: Option<&'a rakka_agent::AgentToolId>,
        content: AgentTaskContent,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentToolResponseDecision> {
        // Every dispatch is refused before a tool can run, so no response
        // ever reaches this gate; the decision is stated rather than
        // inherited.
        rakka_agent::accept_tool_response_unchanged(content)
    }

    fn review_model_response<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        turn: rakka_agent::AgentModelTurn,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentModelResponseDecision> {
        // Every dispatch is refused before a model can answer, so no turn ever
        // reaches this gate; the decision is stated rather than inherited.
        rakka_agent::accept_model_response_unchanged(turn)
    }
}

/// The persistence id the run's inbox/outbox `WorkflowState` is stored under.
///
/// Derived exactly as the dispatcher's own inbox derives it — the agent run id
/// mapped onto a `WorkflowId`, whose `persistence_id` adds the substrate's
/// `workflow:` prefix — because a sweep that keys the store any other way
/// loads nothing and reads an empty record as a clean one.
pub fn workflow_persistence_id(run: &AgentRunScope) -> rakka_persistence::PersistenceId {
    rakka_agent_workflow::agent_run_workflow_id(&rakka_agent::workflow_run_id(run)).persistence_id()
}

/// The authority fixture: the common task-and-run fixture over the durable
/// workflow-outbox sink, plus the fleet, the executor, the kill-switch probe,
/// and a configurable [`AgentToolAuthority`] behind the pipeline's required
/// gate.
pub struct AuthorityFixture {
    pub fx: Fixture<DeterministicModelAdapter, WorkflowSink>,
    pub adapter: DeterministicModelAdapter,
    pub registry: AgentToolRegistry,
    pub authority: AgentToolAuthority,
    pub setup: Option<AgentSetupRevision>,
    pub envelope: AgentAuthorityEnvelope,
    pub workflow_store: WorkflowStore,
    pub fleet_store: FleetStore,
    pub wf_clock: SharedAtomicWorkflowClock,
    pub tools: RecordingToolExecutor,
    /// The executor the pipeline calls, when a test wants it to be something
    /// other than the recording one — see
    /// [`AuthorityFixture::with_tool_executor`].
    pub tool_executor: Option<Arc<dyn AgentDispatchToolExecutor>>,
    /// The executor the pipeline hands delegation sends to, when a test wires
    /// one — see [`AuthorityFixture::with_a2a_send_executor`].
    pub a2a_send_executor: Option<Arc<dyn AgentA2aSendExecutor>>,
    pub probe: KillSwitchProbe,
    pub credentials: Option<Arc<ScriptedCredentialResolver>>,
    /// The adapter the pipeline asks, when a test wants it to be something
    /// other than [`Self::adapter`] — see [`AuthorityFixture::with_model_adapter`].
    pub model_adapter: Option<Arc<dyn AgentModelAdapter>>,
    pub expire_grants: bool,
    pub fixed_refusal: Option<AgentAuthorityRefusal>,
    /// Decides every model answer in the authority's place, when a test sets
    /// it — see [`AuthorityFixture::with_answer_review`].
    pub answer_review: Option<AnswerReview>,
    /// The segment sink the dispatch pipeline's *own* segments go to — the
    /// authorize and attempt segments — when a test wires one; see
    /// [`AuthorityFixture::with_dispatch_segments`].
    pub dispatch_segments: Option<Arc<dyn rakka_agent::AgentSegmentSink>>,
    /// The reconciler the pipeline asks about an ambiguous attempt, when a
    /// test wires one — see [`AuthorityFixture::with_reconciler`].
    pub reconciler: Option<Arc<dyn rakka_agent::AgentEffectReconciler>>,
    /// The executor the pipeline hands scheduled compensations to, when a
    /// test wires one — see [`AuthorityFixture::with_compensation_executor`].
    pub compensation_executor: Option<Arc<dyn rakka_agent::AgentCompensationExecutor>>,
    /// The executor the pipeline hands workflow starts to, when a test wires
    /// one — see [`AuthorityFixture::with_workflow_start_executor`].
    pub workflow_start_executor: Option<Arc<dyn rakka_agent::AgentWorkflowStartExecutor>>,
    /// The executor the pipeline hands workflow cancels to, when a test wires
    /// one — see [`AuthorityFixture::with_workflow_cancel_executor`].
    pub workflow_cancel_executor: Option<Arc<dyn rakka_agent::AgentWorkflowCancelExecutor>>,
}

impl AuthorityFixture {
    /// A fixture whose commit-time policies are the given authority's own
    /// projection ([`AgentToolAuthority::effect_policies`]), so the intents
    /// the run commits carry the guardrail-revision pin the dispatch gate
    /// validates.
    pub fn new(
        adapter: DeterministicModelAdapter,
        authority: AgentToolAuthority,
        model_spec: Option<AgentEffectSpec>,
    ) -> Self {
        let registry = authority.registry().clone();
        let mut policies = authority
            .effect_policies()
            .expect("the authority projects valid policies");
        if let Some(spec) = model_spec {
            policies = policies
                .with_model_spec(spec)
                .expect("the model spec is valid");
        }
        let counter = Arc::new(AtomicU64::new(1));
        let wf_clock = SharedAtomicWorkflowClock::new(counter.clone());
        let workflow_store = WorkflowStore::new();
        let fleet_store = FleetStore::new();
        let sink = WorkflowAgentRunEffectSink::new(workflow_store.clone(), wf_clock.clone());
        let fx = Fixture::with_sink(
            ScriptedDispatcher::with_adapter(adapter.clone()),
            sink,
            policies,
            counter,
        );
        let envelope = envelope_for_registry(&registry);
        Self {
            fx,
            adapter,
            registry,
            authority,
            setup: None,
            envelope,
            workflow_store,
            fleet_store,
            wf_clock,
            tools: RecordingToolExecutor::new(),
            tool_executor: None,
            a2a_send_executor: None,
            probe: KillSwitchProbe::new(),
            credentials: None,
            model_adapter: None,
            expire_grants: false,
            fixed_refusal: None,
            answer_review: None,
            dispatch_segments: None,
            reconciler: None,
            compensation_executor: None,
            workflow_start_executor: None,
            workflow_cancel_executor: None,
        }
    }

    /// A fixture over the plain authority of one registry.
    pub fn over(
        adapter: DeterministicModelAdapter,
        registry: AgentToolRegistry,
        model_spec: Option<AgentEffectSpec>,
    ) -> Self {
        Self::new(adapter, AgentToolAuthority::new(registry), model_spec)
    }

    /// Replaces the dispatch-gate authority *without* recomputing the
    /// commit-time policies — the deliberate commit/dispatch drift the
    /// guardrail-revision pin must catch.
    pub fn with_gate_authority(mut self, authority: AgentToolAuthority) -> Self {
        self.authority = authority;
        self
    }

    /// Puts an executor other than the recording one in the pipeline's tool
    /// slot, for the proofs whose subject is what the *executor* does with a
    /// call — a router composing several, say. It replaces the executor for
    /// every worker this fixture builds, [`Self::worker`] included.
    pub fn with_tool_executor(mut self, executor: Arc<dyn AgentDispatchToolExecutor>) -> Self {
        self.tool_executor = Some(executor);
        self
    }

    /// Puts an A2A send executor in the pipeline's delegation-send slot, for
    /// the proofs whose subject is what the *production* dispatcher does with
    /// a send's finding. It is wired into every worker this fixture builds.
    pub fn with_a2a_send_executor(mut self, executor: Arc<dyn AgentA2aSendExecutor>) -> Self {
        self.a2a_send_executor = Some(executor);
        self
    }

    /// Registers deployment tool bindings after the fixture was built: into
    /// its registry, into the authority behind the dispatch gate, into the
    /// commit-time effect policies, and into the envelope the agent is
    /// instantiated under — the four places a tool must appear to be
    /// dispatchable through the real pipeline.
    ///
    /// Call it before [`Self::start`], which is what instantiates the agent
    /// under that envelope. It widens rather than replaces, so it composes
    /// with a fixture whose authority already carries a guardrail chain and
    /// with an envelope a test narrowed by hand.
    pub fn with_registered_bindings(mut self, bindings: Vec<AgentToolBinding>) -> Self {
        for binding in bindings {
            let tool = binding.descriptor().tool.clone();
            let declaration = binding.declaration().clone();
            let spec = binding
                .effect_spec()
                .expect("the binding should project a valid effect spec");
            self.registry = self
                .registry
                .register(binding)
                .expect("the binding should register");
            self.fx.policies = self
                .fx
                .policies
                .clone()
                .with_tool_spec(tool.clone(), spec)
                .expect("the tool spec should be valid");
            if let Some(credential) = &declaration.credential_binding {
                self.envelope.credential_bindings.insert(credential.clone());
            }
            self.envelope.tools.insert(tool, declaration);
        }
        self.authority = self.authority.with_registry(self.registry.clone());
        self
    }

    /// Wires a dispatch-time credential resolver, so an intent that carries a
    /// credential binding can reach its target at all. Without one the
    /// pipeline refuses `credential-resolver-missing` once the grant is
    /// checked and the attempt's `Started` is written, which is correct but
    /// hides every later gate.
    pub fn with_credential_resolver(mut self, token: &str) -> Self {
        self.credentials = Some(Arc::new(ScriptedCredentialResolver::new(token)));
        self
    }

    /// Puts a different model adapter in front of the pipeline's model calls,
    /// for the proofs whose subject is the adapter the *dispatcher* asks — its
    /// declared retry policy is the ceiling on every model intent — rather
    /// than the adapter that answers. A router wrapping [`Self::adapter`] is
    /// the case this exists for: the fixture's own assertions on calls and
    /// requests keep working, because the turn still comes from that adapter.
    pub fn with_model_adapter(mut self, model: Arc<dyn AgentModelAdapter>) -> Self {
        self.model_adapter = Some(model);
        self
    }

    /// Wires a credential resolver that always fails.
    ///
    /// The failure path — not the happy path — is where an application-supplied
    /// string reaches a durable record, so a sweep that only ever resolves
    /// successfully cannot see the surface it exists to check.
    pub fn with_failing_credential_resolver(mut self, code: &str, message: &str) -> Self {
        self.credentials = Some(Arc::new(ScriptedCredentialResolver::failing(code, message)));
        self
    }

    /// Wires a credential resolver that refuses every binding definitively,
    /// as one whose binding was revoked does.
    pub fn with_definitively_failing_credential_resolver(
        mut self,
        code: &str,
        message: &str,
    ) -> Self {
        self.credentials = Some(Arc::new(ScriptedCredentialResolver::failing_definitively(
            code, message,
        )));
        self
    }

    /// Refuses every intent with the given refusal, so a test can choose the
    /// application-authored code and message the settlement paths persist.
    pub fn with_fixed_refusal(mut self, refusal: AgentAuthorityRefusal) -> Self {
        self.fixed_refusal = Some(refusal);
        self
    }

    /// Decides every model answer by `review`, in the authority's place.
    pub fn with_answer_review(mut self, review: AnswerReview) -> Self {
        self.answer_review = Some(review);
        self
    }

    /// Backdates every issued grant's expiry, so the dispatcher's
    /// pre-attempt revalidation refuses it.
    pub fn with_expired_grants(mut self) -> Self {
        self.expire_grants = true;
        self
    }

    /// Wires the run entity with a memory bundle, so the loop assembles real
    /// context snapshots — and, with a retrieval bundle installed, evaluates
    /// the memory-ingress boundary while it does.
    ///
    /// A test that attests a bundle to the dispatch authority must pass the
    /// *same* `AgentRunMemory` here, or it proves only that the deployment
    /// owns a matching chain somewhere.
    pub fn with_memory(mut self, memory: AgentRunMemory) -> Self {
        self.fx = self.fx.with_memory(memory);
        self
    }

    /// Wires the run entity with a bounded-segment sink.
    ///
    /// The dispatch pipeline takes its own through `pipeline().with_segments`:
    /// the two are separate wirings because they are separate processes in a
    /// real deployment, and a test that wires only one is asserting about only
    /// one.
    pub fn with_segments(mut self, sink: Arc<dyn rakka_agent::AgentSegmentSink>) -> Self {
        self.fx = self.fx.with_segments(sink);
        self
    }

    /// Wires the dispatch pipeline's own segments — the authorize and attempt
    /// segments every worker this fixture builds closes — into a sink.
    ///
    /// [`Self::with_segments`] wires the run entity and the result delivery,
    /// not the pipeline, for the reason it gives: they are separate processes
    /// in a real deployment. The attempt segment is the one that brackets the
    /// external call with a resolved credential live, so a sweep that means
    /// to cover it wires this as well.
    /// Wires the reconciler the dispatch pipeline queries for a
    /// `Reconcileable` effect whose outcome is unknown.
    pub fn with_reconciler(
        mut self,
        reconciler: Arc<dyn rakka_agent::AgentEffectReconciler>,
    ) -> Self {
        self.reconciler = Some(reconciler);
        self
    }

    /// Hands the pipeline's scheduled compensations to `executor`.
    pub fn with_compensation_executor(
        mut self,
        executor: Arc<dyn rakka_agent::AgentCompensationExecutor>,
    ) -> Self {
        self.compensation_executor = Some(executor);
        self
    }

    /// Hands the pipeline's workflow starts to `executor`.
    pub fn with_workflow_start_executor(
        mut self,
        executor: Arc<dyn rakka_agent::AgentWorkflowStartExecutor>,
    ) -> Self {
        self.workflow_start_executor = Some(executor);
        self
    }

    /// Hands the pipeline's workflow cancels to `executor`.
    pub fn with_workflow_cancel_executor(
        mut self,
        executor: Arc<dyn rakka_agent::AgentWorkflowCancelExecutor>,
    ) -> Self {
        self.workflow_cancel_executor = Some(executor);
        self
    }

    pub fn with_dispatch_segments(mut self, sink: Arc<dyn rakka_agent::AgentSegmentSink>) -> Self {
        self.dispatch_segments = Some(sink);
        self
    }

    /// Replaces the envelope the agent is instantiated under.
    pub fn with_envelope(mut self, envelope: AgentAuthorityEnvelope) -> Self {
        self.envelope = envelope;
        self
    }

    /// Enforces the given run setup at dispatch, for this fixture's run.
    pub fn with_setup(mut self, setup: AgentSetupRevision) -> Self {
        self.setup = Some(setup);
        self
    }

    /// Wires the run entity to serve workflow tools, so the loop intercepts
    /// the calls and the dispatch gate sees real `WorkflowStart` intents.
    pub fn with_workflow_tools(mut self, config: rakka_agent::AgentRunWorkflowConfig) -> Self {
        self.fx = self.fx.with_workflow_tools(config);
        self
    }

    /// Wires the run entity to serve delegation, so the loop intercepts the
    /// coordination tool and the dispatch gate sees real `A2aSend` intents.
    pub fn with_delegation(mut self, config: rakka_agent::AgentRunDelegationConfig) -> Self {
        self.fx = self.fx.with_delegation(config);
        self
    }

    /// Wires one metrics recorder through the run entity, the result
    /// delivery, and the dispatch pipeline the fixture builds, so a test reads
    /// every recording site from one handle.
    pub fn with_metrics(mut self, metrics: Arc<dyn rakka_core::MetricsRecorder>) -> Self {
        self.fx = self.fx.with_metrics(metrics);
        self
    }

    pub async fn start(&self) {
        self.fx
            .instantiate_agent_with_envelope(self.envelope.clone())
            .await;
        self.fx.create_task().await;
    }

    /// A fresh dispatch worker over the shared durable stores, named, with its
    /// own tool executor and an optional set of execution classes it serves.
    ///
    /// `pipeline()` is this with the fixture's own executor, the shared
    /// worker id, and no class restriction. A routing proof needs two workers
    /// with *separate* executors so it can name which one invoked.
    pub fn worker(
        &self,
        worker_id: &str,
        tools: RecordingToolExecutor,
        classes: Option<&[&str]>,
    ) -> Pipeline {
        let mut pipeline = self.build_pipeline(worker_id, tools);
        if let Some(classes) = classes {
            pipeline = pipeline.with_execution_classes(classes.iter().map(|class| {
                rakka_agent::AgentExecutionPolicyRef::new(*class).expect("the class ref is valid")
            }));
        }
        pipeline
    }

    /// A fresh dispatch worker over the shared durable stores.
    pub fn pipeline(&self) -> Pipeline {
        self.build_pipeline("worker-1", self.tools.clone())
    }

    fn build_pipeline(&self, worker_id: &str, tools: RecordingToolExecutor) -> Pipeline {
        let mut gate = AgentEntityAuthority::new(self.fx.agents.clone(), self.authority.clone());
        if let Some(setup) = &self.setup {
            gate = gate.with_setup_for_run(run_scope(), setup.clone());
        }
        let gate: Arc<dyn AgentDispatchAuthority> = match &self.fixed_refusal {
            Some(refusal) => Arc::new(FixedRefusalAuthority(refusal.clone())),
            None if self.expire_grants => Arc::new(ExpiredGrantAuthority(gate)),
            None if self.answer_review.is_some() => Arc::new(ReviewingAuthority(
                gate,
                self.answer_review.clone().expect("the review is set"),
            )),
            None => Arc::new(gate),
        };
        let mut delivery = InProcessRunResultDelivery::new(
            self.fx.runs.clone(),
            self.fx.effects.clone(),
            self.fx.router.clone(),
            self.fx.clock.clone(),
        )
        .with_effect_policies(self.fx.policies.clone());
        if let Some(config) = &self.fx.workflow_tools {
            delivery = delivery.with_workflow_tools(config.clone());
        }
        if let Some(config) = &self.fx.delegation {
            delivery = delivery.with_delegation(config.clone());
        }
        if let Some(memory) = &self.fx.memory {
            delivery = delivery.with_memory(memory.clone());
        }
        if let Some(segments) = &self.fx.segments {
            delivery = delivery.with_segments(segments.clone());
        }
        // The recorder too. `Fixture::with_metrics` wires thirteen entity
        // sites and this one was not among them, so a suite driving
        // `pipeline()` with metrics enabled saw zero `rakka.agent.turn.
        // duration`, `.model.tokens`, `.effect.outcomes` and
        // `.effect.outstanding.duration` — the delivery is their only
        // recording site — while the sharded entity beside it looked healthy.
        if let Some(metrics) = &self.fx.metrics {
            delivery = delivery.with_metrics(metrics.clone());
        }
        // And the decision sink, for the same reason a field over: the
        // delivered model result *is* the deciding transition of a model turn,
        // so `run_at` wiring the sink while this driver did not left every
        // pipeline-driven turn with no 17.7 record and no
        // `rakka.agent.decisions` count.
        if let Some(decisions) = &self.fx.decisions {
            delivery = delivery.with_decision_events(decisions.clone());
        }
        delivery = delivery.with_decision_event_vocabulary(self.fx.decision_vocabulary);
        let mut pipeline = AgentRunEffectDispatcher::new(
            AgentDispatcherWorkerId::new(worker_id),
            self.workflow_store.clone(),
            self.fleet_store.clone(),
            self.fx.runs.clone(),
            self.wf_clock.clone(),
            self.model_adapter
                .clone()
                .unwrap_or_else(|| Arc::new(self.adapter.clone())),
            self.tool_executor
                .clone()
                .unwrap_or_else(|| Arc::new(tools) as Arc<dyn AgentDispatchToolExecutor>),
            gate,
            Arc::new(delivery),
        )
        .with_fleet_settings(AgentDispatcherFleetSettings::new(16, LEASE_MS))
        .with_probe(Arc::new(self.probe.clone()));
        if let Some(credentials) = &self.credentials {
            pipeline = pipeline.with_credential_resolver(credentials.clone());
        }
        if let Some(executor) = &self.a2a_send_executor {
            pipeline = pipeline.with_a2a_send_executor(executor.clone());
        }
        if let Some(segments) = &self.dispatch_segments {
            pipeline = pipeline.with_segments(segments.clone());
        }
        if let Some(metrics) = &self.fx.metrics {
            pipeline = pipeline.with_metrics(metrics.clone());
        }
        if let Some(reconciler) = &self.reconciler {
            pipeline = pipeline.with_reconciler(reconciler.clone());
        }
        if let Some(executor) = &self.compensation_executor {
            pipeline = pipeline.with_compensation_executor(executor.clone());
        }
        if let Some(executor) = &self.workflow_start_executor {
            pipeline = pipeline.with_workflow_start_executor(executor.clone());
        }
        if let Some(executor) = &self.workflow_cancel_executor {
            pipeline = pipeline.with_workflow_cancel_executor(executor.clone());
        }
        pipeline
    }

    /// Every durable surface this fixture owns, as `(label, serialized json)`.
    ///
    /// The list is the sweep's whole reach, so it lives here rather than in
    /// any one test: a store added to the fixture is scanned by every test
    /// that scans, instead of by whichever ones remembered to.
    ///
    /// It deliberately includes the two workflow-substrate records — the run's
    /// inbox/outbox `WorkflowState` and the dispatcher fleet index — which
    /// carry no `AgentRecordKind` and are therefore invisible to a sweep that
    /// enumerates the agent record catalogue alone. They are also exactly
    /// where a failed dispatch attempt's detail is persisted.
    pub async fn durable_surfaces(&self) -> Vec<(&'static str, String)> {
        async fn dump<S>(
            store: &CrashingStateStore<S>,
            id: &rakka_persistence::PersistenceId,
        ) -> String
        where
            S: rakka_persistence::DurableState + serde::Serialize,
        {
            use rakka_persistence::DurableStateStore;
            let record = store.load(id).await.expect("the store loads");
            match record {
                Some(record) => {
                    serde_json::to_string(&record.state).expect("the record serializes")
                }
                None => String::new(),
            }
        }

        let run = run_scope();
        let task = task_scope();
        let agent = agent_scope();
        let workflow_id = workflow_persistence_id(&run);
        let fleet_id = rakka_persistence::PersistenceId::new(
            rakka_agent_workflow::agent_dispatcher_fleet_persistence_id()
                .as_str()
                .to_string(),
        );
        vec![
            (
                "agents",
                dump(&self.fx.agents, &agent.persistence_id()).await,
            ),
            ("tasks", dump(&self.fx.tasks, &task.persistence_id()).await),
            ("runs", dump(&self.fx.runs, &run.persistence_id()).await),
            ("workflow", dump(&self.workflow_store, &workflow_id).await),
            ("fleet", dump(&self.fleet_store, &fleet_id).await),
            ("task-history", self.task_history_dump(&task).await),
        ]
    }

    /// The task history log, paged whole and serialized.
    async fn task_history_dump(&self, scope: &AgentTaskScope) -> String {
        use rakka_agent::AgentTaskHistoryStore;
        let mut cursor = rakka_agent::AgentTaskHistoryCursor::start();
        let mut entries = Vec::new();
        // Bounded: a fixture's log is short, and a runaway page loop would
        // hang the sweep rather than fail it.
        for _page in 0..64 {
            let Ok(page) = self.fx.history.read(scope, cursor).await else {
                break;
            };
            entries.extend(page.entries);
            match page.next {
                Some(next) => cursor = next,
                None => break,
            }
        }
        serde_json::to_string(&entries).expect("the history entries serialize")
    }

    /// Every telemetry surface this fixture can render, as
    /// `(label, rendered)`.
    ///
    /// Rendered, not serialized: a metric observation set has no wire form,
    /// and what matters for a content sweep is the text a reader would see.
    /// Rendered, not serialized: a metric observation set has no wire form,
    /// and what matters for a content sweep is the text a reader would see.
    /// The recorder arrives as an argument because the fixture holds only an
    /// `Arc<dyn MetricsRecorder>`, which cannot be rendered — the caller owns
    /// the concrete handle it installed.
    pub fn telemetry_surfaces(
        &self,
        metrics: &rakka_core::InMemoryMetricsRecorder,
    ) -> Vec<(&'static str, String)> {
        vec![(
            "metrics",
            format!("{:?}", metrics.snapshot().observations()),
        )]
    }

    /// Advances the shared clock past the fleet lease.
    pub fn expire_lease(&self) {
        self.wf_clock.advance(LEASE_MS + 1);
    }

    /// Deletes the run's whole workflow record: its inbox and every outbox row.
    pub async fn lose_the_workflow_record(&self) {
        use rakka_persistence::DurableStateStore;
        let id = workflow_persistence_id(&run_scope());
        let record = self
            .workflow_store
            .load(&id)
            .await
            .expect("the workflow store loads")
            .expect("the run has a workflow record");
        self.workflow_store
            .delete(&id, record.revision)
            .await
            .expect("the workflow record is deleted");
    }

    /// The durable status of the effect at one slot of the run's loop state.
    pub async fn effect_status(&self, slot: usize) -> Option<AgentRunEffectStatus> {
        self.effect_at(slot).await.map(|effect| effect.status)
    }

    /// The run's effect record at one slot of its loop state, read from
    /// durable state: status, stable failure code, and the derived identity —
    /// the idempotency key an external call carries and the dispatch ticket
    /// its outbox row is keyed by.
    pub async fn effect_at(&self, slot: usize) -> Option<AgentRunEffect> {
        let state = rakka_agent::load_agent_run_state(
            &self.fx.runs,
            &run_scope(),
            &rakka_agent::AgentSchemaPolicy::default(),
        )
        .await
        .expect("the run state loads")?;
        state
            .loop_state()?
            .effects()
            .iter()
            .find(|effect| effect.slot == slot)
            .cloned()
    }

    /// The durable outbox row one effect generation's dispatch ticket wrote to
    /// the run's workflow substrate — where a failed attempt's attempt count
    /// and bounded `code: detail` line are persisted.
    pub async fn outbox_row(
        &self,
        effect: &AgentRunEffect,
    ) -> Option<rakka_agent_workflow::substrate::OutboxEntry> {
        use rakka_persistence::DurableStateStore;
        let record = self
            .workflow_store
            .load(&workflow_persistence_id(&run_scope()))
            .await
            .expect("the workflow store loads")?;
        record
            .state
            .outbox_entry(&rakka_agent_workflow::substrate::OutboxMessageId::new(
                effect.dispatch_ticket_id().as_str(),
            ))
            .cloned()
    }

    /// Drives the run until its tool ticket is flushed and ready to claim.
    pub async fn pump_until_tool_ticket(&self) {
        for _round in 0..8 {
            self.settle().await;
            let ready = self.effect_status(1).await == Some(AgentRunEffectStatus::Ready);
            if ready {
                // Flush the ticket to the outbox once more (idempotent), so
                // the pipeline can register it.
                self.settle().await;
                return;
            }
            let _pass = self
                .pipeline()
                .pump_run(&run_scope())
                .await
                .expect("the pass runs");
        }
        panic!("the tool ticket never became ready");
    }

    /// Settles the entities from durable state: the task drives its owed
    /// exchanges, the run cranks its loop and flushes its tickets.
    pub async fn settle(&self) {
        let now = self.fx.now();
        let mut task = self.fx.task_store_at(task_scope());
        task.recover(now).await.expect("the task recovers");
        task.settle_side_effects(&self.fx.router, now)
            .await
            .expect("the task settles");

        let now = self.fx.now();
        let mut run = self.fx.run();
        run.recover(now).await.expect("the run recovers");
        run.settle_side_effects(&self.fx.router, now)
            .await
            .expect("the run settles");
    }

    /// One settle-and-dispatch round.
    pub async fn one_pass(&self) -> AgentDispatchPass {
        self.settle().await;
        self.pipeline()
            .pump_run(&run_scope())
            .await
            .expect("the dispatch pass runs")
    }

    /// Drives entities and the dispatch pipeline until the run is terminal or
    /// nothing moves. Each round uses a fresh worker.
    pub async fn pump(&self) {
        for _round in 0..16 {
            let pass = self.one_pass().await;
            let snapshot = self.fx.run_snapshot().await;
            let terminal = snapshot
                .as_ref()
                .is_some_and(|run| run.status.is_terminal());
            if terminal {
                self.settle().await;
                return;
            }
            if pass.registered == 0
                && pass.claimed == 0
                && pass.delivered == 0
                && pass.cancelled == 0
            {
                return;
            }
        }
        panic!("the dispatch pump did not quiesce");
    }

    /// The failure code of the run's one workflow-invocation cell, read from
    /// durable state. A definitively failed workflow start is a fan-in
    /// disposition the coordinator survives, so the cell — not the run's
    /// terminal reason — is where its refusal code lands.
    pub async fn workflow_cell_failure_code(&self) -> Option<String> {
        let state = rakka_agent::load_agent_run_state(
            &self.fx.runs,
            &run_scope(),
            &rakka_agent::AgentSchemaPolicy::default(),
        )
        .await
        .expect("the run state loads")?;
        let loop_state = state.loop_state()?;
        let cell = loop_state.workflow_invocations().values().next()?;
        match &cell.status {
            rakka_agent::AgentWorkflowInvocationStatus::Failed { code } => Some(code.clone()),
            _ => None,
        }
    }

    /// The stable code of the effect failure that stopped the run.
    pub async fn terminal_failure_code(&self) -> String {
        let run = self.fx.run_snapshot().await.expect("the run exists");
        assert_eq!(
            run.status,
            AgentRunStatus::Failed,
            "the run should have stopped on the refused effect"
        );
        match run.terminal_reason {
            Some(AgentRunTerminalReason::EffectFailed { code, .. }) => code,
            other => panic!("expected an effect failure, found {other:?}"),
        }
    }

    /// Which decision failed the effect that stopped the run, when the
    /// record names one.
    pub async fn terminal_failure_reason(&self) -> Option<rakka_agent::AgentFailureReason> {
        let run = self.fx.run_snapshot().await.expect("the run exists");
        match run.terminal_reason {
            Some(AgentRunTerminalReason::EffectFailed { reason, .. }) => reason,
            other => panic!("expected an effect failure, found {other:?}"),
        }
    }

    /// How many attempts the effect that stopped the run made, and how many
    /// it was allowed, as its terminal reason records them.
    pub async fn terminal_failure_attempts(&self) -> (Option<u32>, Option<u32>) {
        let run = self.fx.run_snapshot().await.expect("the run exists");
        match run.terminal_reason {
            Some(AgentRunTerminalReason::EffectFailed {
                attempts,
                max_attempts,
                ..
            }) => (attempts, max_attempts),
            other => panic!("expected an effect failure, found {other:?}"),
        }
    }

    /// Applies a settings update to the agent entity — an immediate-safety
    /// change once it carries a revocation.
    pub async fn apply_settings(&self, discriminator: &str, changes: Vec<AgentSettingsChange>) {
        let mut agent = AgentEntityStore::new(agent_scope(), self.fx.agents.clone());
        agent.recover().await.expect("the agent recovers");
        let expected_revision = agent
            .state()
            .expect("the state reads")
            .expect("the agent exists")
            .settings()
            .revision();
        agent
            .apply(AgentEntityCommand::UpdateSettings {
                operation_id: AgentOperationId::for_agent(
                    AgentOperationKind::SettingsUpdate,
                    &agent_scope(),
                    discriminator,
                )
                .expect("operation id should be derivable"),
                expected_revision,
                changes,
                provenance: Box::new(provenance(90)),
            })
            .await
            .expect("the settings update applies");
    }

    /// Suspends or resumes the agent through its lifecycle protocol.
    pub async fn set_suspended(&self, suspended: bool, discriminator: &str) {
        self.fx.set_suspended(suspended, discriminator).await;
    }
}

impl AuthorityFixture {
    /// [`Self::settle`], but surfacing the first error instead of panicking —
    /// what a sweep needs, because an armed crash point kills the run's owner
    /// mid-settle and the injected loss is the point, not a failure.
    pub async fn try_settle(&self) -> Result<(), String> {
        let now = self.fx.now();
        let mut task = self.fx.task_store_at(task_scope());
        task.recover(now)
            .await
            .map_err(|error| error.code().to_string())?;
        task.settle_side_effects(&self.fx.router, now)
            .await
            .map_err(|error| error.code().to_string())?;

        let now = self.fx.now();
        let mut run = self.fx.run();
        run.recover(now)
            .await
            .map_err(|error| error.code().to_string())?;
        run.settle_side_effects(&self.fx.router, now)
            .await
            .map_err(|error| error.code().to_string())?;
        Ok(())
    }

    /// [`Self::pump`], but surfacing the first error instead of panicking,
    /// under the same sweep contract as [`Self::try_settle`].
    pub async fn try_pump(&self) -> Result<(), String> {
        for _round in 0..16 {
            self.try_settle().await?;
            let pass = self
                .pipeline()
                .pump_run(&run_scope())
                .await
                .map_err(|error| error.code().to_string())?;
            let terminal = {
                let mut run = self.fx.run();
                run.recover(self.fx.now())
                    .await
                    .map_err(|error| error.code().to_string())?;
                run.snapshot()
                    .map_err(|error| error.code().to_string())?
                    .is_some_and(|snapshot| snapshot.status.is_terminal())
            };
            if terminal {
                self.try_settle().await?;
                return Ok(());
            }
            if pass.registered == 0
                && pass.claimed == 0
                && pass.delivered == 0
                && pass.cancelled == 0
            {
                return Ok(());
            }
        }
        Err("the dispatch pump did not quiesce".to_string())
    }
}

/// One stored artifact: what the reference says, and the bytes behind it.
type StoredArtifact = (rakka_agent_workflow::ArtifactRef, Vec<u8>);

/// An in-memory artifact store whose state every clone shares, so a proof can
/// read back what an executor wrote through its own handle.
///
/// The same shape as `rakka-agent-mcp`'s `tests/support/mod.rs` store, and here
/// for the same two reasons: `rakka-agent-workflow`'s `FakeArtifactStore`
/// copies its map on `Clone`, so a clone held by the test cannot see a write
/// made through the executor's handle; and it lives behind that crate's own
/// `testkit` feature, which this crate's tests do not enable. The writer's
/// checksum is passed through and never invented, so a reference that
/// validates is one whose checksum the writer stamped itself.
#[derive(Debug, Clone, Default)]
pub struct SharedArtifactStore {
    artifacts: Arc<tokio::sync::Mutex<std::collections::BTreeMap<String, StoredArtifact>>>,
}

impl SharedArtifactStore {
    /// How many artifacts have been written.
    pub async fn len(&self) -> usize {
        self.artifacts.lock().await.len()
    }

    /// Whether nothing has been written.
    pub async fn is_empty(&self) -> bool {
        self.artifacts.lock().await.is_empty()
    }

    /// One artifact's stored bytes, by artifact id.
    pub async fn bytes(&self, artifact_id: &str) -> Option<Vec<u8>> {
        self.artifacts
            .lock()
            .await
            .get(artifact_id)
            .map(|(_, bytes)| bytes.clone())
    }
}

impl rakka_agent_workflow::AgentArtifactStore for SharedArtifactStore {
    fn put_artifact<'a>(
        &'a mut self,
        request: rakka_agent_workflow::AgentArtifactWriteRequest,
    ) -> rakka_agent_workflow::AgentArtifactStoreFuture<'a, rakka_agent_workflow::ArtifactRef> {
        let artifacts = Arc::clone(&self.artifacts);
        Box::pin(async move {
            let mut held = artifacts.lock().await;
            let artifact_id = request
                .artifact_id
                .unwrap_or_else(|| format!("artifact-{}", held.len() + 1));
            let byte_len = u64::try_from(request.bytes.len()).unwrap_or(u64::MAX);
            let reference = rakka_agent_workflow::ArtifactRef {
                artifact_id: artifact_id.clone(),
                kind: request.kind,
                uri: format!("memory://agent-fixture/{artifact_id}"),
                checksum: request.checksum,
                content_type: request.content_type,
                byte_len: Some(byte_len),
                retention_class: request.retention_class,
                encryption: request.encryption,
                redaction: request.redaction,
                created_at: request.created_at,
                metadata: request.metadata,
            };
            held.insert(artifact_id, (reference.clone(), request.bytes));
            Ok(reference)
        })
    }

    fn get_artifact<'a>(
        &'a self,
        reference: &'a rakka_agent_workflow::ArtifactRef,
    ) -> rakka_agent_workflow::AgentArtifactStoreFuture<'a, rakka_agent_workflow::AgentArtifactRead>
    {
        let artifacts = Arc::clone(&self.artifacts);
        let artifact_id = reference.artifact_id.clone();
        Box::pin(async move {
            let held = artifacts.lock().await;
            held.get(&artifact_id)
                .map(
                    |(reference, bytes)| rakka_agent_workflow::AgentArtifactRead {
                        reference: reference.clone(),
                        bytes: bytes.clone(),
                    },
                )
                .ok_or(rakka_agent_workflow::AgentArtifactError::ArtifactNotFound { artifact_id })
        })
    }
}

/// A compensation executor that records every reference it is handed and
/// answers each with a small inline receipt, or, built with
/// [`RecordingCompensations::failing`], fails each one definitively.
#[derive(Clone, Default)]
pub struct RecordingCompensations {
    seen: Arc<std::sync::Mutex<Vec<String>>>,
    failure: Option<&'static str>,
}

impl RecordingCompensations {
    /// An executor that records every reference it is handed, then fails it
    /// definitively under `code`, as a target that refuses the undo does.
    pub fn failing(code: &'static str) -> Self {
        Self {
            failure: Some(code),
            ..Self::default()
        }
    }

    /// Every compensation reference executed, in order.
    pub fn seen(&self) -> Vec<String> {
        self.seen
            .lock()
            .expect("the compensation log should not be poisoned")
            .clone()
    }
}

impl rakka_agent::AgentCompensationExecutor for RecordingCompensations {
    fn execute<'a>(
        &'a self,
        _scope: &'a AgentRunScope,
        _intent: &'a AgentRunEffect,
        compensation: &'a rakka_agent::AgentCompensationRef,
        _credential: Option<&'a rakka_agent_workflow::AgentEphemeralCredential>,
    ) -> rakka_agent::AgentDispatchFuture<'a, AgentTaskContent> {
        self.seen
            .lock()
            .expect("the compensation log should not be poisoned")
            .push(compensation.as_str().to_string());
        let failure = self.failure;
        Box::pin(async move {
            if let Some(code) = failure {
                return Err(rakka_agent::AgentDispatchError::definitive(
                    code,
                    "the compensation's target refused the undo",
                ));
            }
            Ok(
                AgentTaskContent::inline(serde_json::json!({ "compensated": true }))
                    .expect("the receipt is inline-bounded"),
            )
        })
    }
}

/// Rewrites one durable entity record as if its operation window had moved
/// past every id it holds — exactly the state 64 later operations leave — and,
/// when `forget_ledger` is set, as if it had been written before the decision
/// ledger existed (which is also what a decision evicted from the ledger
/// leaves for its id). The same record surgery `rakka-a2a`'s collaboration
/// surface uses to age a task's window, rather than 64 scripted operations.
pub async fn forget_operations<S, Store>(
    store: &Store,
    id: &rakka_persistence::PersistenceId,
    forget_ledger: bool,
) where
    S: serde::Serialize + serde::de::DeserializeOwned + rakka_persistence::DurableState,
    Store: rakka_persistence::DurableStateStore<S>,
{
    let record = store
        .load(id)
        .await
        .expect("the store loads")
        .expect("the record exists");
    let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
    let fields = encoded
        .as_object_mut()
        .expect("an entity state encodes as an object");
    assert!(
        fields.contains_key("applied_operations"),
        "the state has an operation log to forget"
    );
    fields.insert("applied_operations".to_string(), serde_json::json!([]));
    if forget_ledger {
        fields.remove("decision_ledger");
    }
    let state: S = serde_json::from_value(encoded).expect("the rewritten state decodes");
    store
        .compare_and_set(id, record.revision, state)
        .await
        .expect("the rewrite lands");
}

/// The ten decision kinds the pinned `bc0c224` binary decodes — a test-local
/// enum, so a kind added since is a decode failure here exactly as it is there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Bc0c224DecisionKind {
    Continue,
    CallTools,
    SubmitResult,
    Wait,
    Complete,
    Fail,
    RequestApproval,
    RequestAuthorization,
    Reconcile,
    Evaluate,
}

/// The decision event as `bc0c224` (commit `47f31ec`) declares it, fields in
/// its order: no `deny_unknown_fields`, so the fields added since are dropped
/// on decode, and a re-encode writes what a replica at that pin re-flushes.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Bc0c224DecisionEvent {
    pub schema_version: u32,
    pub scope: AgentRunScope,
    pub task: Option<AgentTaskId>,
    pub goal: Option<AgentGoalId>,
    pub operation_id: AgentOperationId,
    pub sequence: u64,
    pub turn: u64,
    pub phase: rakka_agent::AgentLoopPhase,
    pub kind: Bc0c224DecisionKind,
    pub source: rakka_agent::AgentDecisionSource,
    pub selected_tools: Vec<rakka_agent::AgentToolId>,
    pub definition_revision: AgentRevisionNumber,
    pub settings_revision: AgentRevisionNumber,
    pub context_snapshot: Option<rakka_agent::AgentContextSnapshotRef>,
    pub safety_class: Option<rakka_agent::AgentEffectSafetyClass>,
    pub reason_code: Option<String>,
    pub causation_id: AgentCausationId,
    pub correlation_id: AgentCorrelationId,
    pub telemetry: rakka_agent_workflow::AgentTelemetryContext,
    pub occurred_at: AgentTimestampMillis,
}

/// Asserts a `bc0c224` binary reads every event at schema version 1 and
/// writes it back unchanged. A replica at that pin re-persists the events a
/// run still owes and flushes them again, and a sink that checks content
/// answers a resend that differs from what it holds as a conflict. So an
/// event must carry none of the fields added since, and its re-encode must
/// be the same bytes.
pub fn assert_bc0c224_round_trips(events: &[rakka_agent::AgentDecisionEvent]) {
    for event in events {
        assert!(
            event.checkpoint.is_none()
                && event.effect.is_none()
                && event.outcome.is_none()
                && event.run_status.is_none(),
            "a version-1 event carries none of the version-2 fields: {event:?}"
        );
        let encoded = serde_json::to_string(event).expect("the event encodes");
        let decoded: Bc0c224DecisionEvent = serde_json::from_str(&encoded)
            .unwrap_or_else(|error| panic!("a bc0c224 reader must decode {event:?}: {error}"));
        assert_eq!(decoded.schema_version, 1);
        assert_eq!(decoded.sequence, event.sequence);
        let written_back = serde_json::to_string(&decoded).expect("the mirror encodes");
        assert_eq!(
            written_back, encoded,
            "a bc0c224 binary writes the event back unchanged"
        );
    }
}

/// A decision-event sink that delegates to an in-memory sink and counts the
/// `Duplicate` answers it gave: a duplicate is how a re-derived event identity
/// shows itself, and the hole it leaves in the run's sequence is what a replay
/// reader is refused at.
pub struct CountingDecisionSink {
    inner: rakka_agent::InMemoryAgentDecisionEventSink,
    duplicates: AtomicU64,
}

impl CountingDecisionSink {
    /// A fresh sink that has answered no duplicates.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: rakka_agent::InMemoryAgentDecisionEventSink::new(),
            duplicates: AtomicU64::new(0),
        })
    }

    /// Every retained event for `scope`, in sequence order.
    pub fn events(&self, scope: &AgentRunScope) -> Vec<rakka_agent::AgentDecisionEvent> {
        self.inner.events(scope)
    }

    /// How many appends the sink answered `Duplicate`.
    pub fn duplicates(&self) -> usize {
        usize::try_from(self.duplicates.load(Ordering::SeqCst)).expect("the count fits")
    }
}

impl rakka_agent::AgentDecisionEventSink for CountingDecisionSink {
    fn backend_name(&self) -> &'static str {
        self.inner.backend_name()
    }

    fn append<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        event: &'a rakka_agent::AgentDecisionEvent,
    ) -> rakka_agent::AgentObservabilityFuture<'a, rakka_agent::AgentDecisionWriteStatus> {
        Box::pin(async move {
            let status = self.inner.append(scope, event).await?;
            if status == rakka_agent::AgentDecisionWriteStatus::Duplicate {
                self.duplicates.fetch_add(1, Ordering::SeqCst);
            }
            Ok(status)
        })
    }

    fn read<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        after: u64,
        limit: usize,
    ) -> rakka_agent::AgentObservabilityFuture<'a, rakka_agent::AgentDecisionEventPage> {
        self.inner.read(scope, after, limit)
    }
}

/// Asserts the run's decision stream has no hole: the sequences are exactly
/// `1..=n` and the sink never answered `Duplicate`.
pub fn assert_decision_stream_whole(sink: &CountingDecisionSink, scope: &AgentRunScope) {
    let sequences: Vec<u64> = sink.events(scope).iter().map(|e| e.sequence).collect();
    let expected: Vec<u64> = (1..=sequences.len() as u64).collect();
    assert_eq!(sequences, expected, "the decision sequences must be 1..=n");
    assert_eq!(sink.duplicates(), 0, "no append may answer Duplicate");
}

/// Asserts the gate invariant of issue #126: every gated effect held outside
/// the turn (a memory promotion or a claim append) that is `Pending` and holds
/// no grant for its generation has a waiting approval or authorization
/// checkpoint bound to that exact generation. Such an effect is not
/// dispatchable, so without its gate it would wait forever on a decision no
/// one can make. Shared by the promotion and claim-append tests.
pub async fn assert_gate_invariant<A: AgentModelAdapter, S: AgentRunEffectSink>(
    fx: &Fixture<A, S>,
) {
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("recover");
    let state = run.state().expect("state");
    let Some(loop_state) = state.loop_state() else {
        return;
    };
    for effect in loop_state.effects() {
        let owed = effect.kind().outside_the_turn()
            && effect.status == AgentRunEffectStatus::Pending
            && (effect.checkpoint_required || effect.authorization_required)
            && loop_state.grant_for(effect).is_none();
        if !owed {
            continue;
        }
        let gated = loop_state.open_checkpoints().iter().any(|checkpoint| {
            checkpoint.status.is_waiting()
                && checkpoint.kind
                    != rakka_agent::AgentCheckpointKind::IndeterminateEffectReconciliation
                && checkpoint.bound_effect.effect_id == effect.effect_id
                && checkpoint.bound_effect.generation == effect.generation
        });
        assert!(
            gated,
            "the gated {} effect {:?} is `Pending` and ungranted at generation {:?} with no \
             waiting gate",
            effect.kind(),
            effect.effect_id,
            effect.generation
        );
    }
}

/// An assignment for the generation-1 run's address under `generation`, as a
/// sender other than the task builds it (issue #224). The task never sends
/// one for another generation, since a run's id names its generation; a test
/// builds it to reach the run's refusal. It carries no trace context: a test
/// adds one with `with_telemetry`.
pub fn assignment_envelope(
    fixture: &Fixture,
    generation: rakka_agent::AgentAssignmentGeneration,
) -> AgentExchangeEnvelope {
    let assignment = rakka_agent::AgentRunAssignment {
        task: task_scope(),
        run: run_scope(),
        generation,
        definition: task_definition(),
        input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the content is inline-bounded"),
        goal: None,
        budget: rakka_agent::AgentBudgetGrant::unbounded(),
        agent_definition_revision: AgentRevisionNumber::new(1),
        agent_settings_revision: AgentRevisionNumber::new(1),
        delegation: None,
        assigned_at: fixture.now(),
    };
    let payload =
        AgentExchangePayload::encode(rakka_agent::AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE, &assignment)
            .expect("the assignment encodes");
    let operation_id = rakka_agent::assignment_operation_id(&task_scope(), generation)
        .expect("the operation id derives");
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::Assignment,
        AgentEntityAddress::Task(task_scope()),
        AgentEntityAddress::Run(run_scope()),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        fixture.now(),
    )
    .expect("the envelope is valid")
}

/// The run's trace context, read from the durable record by a facade of its
/// own.
pub async fn run_context(fixture: &Fixture) -> rakka_agent_workflow::AgentTelemetryContext {
    let mut run = fixture.run();
    run.recover(fixture.now()).await.expect("recover");
    run.state()
        .expect("state")
        .loop_state()
        .expect("the run exists")
        .telemetry()
        .clone()
}

/// Ages one entity's exchange journal past its window by record surgery, as
/// [`forget_operations`] does for a command log, rather than 64 other
/// exchanges: a delivery after this one is not answered from the journal, so
/// its transition runs again.
pub async fn forget_exchanges_in<S, Store>(store: &Store, id: &rakka_persistence::PersistenceId)
where
    S: serde::Serialize + serde::de::DeserializeOwned + rakka_persistence::DurableState,
    Store: rakka_persistence::DurableStateStore<S>,
{
    let record = store
        .load(id)
        .await
        .expect("the store loads")
        .expect("the record exists");
    let mut encoded = serde_json::to_value(&record.state).expect("the state encodes");
    let journal = encoded
        .get_mut("journal")
        .and_then(serde_json::Value::as_object_mut)
        .expect("the state has an exchange journal");
    assert!(
        journal.contains_key("applied"),
        "the journal has a window to forget"
    );
    journal.insert("applied".to_string(), serde_json::json!([]));
    let state: S = serde_json::from_value(encoded).expect("the rewritten state decodes");
    store
        .compare_and_set(id, record.revision, state)
        .await
        .expect("the rewrite lands");
}

/// [`forget_exchanges_in`] for the fixture run.
pub async fn forget_exchanges(fixture: &Fixture) {
    forget_exchanges_in(&fixture.runs, &run_scope().persistence_id()).await;
}

/// How many rows the fixture's team history holds for the team at `scope`.
pub async fn team_history_rows(fx: &Fixture, scope: &rakka_agent::AgentTeamScope) -> usize {
    let mut rows = 0;
    let mut cursor = Some(rakka_agent::AgentTeamHistoryCursor::start());
    while let Some(position) = cursor {
        let page = rakka_agent::AgentTeamHistoryStore::read(&fx.team_history, scope, position)
            .await
            .expect("the history reads");
        rows += page.entries.len();
        cursor = page.next;
    }
    rows
}

/// The team board world several suites share: a team, its one member, and a
/// board task, over whichever fixture the suite brings.
pub mod team_board {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    use rakka_agent::{
        AgentTeamCreation, AgentTeamEntityCommand, AgentTeamId, AgentTeamPolicy, AgentTeamScope,
    };

    pub const TEAM: &str = "support-team";
    pub const MEMBER: &str = "worker-a";

    pub fn team_scope() -> AgentTeamScope {
        AgentTeamScope::new(
            tenant(),
            AgentTeamId::new(TEAM).expect("the team id is valid"),
        )
        .expect("the team scope is valid")
    }

    pub fn member() -> AgentId {
        AgentId::new(MEMBER).expect("the member id is valid")
    }

    pub fn op(discriminator: &str) -> AgentOperationId {
        AgentOperationId::new(AgentOperationKind::TeamClaim, [TENANT, TEAM, discriminator])
            .expect("the operation id derives")
    }

    pub fn claim_command() -> AgentTeamEntityCommand {
        AgentTeamEntityCommand::Claim {
            operation_id: op("claim"),
            task: task_scope().task().clone(),
            member: member(),
            expected_epoch: 0,
        }
    }

    /// Instantiates the member and creates the team, with an empty board.
    pub async fn create_the_team(fx: &Fixture) {
        fx.instantiate_team_member_at(
            AgentScope::new(tenant(), member()).expect("the member scope is valid"),
        )
        .await;
        let mut members: BTreeMap<AgentId, BTreeSet<rakka_agent::AgentCapabilityId>> =
            BTreeMap::new();
        members.insert(member(), BTreeSet::new());
        fx.apply_team_command_at(
            &team_scope(),
            AgentTeamEntityCommand::Create {
                operation_id: op("create"),
                creation: Box::new(AgentTeamCreation {
                    leader: member(),
                    root_goal: AgentGoalId::new("quarterly-support").expect("the goal id is valid"),
                    policy: AgentTeamPolicy::new(AgentRevisionNumber::INITIAL),
                    members,
                }),
            },
        )
        .await
        .expect("the team creates");
    }

    /// Posts the world's one task onto the team's board.
    pub async fn post_the_task(fx: &Fixture) {
        fx.apply_team_command_at(
            &team_scope(),
            AgentTeamEntityCommand::PostTask {
                operation_id: op("post"),
                task: task_scope().task().clone(),
                posted_by: member(),
            },
        )
        .await
        .expect("the post applies");
    }

    /// Builds the world over `fx`: an instantiated member, a created team, and a created
    /// board task — posted onto the board unless the test wants it unposted.
    pub async fn world_over(fx: Fixture, post: bool) -> Fixture {
        create_the_team(&fx).await;
        fx.apply_task_command_at(
            &task_scope(),
            AgentTaskEntityCommand::Create {
                operation_id: AgentOperationId::new(
                    AgentOperationKind::TaskCreation,
                    [TENANT, task_scope().task().as_str(), "1"],
                )
                .expect("the operation id derives"),
                creation: Box::new(AgentTaskCreation {
                    definition: task_definition(),
                    input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                        .expect("the input is inline-bounded"),
                    assignee: None,
                    team: Some(AgentTeamId::new(TEAM).expect("the team id is valid")),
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
            },
        )
        .await
        .expect("the board task creates");
        if post {
            post_the_task(&fx).await;
        }
        fx
    }

    /// Drives both entities and the claimant's run until the flow at hand
    /// rests, tolerating injected crashes: a crashed pass is exactly an owner
    /// death mid-flow.
    pub async fn drive(fx: &Fixture) {
        for _round in 0..6 {
            let _ = fx.settle_task_at(&task_scope()).await;
            let run_id = rakka_agent::run_id_for_assignment(
                task_scope().task(),
                rakka_agent::AgentAssignmentGeneration::new(1),
            )
            .expect("the run id derives");
            if let Ok(scope) = rakka_agent::AgentRunScope::new(tenant(), member(), run_id) {
                let mut run = fx.run_at(&scope);
                if run.recover(fx.now()).await.is_ok() {
                    let _ = run.settle_side_effects(&fx.router, fx.now()).await;
                    let _ = fx.dispatcher.drive(&mut run, &fx.router, fx.now()).await;
                    let _ = run.settle_side_effects(&fx.router, fx.now()).await;
                }
            }
            let _ = fx.settle_team_at(&team_scope()).await;
        }
    }

    /// Drives the claim round trip to its activated rest state.
    pub async fn activate_claim(fx: &Fixture) {
        let _ = fx
            .apply_team_command_at(&team_scope(), claim_command())
            .await;
        drive(fx).await;
    }

    /// The board entry for the world's one task.
    pub async fn entry(fx: &Fixture) -> Option<rakka_agent::AgentTeamBoardEntry> {
        let team = fx
            .team_snapshot_at(&team_scope())
            .await
            .expect("the team snapshots");
        team.board
            .iter()
            .find(|entry| &entry.task == task_scope().task())
            .cloned()
    }
}

/// What the suites about an ended run share (issue #254): the stored record of
/// the fixture task, the runs that serve it, and a route that changes what the
/// task's messages meet.
pub mod ended_run {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;

    use rakka_agent::{
        load_agent_run_state, load_agent_task_state, run_id_for_assignment,
        run_outcome_operation_id, AgentAssignmentGeneration, AgentExchangeDeliveryError,
        AgentExchangeDeliveryFuture, AgentExchangeReply, AgentExchangeResult,
        AgentExchangeTransport, AgentRunCancelReceipt, AgentSchemaPolicy, AgentTask,
        AgentTaskHistoryCursor, AgentTaskHistoryEntry, AgentTaskHistoryKind, AgentTaskHistoryStore,
        AgentTaskProgress, AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE,
        AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE, AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
    };
    use rakka_persistence::{DurableStateStore, Revision};
    use serde_json::Value;

    pub fn generation(number: u64) -> AgentAssignmentGeneration {
        AgentAssignmentGeneration::new(number)
    }

    /// The run that serves assignment generation `number` of the fixture task
    /// for the fixture agent.
    pub fn run_of(number: u64) -> AgentRunScope {
        let run = run_id_for_assignment(task_scope().task(), generation(number))
            .expect("the run id derives");
        AgentRunScope::new(tenant(), agent_id(), run).expect("the run scope is valid")
    }

    pub async fn stored_state(fx: &Fixture) -> AgentTaskState {
        load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
            .await
            .expect("the task state loads")
            .expect("the task state exists")
    }

    pub async fn stored_task(fx: &Fixture) -> AgentTask {
        stored_state(fx)
            .await
            .task()
            .expect("the task is created")
            .clone()
    }

    /// The task record's revision, or `None` before the task has one.
    pub async fn task_revision(fx: &Fixture) -> Option<Revision> {
        fx.tasks
            .load(&task_scope().persistence_id())
            .await
            .expect("the store loads")
            .map(|record| record.revision)
    }

    pub async fn run_status(fx: &Fixture, run: &AgentRunScope) -> Option<AgentRunStatus> {
        load_agent_run_state(&fx.runs, run, &AgentSchemaPolicy::default())
            .await
            .expect("the run state loads")
            .and_then(|state| state.status())
    }

    /// The history the task has flushed, in order.
    pub async fn task_history(fx: &Fixture) -> Vec<AgentTaskHistoryEntry> {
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

    /// The kinds of the rows the task has recorded and not published yet.
    pub fn unpublished(state: &AgentTaskState) -> Vec<AgentTaskHistoryKind> {
        state
            .pending_history()
            .iter()
            .map(|entry| entry.kind)
            .collect()
    }

    /// One settle pass of the task, which must publish every row the task has
    /// recorded by its end, and report as many rows as the history gained.
    pub async fn settle_and_publish(fx: &Fixture) -> AgentTaskProgress {
        let published = task_history(fx).await.len();
        let progress = fx
            .settle_task_at(&task_scope())
            .await
            .expect("the task settles");
        assert_eq!(
            unpublished(&stored_state(fx).await),
            [],
            "the pass publishes what it records"
        );
        assert_eq!(
            progress.history_flushed,
            task_history(fx).await.len() - published,
            "the pass reports the rows it published"
        );
        progress
    }

    /// The status, the run and the code of every assignment the task let go,
    /// in order.
    pub async fn releases(fx: &Fixture) -> Vec<(AgentTaskStatus, AgentRunScope, String)> {
        task_history(fx)
            .await
            .into_iter()
            .filter(|entry| entry.kind == AgentTaskHistoryKind::AssignmentReleased)
            .map(|entry| {
                let agent = entry.agent.expect("the entry names the agent");
                let run = entry.run.expect("the entry names the run");
                (
                    entry.status,
                    AgentRunScope::new(tenant(), agent, run).expect("the run scope is valid"),
                    entry.detail,
                )
            })
            .collect()
    }

    /// The entries of the journal's `list` that are the task's ask to its run
    /// of `generation`.
    pub fn asks_in(
        state: &AgentTaskState,
        list: &str,
        generation: AgentAssignmentGeneration,
    ) -> Vec<Value> {
        let operation =
            run_outcome_operation_id(&task_scope(), generation).expect("the id derives");
        let encoded = serde_json::to_value(state).expect("the state encodes");
        encoded["journal"][list]
            .as_array()
            .expect("the journal holds the list")
            .iter()
            .filter(|entry| entry.to_string().contains(operation.as_str()))
            .cloned()
            .collect()
    }

    /// Where the task's ask to its run `number` stands: how many times the
    /// journal holds it unanswered, and how many times answered.
    pub async fn asks(fx: &Fixture, number: u64) -> (usize, usize) {
        let state = stored_state(fx).await;
        (
            asks_in(&state, "pending", generation(number)).len(),
            asks_in(&state, "settled", generation(number)).len(),
        )
    }

    /// The record with every timestamp blanked, so two worlds whose clocks
    /// ticked differently compare equal when nothing else differs.
    pub fn without_times(task: &AgentTask) -> Value {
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

    /// Something that happens once, on the way of a message.
    pub type Hook = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

    /// What a test changes on the way between the task and its runs.
    pub enum Twist {
        /// Every answer to the ask is rewritten before the task reads it.
        Receipt(Box<dyn Fn(&mut AgentRunCancelReceipt) + Send + Sync>),
        /// Every answer to the ask arrives accepted and empty, so nothing can
        /// be read from it.
        EmptyReceipt,
        /// The ask reaches another run store, where the run has no record.
        AskTo(Arc<dyn AgentExchangeTransport>),
        /// Something else happens after the run answered the ask and before
        /// the task reads the answer, once.
        AfterAnswer(Mutex<Option<Hook>>),
        /// The named run refuses its assignment.
        RefuseAssignment(AgentRunScope),
        /// Every top-up request is refused before it reaches the task, so the
        /// goal never hears that its budget ran out.
        RefuseTopUps,
        /// No settlement reaches the task, so an ended run keeps its budget.
        HoldSettlements,
        /// Every message to the task arrives unchanged, and a copy is kept.
        KeepCopies(Arc<Mutex<Vec<AgentExchangeEnvelope>>>),
    }

    /// One of the fixture's routes, with one [`Twist`].
    struct TwistedRoute {
        inner: Arc<dyn AgentExchangeTransport>,
        twist: Twist,
    }

    impl AgentExchangeTransport for TwistedRoute {
        fn deliver<'a>(
            &'a self,
            envelope: &'a AgentExchangeEnvelope,
        ) -> AgentExchangeDeliveryFuture<'a> {
            Box::pin(async move {
                let kind = envelope.kind();
                let is_ask = kind == AgentExchangeKind::RunCancel;
                match &self.twist {
                    Twist::Receipt(rewrite) if is_ask => {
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
                    Twist::EmptyReceipt if is_ask => {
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
                    Twist::AskTo(elsewhere) if is_ask => elsewhere.deliver(envelope).await,
                    Twist::AfterAnswer(hook) if is_ask => {
                        let reply = self.inner.deliver(envelope).await?;
                        let hook = hook.lock().expect("the hook is not poisoned").take();
                        if let Some(hook) = hook {
                            hook().await;
                        }
                        Ok(reply)
                    }
                    Twist::RefuseAssignment(run)
                        if kind == AgentExchangeKind::Assignment
                            && envelope.target() == &AgentEntityAddress::Run(run.clone()) =>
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
                    Twist::RefuseTopUps if kind == AgentExchangeKind::BudgetAllocation => {
                        Ok(AgentExchangeReply::applied(
                            envelope,
                            AgentExchangeResult::rejected(
                                "task-state-too-large",
                                "the task could not record the grant",
                                AgentExchangePayload::empty(
                                    AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE,
                                ),
                            ),
                            envelope.created_at(),
                        ))
                    }
                    Twist::HoldSettlements if kind == AgentExchangeKind::BudgetSettlement => Err(
                        AgentExchangeDeliveryError::new("held", "the settlement is held back"),
                    ),
                    Twist::KeepCopies(copies) => {
                        copies
                            .lock()
                            .expect("the copies are not poisoned")
                            .push(envelope.clone());
                        self.inner.deliver(envelope).await
                    }
                    _ => self.inner.deliver(envelope).await,
                }
            })
        }
    }

    /// Puts `twist` on the route it changes: the one to the task for a twist
    /// of what the runs send, the one to the runs for any other.
    pub fn twist(fx: &mut Fixture, twist: Twist) {
        let (class, inner): (_, Arc<dyn AgentExchangeTransport>) = match &twist {
            Twist::RefuseTopUps | Twist::HoldSettlements | Twist::KeepCopies(_) => {
                (AgentEntityClass::Task, Arc::new(fx.task_transport.clone()))
            }
            Twist::Receipt(_)
            | Twist::EmptyReceipt
            | Twist::AskTo(_)
            | Twist::AfterAnswer(_)
            | Twist::RefuseAssignment(_) => {
                (AgentEntityClass::Run, Arc::new(fx.run_transport.clone()))
            }
        };
        fx.router = fx
            .router
            .clone()
            .with_route(class, Arc::new(TwistedRoute { inner, twist }));
    }

    /// The answer an earlier build's run gives: it leaves out how it ended.
    pub fn without_an_end(receipt: &mut AgentRunCancelReceipt) {
        assert!(receipt.end.is_some(), "there was a report to leave out");
        receipt.end = None;
    }
}

/// A record size past the limit, which a run cannot reach by recording work.
pub const OVER: usize = rakka_agent::AGENT_RUN_MATERIALIZED_MAX_BYTES + 8 * 1024;

/// The run's stored record and its revision.
pub async fn stored(fx: &Fixture) -> rakka_persistence::StateRecord<rakka_agent::AgentRunState> {
    use rakka_persistence::DurableStateStore as _;
    fx.runs
        .load(&run_scope().persistence_id())
        .await
        .expect("the run record loads")
        .expect("the run record exists")
}

/// Rewrites the run's stored record with `edit`, the way an older build
/// could have left it.
pub async fn rewrite_run(fx: &Fixture, edit: impl FnOnce(&mut serde_json::Value)) {
    use rakka_persistence::DurableStateStore as _;
    let id = run_scope().persistence_id();
    let record = stored(fx).await;
    let mut value = serde_json::to_value(&record.state).expect("the run state serializes");
    edit(&mut value);
    let rewritten = serde_json::from_value(value).expect("the rewritten record deserializes");
    fx.runs
        .compare_and_set(&id, record.revision, rewritten)
        .await
        .expect("the rewritten record persists");
}

/// The size of the run's stored record, as the run bounds it.
pub async fn record_bytes(fx: &Fixture) -> usize {
    stored(fx)
        .await
        .state
        .run()
        .expect("the run exists")
        .materialized_size_bytes()
}

/// Pads the stored run's input until its record is exactly `bytes`, and
/// checks the entity still loads and decodes what it left.
pub async fn fill_to(fx: &Fixture, bytes: usize) {
    rewrite_run(fx, |value| {
        value["run"]["input"] = serde_json::json!({ "inline": { "input": "" } });
    })
    .await;
    let bare = record_bytes(fx).await;
    assert!(
        bare <= bytes,
        "the record is {bare} bytes without padding, past the {bytes} asked for"
    );
    let padding = "x".repeat(bytes - bare);
    rewrite_run(fx, |value| {
        value["run"]["input"] = serde_json::json!({ "inline": { "input": padding } });
    })
    .await;
    assert_eq!(
        record_bytes(fx).await,
        bytes,
        "the record is padded exactly"
    );
    let mut run = fx.run();
    run.recover(fx.now())
        .await
        .expect("the entity loads the padded record");
    assert_eq!(
        run.state()
            .expect("state")
            .run()
            .expect("the run exists")
            .materialized_size_bytes(),
        bytes,
        "the entity decodes the padded record as it was written"
    );
}

/// A task history sink that fails on demand: the history-sink outages the
/// settle pass must survive (issues #254, #272, #277).
pub mod failing_history {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use rakka_agent::{
        AgentTaskError, AgentTaskHistoryCursor, AgentTaskHistoryEntry, AgentTaskHistoryFuture,
        AgentTaskHistoryPage, AgentTaskHistoryStore, AgentTaskScope, InMemoryAgentTaskHistoryStore,
    };
    use rakka_persistence::DurableError;

    use super::Fixture;

    /// The fixture's history, refusing every append from the `fail_from`th on
    /// until it is restored. Zero refuses nothing.
    #[derive(Clone)]
    pub struct FailingSink {
        inner: InMemoryAgentTaskHistoryStore,
        appends: Arc<AtomicUsize>,
        fail_from: Arc<AtomicUsize>,
        error: AgentTaskError,
    }

    impl FailingSink {
        /// A sink over the fixture's history that refuses with
        /// [`Self::error`] from its `fail_from`th append on.
        pub fn over(fx: &Fixture, fail_from: usize) -> Self {
            Self {
                inner: fx.history.clone(),
                appends: Arc::new(AtomicUsize::new(0)),
                fail_from: Arc::new(AtomicUsize::new(fail_from)),
                error: Self::error(),
            }
        }

        /// The same sink, refusing with `error` instead.
        #[must_use]
        pub fn refusing_with(mut self, error: AgentTaskError) -> Self {
            self.error = error;
            self
        }

        /// The store error the sink refuses with by default: a history
        /// backend that is down.
        pub fn error() -> AgentTaskError {
            AgentTaskError::Persistence(DurableError::store(
                "failing-sink",
                "the history sink is down",
            ))
        }

        /// Brings the sink back: every later append reaches the history.
        pub fn restore(&self) {
            self.fail_from.store(0, Ordering::SeqCst);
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
                let error = self.error.clone();
                return Box::pin(async move { Err(error) });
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
}
