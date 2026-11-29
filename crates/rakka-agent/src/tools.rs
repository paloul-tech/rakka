//! The tool registry and the tool authority layers.
//!
//! Owns the tool registry — kinds, descriptor schema and version, safety class,
//! capabilities, and credential class
//! ([specification 11.7](../../../docs/plans/rakka-agent/spec.md)) — and the
//! four authority layers that stand between a model suggestion and an external
//! call ([specification 11.8](../../../docs/plans/rakka-agent/spec.md)):
//!
//! | Layer | Type | Purpose |
//! | --- | --- | --- |
//! | descriptor | [`AgentToolDescriptor`] | bounded schema/description visible to the model |
//! | binding | [`AgentToolBinding`] | deployment-authorized target, safety, capability, credential class |
//! | effect intent | [`crate::effect::AgentRunEffect`] | exact target, canonical argument digest, revisions |
//! | dispatch grant | [`AgentDispatchGrant`] | current authorization to execute that exact intent |
//!
//! Each layer may only narrow the one above it, a grant binds to an exact
//! intent, and every grant is revalidated before the attempt. Model output can
//! request a call; it can never widen authority, target, capability, or
//! credential class — structurally, because the model's
//! [`crate::model::AgentToolCallRequest`] carries nothing but a call id, a tool
//! name, and arguments, and everything else is resolved from trusted
//! definition, setup, and deployment data by [`AgentToolAuthority`].
//!
//! Also owns the `ExecutionPolicyRef` routing hook
//! ([`AgentExecutionPolicyRouter`]) that lets an application place a tool
//! executor in the isolation its trust class requires. Rakka persists and
//! routes the reference; the application owns the worker pool, RBAC, network
//! policy, credential issuer, and sandbox behind it.
//!
//! # The shared-environment contract
//!
//! A tool that observes or mutates a shared environment declares the
//! [`crate::identity::AgentEnvironmentRef`] set it touches on its
//! [`crate::definition::AgentToolDeclaration`], and — when its safety class
//! mutates — the class of external concurrency control its adapter applies
//! ([`AgentEnvironmentConcurrencyProtocol`], validated at
//! [`AgentToolRegistry::register`]). "Observe" versus "modify" is the safety
//! class itself: `ReadOnly` observes; every other class mutates, and there is
//! deliberately no second mode axis for the two to disagree on. The authority
//! enforces the references per attempt — binding ⊆ declaration ⊆ definition
//! envelope, narrowed by the setup and by the run's goal-scope envelope —
//! while the *protocol* stays the adapter's obligation
//! ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)): Rakka's
//! per-run single writer never serializes different agents mutating the same
//! external resource, so the adapter must apply the declared lease,
//! compare-and-swap, reservation, transaction, idempotency-key, or
//! reconciliation protocol of the external system, handing over the intent's
//! derived external idempotency key unchanged where one exists.
//!
//! Specification: sections 11.7 and 11.8, with the enforcement clauses of 16,
//! the envelope rules of 7.3, and the shared-environment rules of 8.5.
//!
//! # Where enforcement runs
//!
//! The authority is evaluated by the dispatch pipeline before every attempt's
//! durable `Started` ([`crate::dispatch`]), against the agent's *current*
//! durable state — which is what makes an immediate-safety settings change
//! (a revoked tool, a revoked credential, a suspension) effective before any
//! further dispatch, and what enforces the slice 1.2 setup/settings envelope
//! at dispatch. A registered tool the definition never declared, a declared
//! tool the setup excluded, and a call the model invented all converge on the
//! same outcome: the effect stays undispatchable, with a stable reason code.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::Arc;

use rakka_agent_workflow::{AgentEffectId, AgentTimestampMillis};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::agent::{AgentEntityState, AgentLifecycleStatus, AGENT_TERMINATED_CODE};
use crate::checkpoints::{AgentCheckpointGrant, AgentCheckpointKind};
use crate::definition::{
    AgentAuthorityEnvelope, AgentCapabilityId, AgentCredentialBindingRef, AgentDefinitionRevision,
    AgentEffectSafetyClass, AgentEnvelopeDimension, AgentExecutionPolicyRef, AgentGuardrailStageId,
    AgentModelProfileId, AgentRevisionNumber, AgentSamplingSettings, AgentSettings,
    AgentSetupRevision, AgentToolDeclaration, AgentToolId, SettingsRevision,
};
use crate::effect::AGENT_TOOL_RESULT_MAX_BYTES;
use crate::effect::{
    AgentEffectError, AgentEffectGeneration, AgentEffectResult, AgentEffectSpec,
    AgentReconciliationProtocolRef, AgentRunEffect, AgentRunEffectRequest,
};
use crate::guardrails::{
    AgentGuardrailBoundary, AgentGuardrailChain, AgentGuardrailContext, AgentGuardrailDisposition,
    AgentGuardrailError, AgentGuardrailReport, AgentGuardrailTransform,
};
use crate::identity::{AgentGoalId, AgentRunScope, AgentTaskId};
use crate::memory::AgentRunMemory;
use crate::model::{
    AgentModelTurn, AgentToolCallRequest, AGENT_MODEL_TURN_MAX_BYTES,
    AGENT_TOOL_ARGUMENTS_MAX_BYTES,
};
use crate::model_profile::AgentModelProfileCatalog;
use crate::task::{AgentContentDigest, AgentSchemaRef, AgentTaskContent};

/// Largest model-visible tool description, in bytes.
pub const AGENT_TOOL_DESCRIPTION_MAX_LENGTH: usize = 1024;

/// Largest inline model-visible parameter schema, in bytes.
pub const AGENT_TOOL_PARAMETERS_MAX_BYTES: usize = 4 * 1024;

/// Most tools one registry may hold.
pub const AGENT_TOOL_REGISTRY_MAX_TOOLS: usize = 256;

/// How long an issued dispatch grant stays valid, unless configured otherwise.
pub const AGENT_DISPATCH_GRANT_DEFAULT_TTL_MS: u64 = 60_000;

/// The guardrail boundaries the runtime has evaluation points for
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
///
/// A required stage that runs at none of these is refused at dispatch
/// (`guardrail-stage-unevaluated`): it would satisfy an envelope's mandatory
/// set while never executing, which is a fail-open dressed as a guarantee. The
/// remaining boundaries of [`AgentGuardrailBoundary`] join this set with the
/// slices that own those flows — extending it is how a slice declares its new
/// evaluation point, and doing so is what makes the stages bound to that
/// boundary start satisfying coverage.
///
/// Each boundary's evaluation point: [`AgentToolAuthority`] evaluates the
/// model-request and tool-request boundaries before every attempt's durable
/// `Started` (slice 1.8), and the tool-response and model-response boundaries
/// in the dispatcher after the call returns —
/// [`AgentToolAuthority::review_tool_response`] and
/// [`AgentToolAuthority::review_model_response`] respectively, the latter in
/// the dispatcher's Model arm, before the outcome exists. All four run
/// against this authority's own chain, unconditionally. The memory-ingress
/// boundary is evaluated by the snapshot-assembly retrieval path
/// ([`crate::retrieval::assemble_context`], slice 2.2). The A2A-ingress
/// boundary is evaluated at the agents surface's authorized leaves, and
/// A2A-egress in the two in-process send executors that carry an outbound
/// A2A message. None of these last three shares the authority's own
/// evaluation point, which is why a deployment must wire the *same* chain
/// into whichever it owns and attest it —
/// [`AgentToolAuthority::with_memory_ingress`] for the retrieval bundle,
/// [`AgentToolAuthority::with_a2a_guardrails`] for the A2A surface — before
/// this authority's coverage check counts it: the check cannot see either
/// chain directly. A deployment with no retrieval or no A2A surface wired is
/// not fail-open — no memory or message ever crosses that boundary, so there
/// is nothing a stage there could have protected.
pub const AGENT_EVALUATED_GUARDRAIL_BOUNDARIES: [AgentGuardrailBoundary; 7] = [
    AgentGuardrailBoundary::ModelRequest,
    AgentGuardrailBoundary::ModelResponse,
    AgentGuardrailBoundary::ToolRequest,
    AgentGuardrailBoundary::ToolResponse,
    AgentGuardrailBoundary::MemoryIngress,
    AgentGuardrailBoundary::A2aIngress,
    AgentGuardrailBoundary::A2aEgress,
];

/// The boundaries [`AgentToolAuthority`] evaluates *on its own*, needing no
/// attestation from anywhere else.
///
/// This is the honest core of [`AGENT_EVALUATED_GUARDRAIL_BOUNDARIES`], which
/// names every boundary the runtime has an evaluation point for *somewhere*.
/// The model-request and tool-request boundaries run before every attempt's
/// durable `Started` (slice 1.8); the tool-response and model-response
/// boundaries run in the dispatcher after the call returns —
/// [`AgentToolAuthority::review_tool_response`] and
/// [`AgentToolAuthority::review_model_response`], the latter in the
/// dispatcher's Model arm, before the outcome exists. All four run against
/// this authority's own chain, so none needs a deployment to attest
/// anything: there is only the one object to be the same as.
///
/// An authority may only count the memory-ingress or A2A boundaries once a
/// deployment has attested — through
/// [`AgentToolAuthority::with_memory_ingress`] or
/// [`AgentToolAuthority::with_a2a_guardrails`] — that the retrieval bundle or
/// A2A surface carries the same declared chain. Until then a mandatory stage
/// bound only to one of those boundaries fails closed as
/// `guardrail-stage-unevaluated`, which is the correct answer: this authority
/// cannot see a retrieval bundle or an A2A surface, so it cannot vouch for
/// one it was never shown.
pub const AGENT_AUTHORITY_EVALUATED_GUARDRAIL_BOUNDARIES: [AgentGuardrailBoundary; 4] = [
    AgentGuardrailBoundary::ModelRequest,
    AgentGuardrailBoundary::ModelResponse,
    AgentGuardrailBoundary::ToolRequest,
    AgentGuardrailBoundary::ToolResponse,
];

/// The boundaries an authority counts once a deployment has attested its
/// retrieval bundle ([`AgentToolAuthority::with_memory_ingress`]) and nothing
/// else.
///
/// [`AGENT_AUTHORITY_EVALUATED_GUARDRAIL_BOUNDARIES`] plus the memory-ingress
/// boundary, which is evaluated by the snapshot-assembly retrieval path
/// ([`crate::retrieval::assemble_context`], slice 2.2) — a different
/// evaluation point than the authority's own four, which is why the
/// attestation exists at all: this coverage check cannot see the retrieval
/// bundle's chain directly.
pub const AGENT_MEMORY_ATTESTED_GUARDRAIL_BOUNDARIES: [AgentGuardrailBoundary; 5] = [
    AgentGuardrailBoundary::ModelRequest,
    AgentGuardrailBoundary::ModelResponse,
    AgentGuardrailBoundary::ToolRequest,
    AgentGuardrailBoundary::ToolResponse,
    AgentGuardrailBoundary::MemoryIngress,
];

/// The boundaries an authority counts once a deployment has attested its A2A
/// surface ([`AgentToolAuthority::with_a2a_guardrails`]) and nothing else.
///
/// [`AGENT_AUTHORITY_EVALUATED_GUARDRAIL_BOUNDARIES`] plus the two A2A
/// boundaries: A2A-ingress, evaluated at the agents surface's authorized
/// leaves, and A2A-egress, evaluated in the two in-process send executors
/// that carry an outbound A2A message — neither one the authority's own
/// evaluation point, which is why the attestation exists at all: this
/// coverage check cannot see the A2A surface's chain directly.
pub const AGENT_A2A_ATTESTED_GUARDRAIL_BOUNDARIES: [AgentGuardrailBoundary; 6] = [
    AgentGuardrailBoundary::ModelRequest,
    AgentGuardrailBoundary::ModelResponse,
    AgentGuardrailBoundary::ToolRequest,
    AgentGuardrailBoundary::ToolResponse,
    AgentGuardrailBoundary::A2aIngress,
    AgentGuardrailBoundary::A2aEgress,
];

/// Result type for tool registry operations.
pub type AgentToolResult<T> = Result<T, AgentToolError>;

/// The kind of component behind a tool
/// ([specification 11.7](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentToolKind {
    /// A bounded function adapter.
    Function,
    /// A compiled workflow invoked as a tool
    /// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)).
    Workflow,
    /// A supervised child-process adapter.
    Process,
    /// A remote MCP tool behind the optional adapter. Never an indirect
    /// peer-agent channel that bypasses `rakka-a2a`.
    RemoteMcp,
    /// A retrieval or memory query.
    Retrieval,
    /// A shared-environment operation
    /// ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)).
    Environment,
    /// An agent-coordination operation surfaced as a tool.
    AgentCoordination,
}

impl AgentToolKind {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Function => "function",
            Self::Workflow => "workflow",
            Self::Process => "process",
            Self::RemoteMcp => "remote-mcp",
            Self::Retrieval => "retrieval",
            Self::Environment => "environment",
            Self::AgentCoordination => "agent-coordination",
        }
    }
}

impl Display for AgentToolKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// How a tool's result is bounded
/// ([specification 11.7](../../../docs/plans/rakka-agent/spec.md): every
/// descriptor declares bounded result/artifact behavior).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentToolResultBehavior {
    /// The result is inline content bounded by
    /// [`crate::effect::AGENT_TOOL_RESULT_MAX_BYTES`].
    InlineBounded,
    /// The result arrives as an immutable artifact reference.
    ArtifactReference,
}

impl AgentToolResultBehavior {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::InlineBounded => "inline-bounded",
            Self::ArtifactReference => "artifact-reference",
        }
    }
}

impl Display for AgentToolResultBehavior {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// The bounded, model-visible face of one registered tool
/// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md):
/// `ToolDescriptor`).
///
/// A descriptor implies no dispatch authority
/// ([specification 16](../../../docs/plans/rakka-agent/spec.md)): showing it
/// to a model lets the model *ask*, and everything that decides whether the
/// ask executes lives in the binding, the intent, and the grant.
///
/// Decoding does **not** re-validate: `Deserialize` reconstructs the fields as
/// written, while [`AgentToolDescriptor::new`] is what enforces the bounds. The
/// descriptors a model is shown are validated where they enter — the registry
/// builds them, and the dispatch authority validates the ones it puts on a
/// grant — so a decoded descriptor from any other source is caller-checked
/// input: call [`AgentToolDescriptor::validate`] on it before it is trusted,
/// as the model-turn decode beside it does.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentToolDescriptor {
    /// Stable tool name.
    pub tool: AgentToolId,
    /// Monotonic descriptor version. Bumped whenever the model-visible shape
    /// changes, so a grant can prove which shape it validated.
    pub version: AgentRevisionNumber,
    /// The kind of component behind the tool.
    pub kind: AgentToolKind,
    /// Bounded model-facing description.
    pub description: String,
    /// Versioned reference to the input schema.
    pub input_schema: AgentSchemaRef,
    /// Versioned reference to the output schema.
    pub output_schema: AgentSchemaRef,
    /// Inline model-visible parameter schema, when the adapter surfaces one.
    pub parameters: Option<Value>,
    /// How the tool's result is bounded.
    pub result_behavior: AgentToolResultBehavior,
}

impl AgentToolDescriptor {
    /// Creates a descriptor, rejecting an unbounded description.
    pub fn new(
        tool: AgentToolId,
        kind: AgentToolKind,
        description: impl Into<String>,
        input_schema: AgentSchemaRef,
        output_schema: AgentSchemaRef,
    ) -> AgentToolResult<Self> {
        let descriptor = Self {
            tool,
            version: AgentRevisionNumber::INITIAL,
            kind,
            description: description.into(),
            input_schema,
            output_schema,
            parameters: None,
            result_behavior: AgentToolResultBehavior::InlineBounded,
        };
        descriptor.validate()?;
        Ok(descriptor)
    }

    /// Sets the descriptor version.
    #[must_use]
    pub const fn with_version(mut self, version: AgentRevisionNumber) -> Self {
        self.version = version;
        self
    }

    /// Attaches an inline model-visible parameter schema.
    pub fn with_parameters(mut self, parameters: Value) -> AgentToolResult<Self> {
        self.parameters = Some(parameters);
        self.validate()?;
        Ok(self)
    }

    /// Declares the tool's result behavior.
    #[must_use]
    pub const fn with_result_behavior(mut self, behavior: AgentToolResultBehavior) -> Self {
        self.result_behavior = behavior;
        self
    }

    /// Rejects a descriptor that exceeds its bounds.
    pub fn validate(&self) -> AgentToolResult<()> {
        if self.description.is_empty() {
            return Err(AgentToolError::EmptyDescription {
                tool: self.tool.clone(),
            });
        }
        if self.description.len() > AGENT_TOOL_DESCRIPTION_MAX_LENGTH {
            return Err(AgentToolError::DescriptionTooLong {
                tool: self.tool.clone(),
                length: self.description.len(),
                maximum: AGENT_TOOL_DESCRIPTION_MAX_LENGTH,
            });
        }
        if let Some(parameters) = &self.parameters {
            let bytes = serde_json::to_vec(parameters)
                .map(|encoded| encoded.len())
                .unwrap_or(usize::MAX);
            if bytes > AGENT_TOOL_PARAMETERS_MAX_BYTES {
                return Err(AgentToolError::ParametersTooLarge {
                    tool: self.tool.clone(),
                    bytes,
                    maximum: AGENT_TOOL_PARAMETERS_MAX_BYTES,
                });
            }
        }
        Ok(())
    }

    /// Canonical fingerprint of the model-visible shape.
    ///
    /// A dispatch grant binds it
    /// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md)), so a
    /// descriptor that changed between validation and execution is detectable
    /// rather than silently honored — the seam the remote-MCP adapter's
    /// catalog-drift rule builds on.
    #[must_use]
    pub fn schema_digest(&self) -> AgentContentDigest {
        let value = serde_json::to_value(self).unwrap_or(Value::Null);
        AgentContentDigest::of_json(&value)
    }
}

/// The class of external concurrency control a tool adapter applies when its
/// tool mutates a shared environment
/// ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)).
///
/// Rakka's per-run single writer does not serialize different agents mutating
/// the same external resource, so the *external system's* protocol is the
/// only coordination there is — and this declaration is the deployment's
/// durable statement of which class the adapter uses. Deliberately no
/// "unprotected" variant exists: a mutating environment tool that declares no
/// protocol is refused at registration, never silently admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentEnvironmentConcurrencyProtocol {
    /// The adapter hands the external system the intent's derived idempotency
    /// key, and the system deduplicates on it.
    ExternalIdempotencyKey,
    /// The adapter acquires an application-provided lease before mutating.
    Lease,
    /// The adapter mutates through a compare-and-swap on the resource's
    /// version or state.
    CompareAndSwap,
    /// The adapter reserves the resource before mutating it.
    Reservation,
    /// The adapter mutates inside the external system's transaction.
    Transaction,
    /// The adapter relies on the reconciliation protocol the binding names —
    /// legal only for a `Reconcileable` declaration, whose protocol reference
    /// is then the system of record for what happened.
    Reconciliation,
}

impl AgentEnvironmentConcurrencyProtocol {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::ExternalIdempotencyKey => "external-idempotency-key",
            Self::Lease => "lease",
            Self::CompareAndSwap => "compare-and-swap",
            Self::Reservation => "reservation",
            Self::Transaction => "transaction",
            Self::Reconciliation => "reconciliation",
        }
    }
}

impl Display for AgentEnvironmentConcurrencyProtocol {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// The deployment-authorized authority of one registered tool
/// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md):
/// `ToolBinding`).
///
/// The binding is trusted deployment data: the safety class, capabilities,
/// credential class, execution-policy routing, guardrail requirements, and
/// attempt policy a dispatch may use. Model output can never produce or widen
/// one. A tool registered without an explicit declaration is *unclassified*
/// and fails safe: one non-idempotent attempt, no capabilities, no credential,
/// so an ambiguous loss parks for reconciliation rather than guessing that a
/// retry is harmless.
///
/// Decoding goes through a shadow record that re-validates: a binding can
/// arrive from deployment configuration, so it crosses a trust boundary, and
/// an out-of-bounds descriptor or an attempt bound of zero is refused where it
/// enters rather than after a registry has been built around it.
///
/// Versioning: the decode ignores fields it does not know, so an older build
/// reads a binding a newer build wrote. A restrictive field a later version
/// adds is therefore dropped by an older reader, which then enforces less than
/// the binding says — the decode fails open on a downgrade — so a binding must
/// never be handed to a build older than the one that wrote it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AgentToolBinding {
    descriptor: AgentToolDescriptor,
    declaration: AgentToolDeclaration,
    max_attempts: u32,
    reconciliation_protocol: Option<AgentReconciliationProtocolRef>,
    environment_concurrency: Option<AgentEnvironmentConcurrencyProtocol>,
    timeout_ms: Option<u64>,
    guardrails: BTreeSet<AgentGuardrailStageId>,
    checkpoint_required: bool,
    authorization_required: bool,
}

impl AgentToolBinding {
    /// Binds a descriptor under the fail-safe unclassified declaration: one
    /// non-idempotent attempt.
    #[must_use]
    pub fn unclassified(descriptor: AgentToolDescriptor) -> Self {
        Self {
            descriptor,
            declaration: AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent),
            max_attempts: 1,
            reconciliation_protocol: None,
            environment_concurrency: None,
            timeout_ms: None,
            guardrails: BTreeSet::new(),
            checkpoint_required: false,
            authorization_required: false,
        }
    }

    /// Binds a descriptor under an explicit declaration and attempt bound.
    ///
    /// Construction is builder-shaped and cannot see the whole binding — a
    /// `Reconcileable` declaration is legal only once its protocol is
    /// attached — so the closed validation runs at
    /// [`AgentToolRegistry::register`], the point where a binding becomes
    /// authoritative, and again wherever [`Self::effect_spec`] is read.
    #[must_use]
    pub fn new(
        descriptor: AgentToolDescriptor,
        declaration: AgentToolDeclaration,
        max_attempts: u32,
    ) -> Self {
        Self {
            descriptor,
            declaration,
            max_attempts,
            reconciliation_protocol: None,
            environment_concurrency: None,
            timeout_ms: None,
            guardrails: BTreeSet::new(),
            checkpoint_required: false,
            authorization_required: false,
        }
    }

    /// Names the protocol that reconciles an ambiguous attempt; required
    /// exactly when the declared class is `Reconcileable`.
    #[must_use]
    pub fn with_reconciliation_protocol(
        mut self,
        protocol: AgentReconciliationProtocolRef,
    ) -> Self {
        self.reconciliation_protocol = Some(protocol);
        self
    }

    /// Declares the class of external concurrency control the adapter applies
    /// against the tool's declared environments
    /// ([specification 8.5](../../../docs/plans/rakka-agent/spec.md));
    /// required exactly when the declaration names an environment and its
    /// safety class mutates.
    #[must_use]
    pub const fn with_environment_concurrency(
        mut self,
        protocol: AgentEnvironmentConcurrencyProtocol,
    ) -> Self {
        self.environment_concurrency = Some(protocol);
        self
    }

    /// The declared environment-concurrency class, when one is declared.
    #[must_use]
    pub const fn environment_concurrency(&self) -> Option<AgentEnvironmentConcurrencyProtocol> {
        self.environment_concurrency
    }

    /// Sets the per-attempt timeout.
    #[must_use]
    pub const fn with_timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Requires a guardrail stage to be present in the deployment's chain
    /// before this tool may dispatch.
    #[must_use]
    pub fn with_guardrail(mut self, stage: AgentGuardrailStageId) -> Self {
        self.guardrails.insert(stage);
        self
    }

    /// Requires an effect-bound checkpoint grant before this tool may
    /// dispatch ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Until slice 1.10 lands the checkpoint runtime, no grant can exist, so a
    /// tool bound this way is undispatchable by construction — fail closed,
    /// never fail open.
    #[must_use]
    pub const fn with_checkpoint_required(mut self) -> Self {
        self.checkpoint_required = true;
        self
    }

    /// Requires a security-authorization grant before this tool may dispatch
    /// ([specification 12.4](../../../docs/plans/rakka-agent/spec.md)): a
    /// principal or authorization service must resolve a
    /// [`AgentCheckpointKind::SecurityAuthorization`] checkpoint that supplies
    /// the capability or logical credential binding the effect needs.
    ///
    /// An ordinary approval grant does not satisfy this requirement — the gate
    /// checks the grant's kind, so a human approval can never stand in for a
    /// security authorization.
    #[must_use]
    pub const fn with_authorization_required(mut self) -> Self {
        self.authorization_required = true;
        self
    }

    /// The bounded, model-visible descriptor.
    #[must_use]
    pub const fn descriptor(&self) -> &AgentToolDescriptor {
        &self.descriptor
    }

    /// The authorized declaration: safety, capabilities, credential class,
    /// execution-policy routing.
    #[must_use]
    pub const fn declaration(&self) -> &AgentToolDeclaration {
        &self.declaration
    }

    /// Guardrail stages that must be present before this tool may dispatch.
    #[must_use]
    pub const fn guardrails(&self) -> &BTreeSet<AgentGuardrailStageId> {
        &self.guardrails
    }

    /// Whether this tool requires an effect-bound checkpoint grant.
    #[must_use]
    pub const fn checkpoint_required(&self) -> bool {
        self.checkpoint_required
    }

    /// Whether this tool requires a security-authorization grant.
    #[must_use]
    pub const fn authorization_required(&self) -> bool {
        self.authorization_required
    }

    /// The effect spec calls to this tool dispatch under
    /// ([specification 11.2](../../../docs/plans/rakka-agent/spec.md): the
    /// registered tool supplies the permitted safety declaration).
    pub fn effect_spec(&self) -> AgentEffectResult<AgentEffectSpec> {
        let spec = AgentEffectSpec {
            safety_class: self.declaration.safety,
            max_attempts: self.max_attempts,
            reconciliation_protocol: self.reconciliation_protocol.clone(),
            credential_binding: self.declaration.credential_binding.clone(),
            timeout_ms: self.timeout_ms,
            execution_policy: self.declaration.execution_policy.clone(),
            guardrail_revision: None,
            checkpoint_required: self.checkpoint_required,
            authorization_required: self.authorization_required,
        };
        spec.validate()?;
        Ok(spec)
    }

    /// Rejects a binding whose descriptor is unbounded or whose attempt policy
    /// the crash-and-timeout rules could not honor.
    ///
    /// This is the open part of the binding's validation — the part that needs
    /// nothing but the binding itself. The closed part, which also weighs the
    /// declaration against the environment contract, runs at
    /// [`AgentToolRegistry::register`], where a binding becomes authoritative.
    pub fn validate(&self) -> AgentToolResult<()> {
        self.descriptor.validate()?;
        self.effect_spec()?;
        Ok(())
    }
}

/// The wire and durable shape of [`AgentToolBinding`], validated on load.
///
/// Every field of the binding appears here, so a decode reconstructs it whole;
/// [`AgentToolBinding::validate`] is then what refuses one that no
/// construction path could have produced.
#[derive(Deserialize)]
struct AgentToolBindingRecord {
    descriptor: AgentToolDescriptor,
    declaration: AgentToolDeclaration,
    max_attempts: u32,
    #[serde(default)]
    reconciliation_protocol: Option<AgentReconciliationProtocolRef>,
    #[serde(default)]
    environment_concurrency: Option<AgentEnvironmentConcurrencyProtocol>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    guardrails: BTreeSet<AgentGuardrailStageId>,
    #[serde(default)]
    checkpoint_required: bool,
    #[serde(default)]
    authorization_required: bool,
}

impl<'de> Deserialize<'de> for AgentToolBinding {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let record = AgentToolBindingRecord::deserialize(deserializer)?;
        let binding = Self {
            descriptor: record.descriptor,
            declaration: record.declaration,
            max_attempts: record.max_attempts,
            reconciliation_protocol: record.reconciliation_protocol,
            environment_concurrency: record.environment_concurrency,
            timeout_ms: record.timeout_ms,
            guardrails: record.guardrails,
            checkpoint_required: record.checkpoint_required,
            authorization_required: record.authorization_required,
        };
        binding.validate().map_err(serde::de::Error::custom)?;
        Ok(binding)
    }
}

/// The deployment's registry of dispatchable tools
/// ([specification 11.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Registration is necessary but never sufficient: a registered tool still
/// needs the agent definition (and any run setup) to declare it, and every
/// dispatch still needs a grant. The registry supplies the *deployment* half
/// of that meet — what exists, what it is, and what failure policy it
/// permits.
#[derive(Debug, Clone, Default)]
pub struct AgentToolRegistry {
    tools: BTreeMap<AgentToolId, AgentToolBinding>,
}

impl AgentToolRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers one tool binding, refusing a duplicate or a binding whose
    /// failure policy the crash-and-timeout rules could not honor.
    pub fn register(mut self, binding: AgentToolBinding) -> AgentToolResult<Self> {
        binding.validate()?;
        let tool = binding.descriptor.tool.clone();
        // The environment contract ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)):
        // a mutating environment tool must state the external coordination
        // class its adapter uses — there is no fail-open default — while a
        // protocol on a tool that touches no environment is a wiring mistake
        // named at registration, not silently carried. An `Environment`-kind
        // descriptor with no declared ref would escape all environment
        // gating, so it is refused too; the converse — a `Function` tool
        // naming an environment — stays legal, because the kind is category
        // and the ref set is the contract.
        let mutating_environment = !binding.declaration.environments.is_empty()
            && binding.declaration.safety != AgentEffectSafetyClass::ReadOnly;
        if mutating_environment && binding.environment_concurrency.is_none() {
            return Err(AgentToolError::EnvironmentConcurrencyMissing { tool });
        }
        if binding.environment_concurrency.is_some() && binding.declaration.environments.is_empty()
        {
            return Err(AgentToolError::EnvironmentConcurrencyUnexpected { tool });
        }
        if binding.environment_concurrency
            == Some(AgentEnvironmentConcurrencyProtocol::Reconciliation)
            && binding.declaration.safety != AgentEffectSafetyClass::Reconcileable
        {
            return Err(AgentToolError::Policy {
                message: format!(
                    "the tool {tool} declares reconciliation as its environment concurrency, \
                     which requires the reconcileable safety class"
                ),
            });
        }
        if binding.descriptor.kind == AgentToolKind::Environment
            && binding.declaration.environments.is_empty()
        {
            return Err(AgentToolError::EnvironmentRefMissing { tool });
        }
        // The duplicate check precedes the capacity check so a re-registration
        // at the cap names its real conflict, not a full registry.
        if self.tools.contains_key(&tool) {
            return Err(AgentToolError::DuplicateTool { tool });
        }
        if self.tools.len() >= AGENT_TOOL_REGISTRY_MAX_TOOLS {
            return Err(AgentToolError::RegistryFull {
                maximum: AGENT_TOOL_REGISTRY_MAX_TOOLS,
            });
        }
        self.tools.insert(tool, binding);
        Ok(self)
    }

    /// The binding of one registered tool.
    #[must_use]
    pub fn binding(&self, tool: &AgentToolId) -> Option<&AgentToolBinding> {
        self.tools.get(tool)
    }

    /// How many tools are registered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tools.len()
    }

    /// Whether no tool is registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }

    /// The effect specs the run's transitions stamp onto committed effects,
    /// derived from the registered bindings.
    ///
    /// This is what replaces hand-written [`crate::effect::AgentEffectPolicies`]
    /// maps: the registry is the single source, and the run-side policies are a
    /// projection of it. The defaults stay fail-safe — a tool absent from the
    /// registry projects as one non-idempotent attempt at commit time, and is
    /// then refused outright at dispatch.
    pub fn effect_policies(&self) -> AgentEffectResult<crate::effect::AgentEffectPolicies> {
        let mut policies = crate::effect::AgentEffectPolicies::new();
        for (tool, binding) in &self.tools {
            policies = policies.with_tool_spec(tool.clone(), binding.effect_spec()?)?;
        }
        Ok(policies)
    }

    /// The declarations the registered bindings authorize, keyed by tool.
    ///
    /// A definition that wants to declare every registered tool exactly as the
    /// deployment classified it starts from this projection; anything it
    /// declares beyond a binding is refused at dispatch.
    #[must_use]
    pub fn tool_declarations(&self) -> BTreeMap<AgentToolId, AgentToolDeclaration> {
        self.tools
            .iter()
            .map(|(tool, binding)| (tool.clone(), binding.declaration.clone()))
            .collect()
    }

    /// The descriptors one agent's model may be shown: registered, declared by
    /// the envelope, and not revoked by the current settings.
    ///
    /// Visibility is not authority — a visible descriptor still needs a grant
    /// to execute — but the converse discipline matters too: a tool the agent
    /// could never dispatch should not be dangled in front of the model.
    #[must_use]
    pub fn model_visible(
        &self,
        envelope: &AgentAuthorityEnvelope,
        settings: &AgentSettings,
    ) -> Vec<&AgentToolDescriptor> {
        self.tools
            .iter()
            .filter(|(tool, _)| {
                envelope.tools.contains_key(*tool) && !settings.revoked_tools.contains(*tool)
            })
            .map(|(_, binding)| &binding.descriptor)
            .collect()
    }
}

/// The agent's durable authority state, as one dispatch decision reads it.
///
/// It borrows the durable records the decision is made against — the
/// definition revision, the current settings revision, and the run's setup
/// where one exists — so a grant can record exactly which revisions it
/// validated.
#[derive(Debug, Clone, Copy)]
pub struct AgentAuthorityContext<'a> {
    /// The agent's administrative lifecycle status.
    pub status: AgentLifecycleStatus,
    /// The published definition revision.
    pub definition: &'a AgentDefinitionRevision,
    /// The current settings revision, whose immediate-safety fields govern
    /// every further dispatch.
    pub settings: &'a SettingsRevision,
    /// The run's setup revision, when the run was created under one.
    pub setup: Option<&'a AgentSetupRevision>,
    /// The digest-bound checkpoint grant the run holds for the intent, when a
    /// human or authorization service has resolved a checkpoint for it. It is
    /// what satisfies a `checkpoint_required` binding or a guardrail
    /// `CheckpointRequired` disposition; without a valid grant, either gate
    /// fails closed ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
    pub checkpoint_grant: Option<&'a AgentCheckpointGrant>,
    /// The run's goal-scope delegation envelope, when the run serves one
    /// ([specification 8.1](../../../docs/plans/rakka-agent/spec.md): the
    /// goal says which environment scopes an agent may reach). Its
    /// environment narrowing binds every attempt — the immediate-safety
    /// posture — and its knowledge-space grant is the claim-append door's
    /// authority. Absent for a run with no envelope, which means no
    /// goal-scope narrowing.
    pub delegation: Option<&'a crate::delegation::AgentRunDelegationEnvelope>,
}

impl<'a> AgentAuthorityContext<'a> {
    /// The context one agent entity's durable state provides.
    #[must_use]
    pub fn for_entity(state: &'a AgentEntityState) -> Self {
        Self {
            status: state.status(),
            definition: state.definition(),
            settings: state.settings(),
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        }
    }

    /// Attaches the run's goal-scope delegation envelope, whose environment
    /// and knowledge-space narrowing bind every attempt.
    #[must_use]
    pub const fn with_delegation_envelope(
        mut self,
        envelope: &'a crate::delegation::AgentRunDelegationEnvelope,
    ) -> Self {
        self.delegation = Some(envelope);
        self
    }

    /// Attaches the run's setup revision.
    #[must_use]
    pub const fn with_setup(mut self, setup: &'a AgentSetupRevision) -> Self {
        self.setup = Some(setup);
        self
    }

    /// Attaches the checkpoint grant the run holds for the intent being
    /// authorized. The grant is revalidated against the exact intent at the
    /// checkpoint gate, so a grant bound to a different generation, target, or
    /// argument set never satisfies the gate.
    #[must_use]
    pub const fn with_checkpoint_grant(mut self, grant: &'a AgentCheckpointGrant) -> Self {
        self.checkpoint_grant = Some(grant);
        self
    }
}

/// The descriptor identity one grant binds
/// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md): descriptor
/// name, version, and schema digest).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AgentGrantDescriptor {
    /// The tool the descriptor names.
    pub tool: AgentToolId,
    /// The descriptor version the grant validated.
    pub version: AgentRevisionNumber,
    /// Canonical fingerprint of the model-visible shape the grant validated.
    pub schema_digest: AgentContentDigest,
}

/// The current authorization to execute one exact effect intent
/// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md):
/// `DispatchGrant`).
///
/// A grant is issued by [`AgentToolAuthority::authorize`] and revalidated with
/// [`AgentDispatchGrant::validate_for`] before the attempt it covers. It binds
/// the full identity of what it authorizes — tenant, goal, task, agent, run,
/// effect and generation, descriptor version and schema digest, target and
/// argument digest, safety class, the revisions it validated, capabilities,
/// and credential binding — plus an expiry and an allowed use count, so a
/// grant can never quietly outlive or outspend the decision it records. It
/// carries no resolved credential and no secret material.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AgentDispatchGrant {
    /// The run the grant covers.
    pub scope: AgentRunScope,
    /// The task the run serves.
    pub task: Option<AgentTaskId>,
    /// The goal the run contributes to.
    pub goal: Option<AgentGoalId>,
    /// The effect the grant covers.
    pub effect_id: AgentEffectId,
    /// The effect generation the grant covers.
    pub generation: AgentEffectGeneration,
    /// The descriptor identity, for a tool call.
    pub descriptor: Option<AgentGrantDescriptor>,
    /// The dispatch target, as the intent names it.
    pub target: String,
    /// Canonical fingerprint of the exact arguments the grant authorizes.
    pub argument_digest: AgentContentDigest,
    /// The safety class the grant authorizes.
    pub safety_class: AgentEffectSafetyClass,
    /// The definition revision the grant validated against.
    pub definition_revision: AgentRevisionNumber,
    /// The settings revision the grant validated against.
    pub settings_revision: AgentRevisionNumber,
    /// The setup revision the grant validated against, when the run has one.
    pub setup_revision: Option<AgentRevisionNumber>,
    /// The guardrail chain revision the grant evaluated under, when a chain is
    /// configured.
    pub guardrail_revision: Option<AgentRevisionNumber>,
    /// The scoped capabilities the grant authorizes.
    pub capabilities: BTreeSet<AgentCapabilityId>,
    /// The logical credential binding the dispatch may resolve.
    pub credential_binding: Option<AgentCredentialBindingRef>,
    /// The execution policy the dispatch is routed through.
    pub execution_policy: Option<AgentExecutionPolicyRef>,
    /// The revision of the model profile record that authorized a model
    /// call, when a catalog resolved one.
    #[serde(default)]
    pub model_profile_revision: Option<AgentRevisionNumber>,
    /// The digest of that record, for the attempt's audit trail.
    #[serde(default)]
    pub model_profile_digest: Option<AgentContentDigest>,
    /// When the grant was issued.
    pub issued_at: AgentTimestampMillis,
    /// When the grant expires.
    pub expires_at: AgentTimestampMillis,
    /// The most attempts the grant covers, aligned to the intent's bound.
    pub allowed_use_count: u32,
}

impl AgentDispatchGrant {
    /// Accepts that this grant covers the given attempt of the given intent,
    /// or fails closed
    /// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md): the
    /// dispatcher rechecks grant validity before each attempt).
    pub fn validate_for(
        &self,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentAuthorityRefusal> {
        if &self.scope != scope
            || self.effect_id != intent.effect_id
            || self.generation != intent.generation
            || self.safety_class != intent.safety.class()
        {
            return Err(AgentAuthorityRefusal::of(
                "grant-intent-mismatch",
                "the grant does not bind the intent being dispatched",
            ));
        }
        if self.argument_digest != intent.argument_digest {
            return Err(AgentAuthorityRefusal::of(
                "argument-digest-mismatch",
                "the grant binds different arguments than the intent carries",
            ));
        }
        // Strictly after: a grant is valid through its expiry instant, so a
        // grant minted and spent at the same `now` — the per-attempt derive
        // path — is never refused by its own issuance timestamp, whatever the
        // configured TTL.
        if now.as_millis() > self.expires_at.as_millis() {
            return Err(AgentAuthorityRefusal::of(
                "grant-expired",
                "the grant expired before the attempt",
            ));
        }
        if attempt > self.allowed_use_count {
            return Err(AgentAuthorityRefusal::of(
                "grant-uses-exhausted",
                "the grant's allowed use count is spent",
            ));
        }
        Ok(())
    }
}

/// One authorized dispatch: the grant, plus what the authority resolved for
/// the bounded attempt.
#[derive(Debug, Clone, PartialEq)]
pub struct AgentGrantedDispatch {
    /// The grant binding the exact intent.
    pub grant: AgentDispatchGrant,
    /// The tool call to execute, when a guardrail stage deterministically
    /// transformed the intent's arguments. `None` means the intent's own call
    /// executes unchanged. The transform re-derives identically on every
    /// attempt of the generation, because it is a pure function of the durable
    /// intent under the chain revision the grant binds.
    pub tool_call: Option<Box<AgentToolCallRequest>>,
    /// The model profile the current settings resolve for the turn.
    pub model_profile: Option<AgentModelProfileId>,
    /// The sampling parameters the current settings resolve for the turn.
    pub sampling: Option<AgentSamplingSettings>,
    /// The credential binding the selected model profile names, when the
    /// authority resolved one; the dispatcher resolves it when the intent
    /// itself carries none.
    pub model_credential_binding: Option<AgentCredentialBindingRef>,
    /// The descriptors the model may be shown for this call: registered,
    /// declared by the envelope, not revoked by the current settings, and
    /// narrowed by the run's setup when one exists.
    pub tools: Vec<AgentToolDescriptor>,
    /// Every guardrail transform applied to the call, with its reason. The
    /// dispatch pipeline surfaces these through its tracing span so an applied
    /// transform is observable, not silent.
    pub transforms: Vec<AgentGuardrailTransform>,
    /// Report-only guardrail findings. The dispatch pipeline surfaces these
    /// through its tracing span, which is what makes "recorded" true.
    pub reports: Vec<AgentGuardrailReport>,
    /// The validated checkpoint grant the attempt dispatches under, when one
    /// binds the intent. In-memory only — never persisted — it is how the
    /// human-review evaluation arm reads the resolver whose durable decision
    /// is the evidence.
    pub checkpoint: Option<Box<crate::checkpoints::AgentCheckpointGrant>>,
}

/// The lifecycle preamble's refusal of one request, or `None` when the agent's
/// lifecycle status lets it through (issue #231).
///
/// An active agent's requests all pass. A stopped agent's are refused, except
/// the two kinds a wind-down sends:
///
/// - **A workflow cancel** passes for a suspended agent and for a terminated
///   one, whether a wind-down or a fan-in's straggler chase committed it. It
///   asks work the agent was earlier authorized to start to stop, and
///   exercises no new capability against the world. Refused, it held a
///   cancelled run `Cancelling` on a child nothing told to stop: until a
///   resume, which also let the agent start new work, or, for a terminated
///   agent, for as long as the child ran.
/// - **A compensation** passes for a terminated agent, which has no later
///   chance to run it: the undo is part of clearing the work the agent
///   leaves. A suspended agent's is refused as transient, as everything else
///   is, so the dispatcher defers it until the agent resumes or is
///   terminated. A compensation acts on the world, and a person who stopped
///   the agent was promised nothing would until it resumes.
///
/// Every other request is refused: a terminated agent's definitively, with
/// the lifecycle marker ([`AgentAuthorityRefusal::agent_terminated`]), and a
/// suspended one's as transient (`agent-dispatch-suspended`), which the
/// dispatcher defers without spending an attempt.
///
/// The match on the status names every status, so a new one decides its own
/// exemptions where it is added.
fn lifecycle_refusal(
    status: AgentLifecycleStatus,
    request: &AgentRunEffectRequest,
) -> Option<AgentAuthorityRefusal> {
    let cancel = matches!(request, AgentRunEffectRequest::WorkflowCancel { .. });
    let compensation = matches!(request, AgentRunEffectRequest::Compensation { .. });
    match status {
        AgentLifecycleStatus::Active => None,
        AgentLifecycleStatus::Suspended => (!cancel).then(|| {
            AgentAuthorityRefusal::transient(
                "agent-dispatch-suspended",
                "the agent is suspended; nothing but a workflow cancel may be dispatched until \
                 it resumes",
            )
        }),
        AgentLifecycleStatus::Terminated => (!(cancel || compensation)).then(|| {
            AgentAuthorityRefusal::agent_terminated(
                "the agent is terminated; it dispatches nothing but workflow cancels and \
                 compensations",
            )
        }),
    }
}

/// The reason code that marks a dispatch refusal as the dispatch authority's
/// own lifecycle decision: the run's own agent is terminated
/// ([`AgentAuthorityRefusal::agent_terminated`], issue #231).
///
/// It rides the refusal's [`crate::failure::AgentFailureReason`], marked
/// definitive, beside the code [`AGENT_TERMINATED_CODE`]. The run keys on
/// the two together: the code alone also reaches a run from a delegation
/// whose child's agent is terminated.
pub const AGENT_LIFECYCLE_REFUSAL_REASON: &str = "agent-lifecycle";

/// A dispatch the authority refused, with a stable reason code.
///
/// `retryable` distinguishes a condition that may clear (a suspension) from a
/// decision that will not (an undeclared tool, a revocation, a digest
/// mismatch). The dispatch layer defers the former without spending an
/// attempt: only the ticket's fleet entry is rescheduled, so the ticket is
/// claimed again once the condition may have cleared. It settles the effect
/// as failed for the latter, or parks it `Indeterminate` when an earlier
/// attempt of the generation may have reached the target. Either way the
/// call stays undispatchable now, which is what
/// [specification 18](../../../docs/plans/rakka-agent/spec.md) scenario 54
/// requires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AgentAuthorityRefusal {
    /// Stable machine-readable reason code: the pipeline's.
    pub code: String,
    /// Human-readable detail.
    pub message: String,
    /// Whether the refusing condition may clear without a new definition,
    /// setup, or reconfiguration.
    pub retryable: bool,
    /// Which decision refused, when one party decided: a guardrail's stage
    /// and reason code, or the authority's own lifecycle marker
    /// ([`AGENT_LIFECYCLE_REFUSAL_REASON`]). It reaches the failed effect's
    /// outcome and the run's records beside `code`; the message does not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<crate::failure::AgentFailureReason>,
}

impl AgentAuthorityRefusal {
    /// A definitive refusal.
    #[must_use]
    pub fn of(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable: false,
            reason: None,
        }
    }

    /// A refusal whose condition may clear.
    #[must_use]
    pub fn transient(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable: true,
            reason: None,
        }
    }

    /// The refusal of a dispatch because the run's own agent is terminated:
    /// definitive, under [`AGENT_TERMINATED_CODE`], and marked as the dispatch
    /// authority's own lifecycle decision by its reason,
    /// [`AGENT_LIFECYCLE_REFUSAL_REASON`] (issue #231).
    ///
    /// The run reads the marker together with the code: a run whose dispatch
    /// is refused with both winds down as a cancel, under the reason
    /// `agent-terminated`, instead of failing on the effect. The code alone
    /// does not say whose agent: a delegation whose child's creation was
    /// refused because the child's agent is terminated reaches the parent
    /// under the same code, with no marker, and stays a failed delegation. A
    /// custom [`crate::dispatch::AgentDispatchAuthority`] refuses a terminated
    /// agent through this constructor too, which carries both, so its runs
    /// wind down the same way; a refusal with the code and no marker fails
    /// the run as before.
    #[must_use]
    pub fn agent_terminated(message: impl Into<String>) -> Self {
        Self {
            code: AGENT_TERMINATED_CODE.to_string(),
            message: message.into(),
            retryable: false,
            reason: Some(crate::failure::AgentFailureReason::definitive(
                AGENT_LIFECYCLE_REFUSAL_REASON,
            )),
        }
    }

    /// Names the decision that refused.
    #[must_use]
    pub fn with_reason(mut self, reason: Option<crate::failure::AgentFailureReason>) -> Self {
        self.reason = reason;
        self
    }
}

impl Display for AgentAuthorityRefusal {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "dispatch refused ({}): {}", self.code, self.message)
    }
}

/// Routes an effect's execution-policy reference onto an executor the
/// application trusts for it
/// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md)).
///
/// Rakka persists the reference on the intent, carries it on the dispatch
/// ticket, and enforces here that an effect carrying one is only executed by a
/// worker the application accepted for that trust class. The worker pool,
/// Kubernetes RBAC, network policy, credential issuer, and sandbox behind the
/// reference are application-owned.
pub trait AgentExecutionPolicyRouter: Send + Sync {
    /// Whether the current executor may run effects of the given policy class.
    fn accepts(&self, policy: &AgentExecutionPolicyRef) -> bool;
}

/// The authority that turns a durable effect intent into a dispatch grant, or
/// refuses it with a stable reason
/// ([specification 11.8](../../../docs/plans/rakka-agent/spec.md),
/// [16](../../../docs/plans/rakka-agent/spec.md)).
///
/// Evaluation is pure: everything it reads arrives as arguments — the agent's
/// durable authority context, the run scope, and the intent — so the caller
/// (the dispatch pipeline) decides *when* the durable state is read, and this
/// type decides only what it means. The checks are ordered so a refusal's
/// reason code names the *first* authority layer that failed.
#[derive(Clone)]
pub struct AgentToolAuthority {
    registry: AgentToolRegistry,
    guardrails: Option<AgentGuardrailChain>,
    /// Whether a deployment attested that its retrieval bundle evaluates the
    /// memory-ingress boundary under this authority's own declared chain.
    memory_ingress_attested: bool,
    /// Whether a deployment attested that its A2A surface evaluates the
    /// ingress and egress boundaries under this authority's own declared
    /// chain.
    a2a_attested: bool,
    execution_router: Option<Arc<dyn AgentExecutionPolicyRouter>>,
    /// The trust class every effect Rakka itself commits runs under, when the
    /// deployment requires each intent to name one. `Some` *is* strict mode:
    /// one declaration drives both the gate and the specs that satisfy it, so
    /// the two cannot drift apart.
    substrate_execution_policy: Option<AgentExecutionPolicyRef>,
    /// The deployment's model profile catalog, when one is installed; without
    /// it a profile is an opaque approved id, as before.
    model_profiles: Option<Arc<dyn AgentModelProfileCatalog>>,
    grant_ttl_ms: u64,
}

/// What the `ToolResponse` boundary decided about one executed tool's result.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AgentToolResponseReview {
    /// The content the run receives: the result unchanged, or the chain's
    /// deterministic transform of it.
    pub content: AgentTaskContent,
    /// Whether a stage replaced the content.
    pub transformed: bool,
    /// Every transform applied, with its reason, for the dispatch trace.
    pub transforms: Vec<AgentGuardrailTransform>,
    /// Every report-only finding, for the dispatch trace.
    pub reports: Vec<AgentGuardrailReport>,
}

impl AgentToolResponseReview {
    /// A review that changed nothing: no chain is configured, or every stage
    /// allowed the result.
    #[must_use]
    pub fn unchanged(content: AgentTaskContent) -> Self {
        Self {
            content,
            transformed: false,
            transforms: Vec::new(),
            reports: Vec::new(),
        }
    }
}

/// What the `ModelResponse` boundary decided about one model turn.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AgentModelResponseReview {
    /// The turn the run records: the model's unchanged, or the chain's
    /// deterministic transform of it.
    pub turn: AgentModelTurn,
    /// Whether a stage replaced the turn.
    pub transformed: bool,
    /// Every transform applied, with its reason, for the dispatch trace.
    pub transforms: Vec<AgentGuardrailTransform>,
    /// Every report-only finding, for the dispatch trace.
    pub reports: Vec<AgentGuardrailReport>,
}

impl AgentModelResponseReview {
    /// A review that changed nothing: no chain is configured, or every stage
    /// allowed the turn.
    #[must_use]
    pub fn unchanged(turn: AgentModelTurn) -> Self {
        Self {
            turn,
            transformed: false,
            transforms: Vec::new(),
            reports: Vec::new(),
        }
    }
}

impl AgentToolAuthority {
    /// Evaluates one executed tool's result at
    /// [`AgentGuardrailBoundary::ToolResponse`], before the result becomes
    /// durable anywhere.
    ///
    /// The tool already ran, so the boundary decides what the *run* receives,
    /// never whether the tool executes: a blocked result is a determinate
    /// failure of an effect that did run (`guardrail-blocked`), delivered once
    /// and never retried, and a transformed result is what is delivered — so
    /// a redelivery carries the same content and no retry re-evaluates
    /// ([specification 16](../../../docs/plans/rakka-agent/spec.md): a
    /// transformation is deterministic under a recorded revision, and the
    /// accepted transformed input is reused). Nothing a stage blocks reaches
    /// the run, its session memory, or a later context snapshot, which is the
    /// poisoning surface this boundary exists to close.
    ///
    /// The content evaluated is the inline value, or the artifact reference
    /// for reference content — the memory-ingress precedent. A transform is
    /// honoured for inline content only, bounded at
    /// [`AGENT_TOOL_RESULT_MAX_BYTES`]; a transform of reference content is
    /// refused (`guardrail-transform-unsupported`), since replacing a
    /// reference would fabricate an artifact. `RequireCheckpoint` fails closed
    /// (`checkpoint-required`): no checkpoint can gate a response that already
    /// exists, and a stage wanting a human on tool output should block and
    /// report instead.
    ///
    /// # Errors
    ///
    /// The refusal the disposition maps to, with the stable code.
    pub fn review_tool_response(
        &self,
        scope: &AgentRunScope,
        tool: Option<&AgentToolId>,
        content: AgentTaskContent,
    ) -> Result<AgentToolResponseReview, AgentAuthorityRefusal> {
        let Some(chain) = &self.guardrails else {
            return Ok(AgentToolResponseReview::unchanged(content));
        };
        let value = match content.inline_value() {
            Some(value) => value.clone(),
            None => match content.artifact_ref() {
                Some(artifact) => serde_json::to_value(artifact).map_err(|error| {
                    AgentAuthorityRefusal::of(
                        "guardrail-content-unencodable",
                        format!("the tool result's artifact reference does not encode: {error}"),
                    )
                })?,
                None => {
                    return Err(AgentAuthorityRefusal::of(
                        "guardrail-content-unencodable",
                        "the tool result carries neither an inline value nor an artifact \
                         reference",
                    ))
                }
            },
        };
        let mut guardrail_context =
            AgentGuardrailContext::new(AgentGuardrailBoundary::ToolResponse, scope);
        if let Some(tool) = tool {
            guardrail_context = guardrail_context.with_tool(tool);
        }
        let decision =
            chain.evaluate_bounded(&guardrail_context, &value, AGENT_TOOL_RESULT_MAX_BYTES);
        refuse_guardrail_disposition(&decision.disposition, "the tool response", false)?;
        let mut review = AgentToolResponseReview::unchanged(content);
        review.transforms = decision.transforms;
        review.reports = decision.reports;
        if decision.transformed {
            if review.content.inline_value().is_none() {
                return Err(AgentAuthorityRefusal::of(
                    "guardrail-transform-unsupported",
                    "a guardrail stage transformed a tool result held behind an artifact \
                     reference; a reference cannot be rewritten into inline content",
                ));
            }
            review.content = AgentTaskContent::inline(decision.content).map_err(|error| {
                AgentAuthorityRefusal::of(
                    "guardrail-transform-invalid",
                    format!("the transformed tool result is not a bounded inline result: {error}"),
                )
            })?;
            review.transformed = true;
        }
        Ok(review)
    }

    /// Evaluates one model turn at [`AgentGuardrailBoundary::ModelResponse`],
    /// before the turn becomes durable anywhere.
    ///
    /// The model already answered, so the boundary decides what the *run*
    /// records, never whether the model is called: a blocked turn is a
    /// determinate failure of an effect that did run (`guardrail-blocked`),
    /// delivered once and never retried, and a transformed turn is what the
    /// run commits — so its session-memory entry and every later context
    /// snapshot hold the transformed text. This is the `ToolResponse`
    /// precedent ([`Self::review_tool_response`]) applied to the other
    /// response boundary.
    ///
    /// The content evaluated is the turn's own serialization, bounded at
    /// [`AGENT_MODEL_TURN_MAX_BYTES`]. A transform is decoded through the
    /// turn's validating deserializer and refused (`guardrail-transform-invalid`)
    /// when it does not form a bounded turn, when it rewrites the schema
    /// version, adapter version, model profile, usage, response model, or
    /// finish reason the provider reported, when it carries a tool call under
    /// a call id the model did not produce, or when it carries two tool calls
    /// under one call id; a stage
    /// may rewrite text, drop, reorder, or rewrite the model's own tool calls,
    /// and rewrite an inline proposal. A stage may drop the proposal. A
    /// transform that adds a proposal to a turn that made none is refused
    /// (`guardrail-transform-invalid`), and one that changes the proposal's
    /// form — inline to artifact reference, reference to inline — or any
    /// field of a reference is refused (`guardrail-transform-unsupported`),
    /// the `ToolResponse` precedent that a reference cannot be rewritten: a
    /// reference survives a transform only whole. `RequireCheckpoint` fails closed
    /// (`checkpoint-required`): no checkpoint can gate a response that
    /// already exists.
    ///
    /// # Errors
    ///
    /// The refusal the disposition maps to, with the stable code.
    pub fn review_model_response(
        &self,
        scope: &AgentRunScope,
        turn: AgentModelTurn,
    ) -> Result<AgentModelResponseReview, AgentAuthorityRefusal> {
        let Some(chain) = &self.guardrails else {
            return Ok(AgentModelResponseReview::unchanged(turn));
        };
        let value = serde_json::to_value(&turn).map_err(|error| {
            AgentAuthorityRefusal::of(
                "guardrail-content-unencodable",
                format!("the model turn does not encode: {error}"),
            )
        })?;
        let guardrail_context =
            AgentGuardrailContext::new(AgentGuardrailBoundary::ModelResponse, scope);
        let decision =
            chain.evaluate_bounded(&guardrail_context, &value, AGENT_MODEL_TURN_MAX_BYTES);
        refuse_guardrail_disposition(&decision.disposition, "the model response", false)?;
        let mut review = AgentModelResponseReview::unchanged(turn);
        review.transforms = decision.transforms;
        review.reports = decision.reports;
        if decision.transformed {
            let transformed: AgentModelTurn =
                serde_json::from_value(decision.content).map_err(|error| {
                    AgentAuthorityRefusal::of(
                        "guardrail-transform-invalid",
                        format!("the transformed model turn is not a bounded turn: {error}"),
                    )
                })?;
            transformed.validate().map_err(|error| {
                AgentAuthorityRefusal::of(
                    "guardrail-transform-invalid",
                    format!("the transformed model turn is out of bounds: {error}"),
                )
            })?;
            // The schema version is provenance a stage can reach: it is a
            // private field, so nothing but `AgentModelTurn::new` sets it in
            // Rust, but it round-trips through the shadow record as a required
            // field and `validate` does not check it — so a stage editing JSON
            // could bump the turn into a version it was never written under,
            // which the N+1 acceptance window would admit.
            if crate::schema::VersionedAgentRecord::schema_version(&transformed)
                != crate::schema::VersionedAgentRecord::schema_version(&review.turn)
                || transformed.adapter_version != review.turn.adapter_version
                || transformed.model_profile != review.turn.model_profile
                || transformed.usage != review.turn.usage
                || transformed.response_model != review.turn.response_model
                || transformed.finish_reason != review.turn.finish_reason
            {
                return Err(AgentAuthorityRefusal::of(
                    "guardrail-transform-invalid",
                    "a guardrail transform may rewrite a turn's text, tool calls, and proposal; \
                     it may not rewrite its schema version, adapter version, model profile, \
                     usage, response model, or finish reason",
                ));
            }
            let invented = transformed.tool_calls.iter().any(|call| {
                !review
                    .turn
                    .tool_calls
                    .iter()
                    .any(|original| original.call_id == call.call_id)
            });
            if invented {
                return Err(AgentAuthorityRefusal::of(
                    "guardrail-transform-invalid",
                    "a guardrail transform may drop or rewrite a tool call the model made; it \
                     may not add one under a call id the model did not produce",
                ));
            }
            // A call id is the dispatch identity of the call it names, so two
            // calls sharing one is not a rewrite of the model's call but a
            // second call smuggled under its name. Dropping and reordering
            // calls stay permitted.
            let mut seen = BTreeSet::new();
            if transformed
                .tool_calls
                .iter()
                .any(|call| !seen.insert(&call.call_id))
            {
                return Err(AgentAuthorityRefusal::of(
                    "guardrail-transform-invalid",
                    "a guardrail transform may not carry two tool calls under one call id",
                ));
            }
            // The proposal is the model's, and a stage may only make it say
            // less. It may rewrite an inline proposal or drop any proposal.
            // It may not add one where the model proposed nothing — that is
            // an invented task result, the twin of an invented tool call. And
            // a reference is not a stage's to write at all, for the reason a
            // reference-held tool result cannot be rewritten
            // ([`Self::review_tool_response`]): it names an immutable
            // artifact the run never loads here, so turning an inline
            // proposal into one fabricates an artifact, turning one into
            // inline invents the bytes it stood for, and changing any field
            // of one — its `uri` and `checksum` are what the task
            // fingerprints — proposes content nothing in this turn produced.
            // A reference survives a transform only whole.
            match (&review.turn.proposal, &transformed.proposal) {
                (None, Some(_)) => {
                    return Err(AgentAuthorityRefusal::of(
                        "guardrail-transform-invalid",
                        "a guardrail transform may rewrite or drop the proposal the model made; \
                         it may not add one to a turn that proposed nothing",
                    ));
                }
                (Some(original), Some(proposal))
                    if original.artifact_ref() != proposal.artifact_ref() =>
                {
                    return Err(AgentAuthorityRefusal::of(
                        "guardrail-transform-unsupported",
                        "a guardrail transform may rewrite an inline proposal; it may not change \
                         the proposal's form between inline and an artifact reference, nor \
                         change any field of a reference",
                    ));
                }
                _ => {}
            }
            review.turn = transformed;
            review.transformed = true;
        }
        Ok(review)
    }

    /// An authority over the given registry, with no guardrail chain and no
    /// execution-policy router.
    #[must_use]
    pub fn new(registry: AgentToolRegistry) -> Self {
        Self {
            registry,
            guardrails: None,
            memory_ingress_attested: false,
            a2a_attested: false,
            execution_router: None,
            substrate_execution_policy: None,
            model_profiles: None,
            grant_ttl_ms: AGENT_DISPATCH_GRANT_DEFAULT_TTL_MS,
        }
    }

    /// The same authority over another registry.
    ///
    /// A deployment that learns what a tool *is* after the authority was
    /// configured — a remote MCP server's tool list is discovered, not
    /// declared in the binary — widens the registry this way rather than
    /// rebuilding the authority, which would silently drop its guardrail
    /// chain, attestations, router, and grant policy. Widening authorizes
    /// nothing on its own: a registered tool still needs the envelope to
    /// declare it and every dispatch still needs a grant.
    #[must_use]
    pub fn with_registry(mut self, registry: AgentToolRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Uses the deployment's guardrail chain.
    ///
    /// Replacing the chain clears any memory-ingress and A2A attestation: an
    /// attestation is about a *particular* declared chain, and a new one has
    /// not been checked against the retrieval bundle or the A2A surface.
    #[must_use]
    pub fn with_guardrails(mut self, chain: AgentGuardrailChain) -> Self {
        self.guardrails = Some(chain);
        self.memory_ingress_attested = false;
        self.a2a_attested = false;
        self
    }

    /// Attests that the run memory this deployment assembles through
    /// evaluates the memory-ingress boundary under the *same declared chain*
    /// this authority carries.
    ///
    /// The two enforcement points are structurally separate — the authority
    /// evaluates model and tool requests before dispatch, the run memory's
    /// retrieval bundle evaluates retrieved memory during snapshot assembly —
    /// and neither can see the other's chain at dispatch. So the deployment
    /// that wires both says so here, and the claim is *checked* rather than
    /// taken: the two [`AgentGuardrailChain::declaration_digest`]s must agree,
    /// which catches a drifted revision and an empty bundle chain alike.
    ///
    /// It takes the [`AgentRunMemory`] rather than a bare
    /// [`crate::retrieval::AgentMemoryRetrieval`], and that is the whole
    /// point: the object attested must be the object the run assembles
    /// through. Checking a bundle handed in for the occasion proves a
    /// deployment *owns* a matching chain somewhere, not that the run will
    /// ever evaluate it — a bundle attested and then not installed, or
    /// installed alongside a different one, satisfied the check and ran no
    /// ingress stage at all. Passing the memory narrows the mistake to one a
    /// deployment has to work at: building a second `AgentRunMemory` for the
    /// run entity. Since the type is `Clone` and cheap, the natural shape is
    /// one value, attested here and handed to the run.
    ///
    /// A memory carrying no retrieval bundle is refused rather than treated as
    /// an empty chain: nothing would evaluate the boundary, which is the
    /// condition this attestation exists to rule out.
    ///
    /// The attestation covers **every** retrieval bundle the memory carries:
    /// the private one ([`AgentRunMemory::with_retrieval`]) and the communal
    /// one ([`AgentRunMemory::with_communal_retrieval`]). Each evaluates the
    /// memory-ingress boundary over its own tier, so each must declare this
    /// authority's chain; one that differs is refused even beside one that
    /// matches. A memory with only a communal bundle can attest.
    ///
    /// Use [`Self::attests`] to re-check a memory assembled separately.
    ///
    /// Without this attestation the authority does not count `MemoryIngress`
    /// among the boundaries it evaluates, so an envelope requiring a
    /// memory-ingress-only stage refuses dispatch with the existing
    /// `guardrail-stage-unevaluated`. A deployment that simply forgets to
    /// attest therefore fails closed rather than silently losing the
    /// protection ([specification 16](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// # Errors
    ///
    /// [`AgentGuardrailError::ChainMismatch`] (`guardrail-chain-mismatch`)
    /// when any bundle's declaration differs from this authority's, when this
    /// authority carries no chain at all, or when the memory carries no
    /// retrieval bundle of either tier. The refusal
    /// lands at wiring time, so a misconfigured deployment fails at startup
    /// rather than at its first tool call.
    pub fn with_memory_ingress(
        mut self,
        memory: &AgentRunMemory,
    ) -> Result<Self, AgentGuardrailError> {
        let installed = Self::declared_by(memory);
        let mine = self.declared_chain();
        // Every bundle present must declare this authority's own chain, and
        // at least one must be present. The refusal reports the first bundle
        // that differs, or no bundle at all.
        let differing = installed
            .iter()
            .find(|declared| Some(*declared) != mine.as_ref());
        if installed.is_empty() || mine.is_none() || differing.is_some() {
            return Err(AgentGuardrailError::ChainMismatch {
                authority: mine,
                retrieval: differing.or(installed.first()).cloned(),
            });
        }
        self.memory_ingress_attested = true;
        Ok(self)
    }

    /// Whether this authority's attestation holds for the given run memory.
    ///
    /// The attestation is checked once, at wiring time, against the memory it
    /// was shown. A deployment that assembles its run memory somewhere else —
    /// a second construction, a reload, a refactor — can re-check it here
    /// rather than assume, and an assertion in a deployment's own startup
    /// path is the cheapest place to catch a bundle that drifted from the
    /// chain the dispatch gate enforces.
    ///
    /// `false` when this authority never attested, when it carries no chain,
    /// when the memory carries no bundle of either tier, or when any bundle's
    /// declaration differs from this authority's.
    #[must_use]
    pub fn attests(&self, memory: &AgentRunMemory) -> bool {
        if !self.memory_ingress_attested {
            return false;
        }
        let Some(mine) = self.declared_chain() else {
            return false;
        };
        let installed = Self::declared_by(memory);
        !installed.is_empty() && installed.iter().all(|declared| *declared == mine)
    }

    /// Attests that the A2A surface this deployment serves evaluates the
    /// ingress and egress boundaries under the *same declared chain* this
    /// authority carries.
    ///
    /// The surface hands over its chain's declaration digest
    /// (`RakkaAgentA2AService::ingress_guardrail_declaration` in
    /// `rakka-a2a`); the comparison is the same declaration comparison
    /// [`Self::with_memory_ingress`] makes, for the same reason. Unattested,
    /// the authority does not count either A2A boundary, so an envelope
    /// requiring a stage bound only there refuses dispatch with
    /// `guardrail-stage-unevaluated`.
    ///
    /// # Errors
    ///
    /// [`AgentGuardrailError::A2aChainMismatch`] (`guardrail-chain-mismatch`)
    /// when the declarations differ or this authority carries no chain.
    pub fn with_a2a_guardrails(
        mut self,
        declaration: AgentContentDigest,
    ) -> Result<Self, AgentGuardrailError> {
        let mine = self.declared_chain();
        if mine.as_ref() != Some(&declaration) {
            return Err(AgentGuardrailError::A2aChainMismatch {
                authority: mine,
                surface: declaration,
            });
        }
        self.a2a_attested = true;
        Ok(self)
    }

    /// Installs the deployment's model profile catalog.
    ///
    /// With a catalog, [`Self::authorize`] resolves the selected profile's
    /// record for a model call: an unknown id refuses `model-profile-unknown`;
    /// the record's credential binding passes the same envelope and revocation
    /// checks a tool's binding does and is put on the grant, so the dispatcher
    /// resolves it inside the attempt with no new path; the record's revision
    /// and digest are recorded on the grant; and the record's binding, like a
    /// binding the intent itself names, requires the effect's own
    /// `timeout_ms`.
    ///
    /// That last rule holds with or without a catalog: a model call that
    /// resolves any credential and carries no `timeout_ms` is refused
    /// `model-timeout-unset`, because the resolver's only deadline input is
    /// the effect's own timeout
    /// ([Phase 7 design 4.2](../../../docs/superpowers/specs/2026-09-19-phase7-agent-surface-parity-design.md)).
    #[must_use]
    pub fn with_model_profiles(mut self, catalog: Arc<dyn AgentModelProfileCatalog>) -> Self {
        self.model_profiles = Some(catalog);
        self
    }

    /// Whether this authority has attested an A2A surface whose chain
    /// declaration is `declaration`.
    #[must_use]
    pub fn attests_a2a(&self, declaration: &AgentContentDigest) -> bool {
        self.a2a_attested && self.declared_chain().as_ref() == Some(declaration)
    }

    /// This authority's own chain declaration, when it carries a chain.
    fn declared_chain(&self) -> Option<AgentContentDigest> {
        self.guardrails
            .as_ref()
            .map(AgentGuardrailChain::declaration_digest)
    }

    /// The chain declaration of every retrieval bundle the run memory
    /// carries: the private bundle's, then the communal bundle's. Empty when
    /// the memory carries neither.
    ///
    /// Both bundles evaluate the memory-ingress boundary, each over its own
    /// tier, so the boundary is covered only when every one of them runs the
    /// chain the dispatch gate enforces. A memory with one matching bundle
    /// and one that differs would otherwise attest a stage that half of what
    /// reaches the model never passed.
    fn declared_by(memory: &AgentRunMemory) -> Vec<AgentContentDigest> {
        let private = memory
            .retrieval()
            .map(|retrieval| retrieval.guardrails().declaration_digest());
        let communal = memory
            .communal_retrieval()
            .map(|communal| communal.guardrails().declaration_digest());
        private.into_iter().chain(communal).collect()
    }

    /// The boundaries this authority's coverage check treats as evaluated.
    ///
    /// One of four sets, depending on what this authority has attested:
    /// [`AGENT_AUTHORITY_EVALUATED_GUARDRAIL_BOUNDARIES`] with neither
    /// attestation, [`AGENT_MEMORY_ATTESTED_GUARDRAIL_BOUNDARIES`] with only
    /// [`Self::with_memory_ingress`], [`AGENT_A2A_ATTESTED_GUARDRAIL_BOUNDARIES`]
    /// with only [`Self::with_a2a_guardrails`], and
    /// [`AGENT_EVALUATED_GUARDRAIL_BOUNDARIES`] with both.
    #[must_use]
    pub fn evaluated_boundaries(&self) -> &'static [AgentGuardrailBoundary] {
        match (self.memory_ingress_attested, self.a2a_attested) {
            (false, false) => &AGENT_AUTHORITY_EVALUATED_GUARDRAIL_BOUNDARIES,
            (true, false) => &AGENT_MEMORY_ATTESTED_GUARDRAIL_BOUNDARIES,
            (false, true) => &AGENT_A2A_ATTESTED_GUARDRAIL_BOUNDARIES,
            (true, true) => &AGENT_EVALUATED_GUARDRAIL_BOUNDARIES,
        }
    }

    /// Routes execution-policy references through the given router.
    #[must_use]
    pub fn with_execution_router(mut self, router: Arc<dyn AgentExecutionPolicyRouter>) -> Self {
        self.execution_router = Some(router);
        self
    }

    /// Refuses any intent that carries no execution-policy reference, and
    /// names the class the substrate's own effects carry.
    ///
    /// Off by default, because
    /// [specification 11.8](../../../docs/plans/rakka-agent/spec.md) says an
    /// intent *SHOULD* carry one and most deployments have a single trust
    /// class, for which unclassified is the honest description.
    ///
    /// A deployment that *claims* workload isolation cannot have unclassified
    /// effects, though — an intent naming no class runs on whichever worker
    /// claims it, which is exactly the shared universally-privileged worker
    /// [specification 16](../../../docs/plans/rakka-agent/spec.md) forbids
    /// claiming isolation from. This is the switch that makes the claim
    /// checkable rather than asserted.
    ///
    /// The requirement is deliberately universal. A model call, a
    /// compensation, an A2A send and a workflow start all reach a worker
    /// exactly as a tool call does, so exempting them would relocate the hole
    /// rather than close it — but only a *tool* intent carries a class of its
    /// own, projected from its [`AgentToolBinding`] declaration. `substrate`
    /// is therefore mandatory: it is the class stamped on every effect Rakka
    /// itself commits, and [`Self::effect_policies`] applies it, so the gate
    /// and the specs that satisfy it derive from this one declaration.
    ///
    /// A deployment that assembles [`crate::effect::AgentEffectPolicies`] by
    /// hand must apply
    /// [`crate::effect::AgentEffectPolicies::with_substrate_execution_policy`]
    /// itself, or its very first model call is refused
    /// `execution-policy-required` — the refusal names the knob. The
    /// configured router must accept `substrate`, and some worker must serve
    /// it, or the substrate has been classified onto a class nothing runs.
    #[must_use]
    pub fn with_required_execution_policy(mut self, substrate: AgentExecutionPolicyRef) -> Self {
        self.substrate_execution_policy = Some(substrate);
        self
    }

    /// Sets how long an issued grant stays valid.
    #[must_use]
    pub const fn with_grant_ttl_ms(mut self, ttl_ms: u64) -> Self {
        self.grant_ttl_ms = ttl_ms;
        self
    }

    /// The registry this authority answers from.
    #[must_use]
    pub const fn registry(&self) -> &AgentToolRegistry {
        &self.registry
    }

    /// The commit-time effect policies this authority's configuration
    /// projects: the registry's bindings, pinned to the configured guardrail
    /// chain's revision, and — under
    /// [`Self::with_required_execution_policy`] — stamped with the trust
    /// class the substrate's own effects run under.
    ///
    /// Wire the run entity with *this* projection rather than
    /// [`AgentToolRegistry::effect_policies`] whenever a chain or a required
    /// execution policy is configured. The guardrail pin it stamps on every
    /// committed intent is what the dispatch pipeline holds guardrail
    /// transforms deterministic against, so one external idempotency key can
    /// never carry two differently transformed payloads across a chain
    /// change; and the substrate class is what makes the requirement this
    /// same authority enforces satisfiable at all.
    pub fn effect_policies(&self) -> AgentEffectResult<crate::effect::AgentEffectPolicies> {
        let mut policies = self.registry.effect_policies()?;
        if let Some(chain) = &self.guardrails {
            policies = policies.with_guardrail_revision(chain.revision());
        }
        if let Some(substrate) = &self.substrate_execution_policy {
            policies = policies.with_substrate_execution_policy(substrate.clone());
        }
        Ok(policies)
    }

    /// Authorizes one dispatch attempt of one effect intent, or refuses it.
    ///
    /// This runs before every attempt's durable `Started`, so an
    /// immediate-safety settings change — a revoked tool or credential, a
    /// suspension — is honored before any further dispatch
    /// ([specification 7.2](../../../docs/plans/rakka-agent/spec.md)), and the
    /// setup/settings envelope of slice 1.2 is enforced where it finally
    /// matters ([specification 7.3](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// A stopped agent's lifecycle refuses every request but the two a
    /// wind-down sends (issue #231). A workflow cancel passes for a suspended
    /// or a terminated agent, and a compensation for a terminated one; a
    /// suspended agent's compensation is refused as transient, so it waits
    /// for a resume or a terminate. A terminated agent's refusal is
    /// [`AgentAuthorityRefusal::agent_terminated`]. Every check after the
    /// lifecycle one applies to the two that pass, as to any request.
    ///
    /// `attempt` is the 1-based attempt number the dispatch pipeline is about
    /// to make: a checkpoint grant's allowed use count is enforced against it,
    /// so a spent grant does not cover a retry
    /// ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
    #[allow(clippy::too_many_arguments)]
    pub fn authorize(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        // Immediate safety first: a stopped agent dispatches nothing but the
        // workflow cancels and, once terminated, the compensations a
        // wind-down sends (`lifecycle_refusal`, issue #231). The terminated
        // agent's refusal carries the lifecycle marker its run winds down
        // on. Every check below still applies to the two that pass.
        if let Some(refusal) = lifecycle_refusal(context.status, &intent.request) {
            return Err(refusal);
        }

        // The third immediate-safety settings field: a guardrail-policy
        // selection is honored the same way a revocation is — the very next
        // dispatch attempt refuses unless the deployed chain provably
        // implements the selected policy.
        self.check_guardrail_policy(context)?;

        // The grant binds the exact intent, so the intent must be internally
        // consistent before anything else is decided about it.
        let recomputed = intent.request.argument_digest().map_err(|error| {
            AgentAuthorityRefusal::of("argument-digest-mismatch", error.to_string())
        })?;
        if recomputed != intent.argument_digest {
            return Err(AgentAuthorityRefusal::of(
                "argument-digest-mismatch",
                "the intent's recorded argument digest does not match its arguments",
            ));
        }

        match &intent.request {
            AgentRunEffectRequest::Tool { call } => {
                self.authorize_tool(context, scope, task, goal, intent, call, attempt, now)
            }
            AgentRunEffectRequest::Model { .. } => {
                self.authorize_model(context, scope, task, goal, intent, attempt, now)
            }
            AgentRunEffectRequest::Compensation { .. } => {
                self.authorize_compensation(context, scope, task, goal, intent, now)
            }
            AgentRunEffectRequest::MemoryPromotion { .. } => {
                self.authorize_memory_promotion(context, scope, task, goal, intent, now)
            }
            AgentRunEffectRequest::Evaluation { evaluation } => self.authorize_goal_evaluation(
                context, scope, task, goal, intent, evaluation, attempt, now,
            ),
            AgentRunEffectRequest::A2aSend { .. } => {
                self.authorize_a2a_send(context, scope, task, goal, intent, now)
            }
            AgentRunEffectRequest::A2aHandoff { .. } => {
                self.authorize_a2a_handoff(context, scope, task, goal, intent, now)
            }
            AgentRunEffectRequest::WorkflowStart { invocation } => {
                self.authorize_workflow_start(context, scope, task, goal, intent, invocation, now)
            }
            AgentRunEffectRequest::WorkflowCancel { invocation, .. } => {
                self.authorize_workflow_cancel(context, scope, task, goal, intent, invocation, now)
            }
            AgentRunEffectRequest::ClaimAppend { append, .. } => {
                self.authorize_claim_append(context, scope, task, goal, intent, append, now)
            }
        }
    }

    /// Evaluates the checkpoint grant the context carries against the exact
    /// intent, before any gate consults it.
    ///
    /// Returns whether a valid grant is present, and — when a grant is present
    /// but does not bind the intent — the specific refusal that invalidated it
    /// (a changed argument digest, a superseded generation, an expired or
    /// spent grant). A gate that requires a checkpoint surfaces that specific
    /// refusal rather than the generic `checkpoint-required`, so an operator
    /// sees *why* a once-valid approval no longer binds
    /// ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
    fn evaluate_checkpoint_grant(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        intent: &AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> (bool, Option<AgentAuthorityRefusal>) {
        match context.checkpoint_grant {
            None => (false, None),
            // The grant is revalidated against the attempt the pipeline is
            // about to make, so its allowed use count bounds retries: a grant
            // that covers one attempt does not cover the second.
            Some(grant) => match grant.validate_for(scope, intent, attempt, now) {
                Ok(()) => (true, None),
                Err(error) => (
                    false,
                    Some(AgentAuthorityRefusal::of(error.code(), error.to_string())),
                ),
            },
        }
    }

    /// The tool half of [`Self::authorize`]: binding, envelope, immediate
    /// safety, credential, execution policy, checkpoint, and guardrails, in
    /// that order.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn authorize_tool(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        call: &AgentToolCallRequest,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        // Layer 2, the binding: the deployment must have registered the tool.
        let Some(binding) = self.registry.binding(&call.tool) else {
            return Err(AgentAuthorityRefusal::of(
                "tool-binding-missing",
                format!(
                    "the tool {} is not registered for this deployment",
                    call.tool
                ),
            ));
        };
        // A coordination tool is never a generic tool: its calls exist only
        // as the loop's delegation interception, which converts them into
        // durable records and outbound A2A effects before dispatch. A generic
        // `Tool` intent naming one means the run was not wired for the
        // coordination the registry declares — defense in depth behind the
        // structural guarantee that model output cannot construct a peer
        // send ([specification 14.4](../../../docs/plans/rakka-agent/spec.md)).
        if binding.descriptor().kind == AgentToolKind::AgentCoordination {
            return Err(AgentAuthorityRefusal::of(
                "coordination-tool-not-intercepted",
                format!(
                    "the coordination tool {} reached generic dispatch; wire the run entity's \
                     delegation configuration so the loop intercepts it",
                    call.tool
                ),
            ));
        }
        // The same discipline for a workflow tool: its calls exist only as
        // the loop's workflow interception, which converts them into durable
        // invocation records and start effects before dispatch
        // ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)). A
        // kind-`Workflow` registration is model-visible toolset projection,
        // never a generic dispatch path.
        if binding.descriptor().kind == AgentToolKind::Workflow {
            return Err(AgentAuthorityRefusal::of(
                "workflow-tool-requires-interception",
                format!(
                    "the workflow tool {} reached generic dispatch; wire the run entity's \
                     workflow-tool configuration so the loop intercepts it",
                    call.tool
                ),
            ));
        }

        // The definition must declare the tool, and the run's setup — a
        // narrowing — must not have excluded it. Checking both fails closed
        // when a later definition revision narrowed after the setup was
        // validated.
        let Some(declared) = context.definition.envelope().tools.get(&call.tool) else {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::Tool.as_label(),
                format!("the tool {} is not declared by the definition", call.tool),
            ));
        };
        if let Some(setup) = context.setup {
            if !setup.envelope().tools.contains_key(&call.tool) {
                return Err(AgentAuthorityRefusal::of(
                    "setup-excludes-tool",
                    format!("the run's setup does not select the tool {}", call.tool),
                ));
            }
        }

        // Immediate safety: a settings revocation reaches the next dispatch,
        // not the next run.
        if context
            .settings
            .settings()
            .revoked_tools
            .contains(&call.tool)
        {
            return Err(AgentAuthorityRefusal::of(
                "tool-revoked",
                format!("the tool {} is revoked by the current settings", call.tool),
            ));
        }

        // The binding must fit inside the definition's declaration: the
        // deployment may be stricter than the definition promised, never
        // laxer, and the pinned routing must hold.
        if binding.declaration.safety.strictness() < declared.safety.strictness() {
            return Err(AgentAuthorityRefusal::of(
                "tool-declaration-conflict",
                format!(
                    "the deployment binds {} as {} but the definition declares {}",
                    call.tool, binding.declaration.safety, declared.safety
                ),
            ));
        }
        if !binding
            .declaration
            .capabilities
            .is_subset(&declared.capabilities)
        {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::ToolCapability.as_label(),
                format!(
                    "the deployment grants {} a capability the definition never declared",
                    call.tool
                ),
            ));
        }
        if let Some(binding_credential) = &binding.declaration.credential_binding {
            if declared.credential_binding.as_ref() != Some(binding_credential) {
                return Err(AgentAuthorityRefusal::of(
                    AgentEnvelopeDimension::ToolCredentialBinding.as_label(),
                    format!(
                        "the deployment binds {} to a credential the definition never authorized",
                        call.tool
                    ),
                ));
            }
        }
        if binding.declaration.execution_policy != declared.execution_policy {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::ToolExecutionPolicy.as_label(),
                format!(
                    "the deployment routes {} through a policy other than the one the \
                     definition declared",
                    call.tool
                ),
            ));
        }

        // The environment contract ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)),
        // first failing layer named: the binding may not touch an environment
        // the definition's declaration never named for this tool, every
        // declared reference must sit inside the definition envelope, a
        // setup must not have narrowed it away, and the goal-scope envelope
        // — when it narrows at all — binds last, per attempt.
        if let Some(environment) = binding
            .declaration
            .environments
            .difference(&declared.environments)
            .next()
        {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::Environment.as_label(),
                format!(
                    "the deployment binds {} to the environment {environment}, which the \
                     definition never declared for it",
                    call.tool
                ),
            ));
        }
        for environment in &declared.environments {
            if !context
                .definition
                .envelope()
                .environments
                .contains(environment)
            {
                return Err(AgentAuthorityRefusal::of(
                    AgentEnvelopeDimension::Environment.as_label(),
                    format!(
                        "the environment {environment} is not granted by the definition envelope"
                    ),
                ));
            }
            if let Some(setup) = context.setup {
                if !setup.envelope().environments.contains(environment) {
                    return Err(AgentAuthorityRefusal::of(
                        "setup-excludes-environment",
                        format!("the run's setup does not select the environment {environment}"),
                    ));
                }
            }
            if let Some(delegation) = context.delegation {
                if !delegation.environments.is_empty()
                    && !delegation.environments.contains(environment)
                {
                    return Err(AgentAuthorityRefusal::of(
                        "goal-environment-not-allowed",
                        format!("the goal's environment narrowing does not allow {environment}"),
                    ));
                }
            }
        }

        // Layer 3, the intent: model output — or anything else — cannot have
        // widened what the binding permits.
        if intent.safety.class().strictness() < binding.declaration.safety.strictness() {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::EffectSafety.as_label(),
                format!(
                    "the intent claims {} but the binding declares {}",
                    intent.safety.class(),
                    binding.declaration.safety
                ),
            ));
        }
        if intent.max_attempts > binding.max_attempts {
            return Err(AgentAuthorityRefusal::of(
                "tool-policy-conflict",
                format!(
                    "the intent permits {} attempts but the binding permits {}",
                    intent.max_attempts, binding.max_attempts
                ),
            ));
        }
        if intent.credential_binding != binding.declaration.credential_binding {
            return Err(AgentAuthorityRefusal::of(
                if intent.credential_binding.is_some() {
                    AgentEnvelopeDimension::ToolCredentialBinding.as_label()
                } else {
                    "tool-policy-conflict"
                },
                format!(
                    "the intent's credential binding does not match the binding of {}",
                    call.tool
                ),
            ));
        }
        if intent.execution_policy != binding.declaration.execution_policy {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::ToolExecutionPolicy.as_label(),
                format!(
                    "the intent's execution policy does not match the binding of {}",
                    call.tool
                ),
            ));
        }
        // The reconciliation protocol is part of the failure policy the
        // binding authorizes: an ambiguous loss is resolved by querying *this*
        // protocol, so an intent naming a different one would have its
        // "proven absent" answered by the wrong system of record.
        if intent.safety.reconciliation_protocol() != binding.reconciliation_protocol.as_ref() {
            return Err(AgentAuthorityRefusal::of(
                "tool-policy-conflict",
                format!(
                    "the intent's reconciliation protocol does not match the binding of {}",
                    call.tool
                ),
            ));
        }
        // The per-attempt timeout may narrow the binding's bound, never
        // exceed or drop it: an unbounded attempt against a binding that
        // demanded one is a widening.
        if let Some(bound) = binding.timeout_ms {
            if intent.timeout_ms.is_none_or(|timeout| timeout > bound) {
                return Err(AgentAuthorityRefusal::of(
                    "tool-policy-conflict",
                    format!(
                        "the intent's per-attempt timeout does not honor the {bound} ms bound \
                         the binding of {} declares",
                        call.tool
                    ),
                ));
            }
        }

        // The credential class: authorized by the envelope(s), and not revoked
        // by the current settings.
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }

        // The execution-policy routing hook: an intent that names a trust
        // class is only executed where the application accepted that class.
        self.check_execution_policy(intent.execution_policy.as_ref())?;

        // The effect-bound checkpoint gate: a tool that requires a checkpoint
        // may only dispatch under a digest-bound grant that binds this exact
        // intent. A missing grant fails closed with `checkpoint-required`; a
        // present-but-invalid grant fails closed with the specific reason it no
        // longer binds — a changed argument invalidates a stale approval
        // ([specification 12.3](../../../docs/plans/rakka-agent/spec.md);
        // [specification 18](../../../docs/plans/rakka-agent/spec.md)
        // scenario 12).
        let (checkpoint_satisfied, checkpoint_grant_refusal) =
            self.evaluate_checkpoint_grant(context, scope, intent, attempt, now);
        if binding.checkpoint_required && !checkpoint_satisfied {
            return Err(checkpoint_grant_refusal.unwrap_or_else(|| {
                AgentAuthorityRefusal::of(
                    "checkpoint-required",
                    format!(
                        "the tool {} requires an effect-bound checkpoint grant, and none exists",
                        call.tool
                    ),
                )
            }));
        }

        // The security-authorization gate: stricter than the checkpoint gate,
        // because a valid grant is not enough — it must have been issued by a
        // `SecurityAuthorization` checkpoint. A human approval can never stand
        // in for the capability or credential binding an authorization supplies
        // ([specification 12.4](../../../docs/plans/rakka-agent/spec.md)).
        if binding.authorization_required {
            if !checkpoint_satisfied {
                return Err(checkpoint_grant_refusal.unwrap_or_else(|| {
                    AgentAuthorityRefusal::of(
                        "authorization-required",
                        format!(
                            "the tool {} requires a security-authorization grant, and none exists",
                            call.tool
                        ),
                    )
                }));
            }
            let authorized = context
                .checkpoint_grant
                .is_some_and(|grant| grant.kind == AgentCheckpointKind::SecurityAuthorization);
            if !authorized {
                return Err(AgentAuthorityRefusal::of(
                    "authorization-required",
                    format!(
                        "the tool {} requires a security-authorization grant, but the grant it \
                         holds was issued by an approval checkpoint",
                        call.tool
                    ),
                ));
            }
        }

        // Guardrails: every stage the envelopes and the binding require must
        // be runnable, and the tool-request boundary must allow the call.
        let mut required = self.required_stages(context);
        required.extend(binding.guardrails.iter().cloned());
        self.check_guardrail_coverage(&required)?;

        let mut tool_call = None;
        let mut transforms = Vec::new();
        let mut reports = Vec::new();
        if let Some(chain) = &self.guardrails {
            // The context names the tool and the run, so a stage can gate
            // *which* tool is being called and scope a policy to a tenant.
            // Only the arguments are the evaluated content, because only the
            // arguments are what a transform may rewrite.
            let guardrail_context =
                AgentGuardrailContext::new(AgentGuardrailBoundary::ToolRequest, scope)
                    .with_tool(&call.tool);
            // The transform-content ceiling at this boundary is the tool
            // argument bound: a transform larger than what a call can carry
            // is blocked here, deterministically, with the one stable reason
            // code — never surfaced as a different failure by a later layer.
            let decision = chain.evaluate_bounded(
                &guardrail_context,
                &call.arguments,
                AGENT_TOOL_ARGUMENTS_MAX_BYTES,
            );
            refuse_guardrail_disposition(&decision.disposition, "the call", checkpoint_satisfied)?;
            if decision.transformed {
                let transformed = AgentToolCallRequest::new(
                    call.call_id.clone(),
                    call.tool.clone(),
                    decision.content,
                )
                .map_err(|error| {
                    // Size was already bounded by the evaluation; what is
                    // left is an encoding or validation failure, reported as
                    // what it is.
                    AgentAuthorityRefusal::of(
                        "guardrail-transform-invalid",
                        format!(
                            "the transformed arguments do not form a dispatchable call: {error}"
                        ),
                    )
                })?;
                tool_call = Some(Box::new(transformed));
            }
            transforms = decision.transforms;
            reports = decision.reports;
        }

        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                Some(AgentGrantDescriptor {
                    tool: binding.descriptor.tool.clone(),
                    version: binding.descriptor.version,
                    schema_digest: binding.descriptor.schema_digest(),
                }),
                binding.declaration.capabilities.clone(),
                now,
            ),
            tool_call,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms,
            reports,
            checkpoint: None,
        })
    }

    /// The model half of [`Self::authorize`]: lifecycle, profile approval,
    /// credential, execution policy, and guardrails.
    ///
    /// This is also where the turn-bound settings of
    /// [specification 7.2](../../../docs/plans/rakka-agent/spec.md) are
    /// resolved at dispatch: the granted dispatch carries the model profile
    /// and sampling the *current* settings revision selects, validated against
    /// the definition (and setup) envelope so a definition narrowed after the
    /// settings were accepted still fails closed.
    #[allow(clippy::too_many_arguments)]
    fn authorize_model(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        let settings = context.settings.settings();
        let profile = settings
            .model_profile
            .clone()
            .or_else(|| match &intent.request {
                AgentRunEffectRequest::Model { profile, .. } => profile.clone(),
                AgentRunEffectRequest::Tool { .. }
                | AgentRunEffectRequest::Compensation { .. }
                | AgentRunEffectRequest::MemoryPromotion { .. }
                | AgentRunEffectRequest::Evaluation { .. }
                | AgentRunEffectRequest::A2aSend { .. }
                | AgentRunEffectRequest::A2aHandoff { .. }
                | AgentRunEffectRequest::WorkflowStart { .. }
                | AgentRunEffectRequest::WorkflowCancel { .. }
                | AgentRunEffectRequest::ClaimAppend { .. } => None,
            });

        if let Some(profile) = &profile {
            if !context
                .definition
                .envelope()
                .model_profiles
                .contains(profile)
            {
                return Err(AgentAuthorityRefusal::of(
                    AgentEnvelopeDimension::ModelProfile.as_label(),
                    format!("the model profile {profile} is not approved by the definition"),
                ));
            }
            if let Some(setup) = context.setup {
                if !setup.envelope().model_profiles.contains(profile) {
                    return Err(AgentAuthorityRefusal::of(
                        AgentEnvelopeDimension::ModelProfile.as_label(),
                        format!("the run's setup does not select the model profile {profile}"),
                    ));
                }
            }
        }

        // The profile record, when a catalog is installed: its binding is
        // checked exactly as a tool's, and its revision and digest ride the
        // grant.
        let mut model_credential_binding = None;
        let mut model_profile_revision = None;
        let mut model_profile_digest = None;
        if let (Some(catalog), Some(profile_id)) = (&self.model_profiles, &profile) {
            let Some(record) = catalog.profile(profile_id) else {
                return Err(AgentAuthorityRefusal::of(
                    "model-profile-unknown",
                    format!("the deployment's model profile catalog knows no profile {profile_id}"),
                ));
            };
            if let Some(binding) = &record.credential_binding {
                self.check_credential(context, binding)?;
                model_credential_binding = Some(binding.clone());
            }
            model_profile_revision = Some(record.revision);
            model_profile_digest = Some(record.digest());
        }

        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }

        // A credential-bearing model call must carry the attempt bound the
        // resolver derives its deadline from, whichever side names the
        // binding. The intent's own binding — which a deployment sets on the
        // model [`crate::effect::AgentEffectSpec`] — and the profile's both
        // reach the dispatcher's resolver, and the effect's timeout is a
        // resolver's only deadline input, so an unbounded attempt could hold
        // a live secret open indefinitely.
        if intent.timeout_ms.is_none() {
            if let Some(binding) = intent
                .credential_binding
                .as_ref()
                .or(model_credential_binding.as_ref())
            {
                return Err(AgentAuthorityRefusal::of(
                    "model-timeout-unset",
                    format!(
                        "the model call resolves the credential binding {binding} and its \
                         effect spec carries no timeout_ms; a resolver's only deadline input \
                         is the effect's own timeout"
                    ),
                ));
            }
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;

        let required = self.required_stages(context);
        self.check_guardrail_coverage(&required)?;
        let mut reports = Vec::new();
        if let Some(chain) = &self.guardrails {
            // The model-request boundary evaluates a bounded request
            // descriptor — enough for a kill-switch or checkpoint stage to
            // act on. Snapshot *content* is evaluated where it is assembled:
            // session entries ride the recording path, and retrieved private
            // memory passes the memory-ingress boundary in the slice 2.2
            // retrieval flow before it ever enters a snapshot.
            let content = serde_json::json!({
                "kind": "model-call",
                "profile": profile.as_ref().map(ToString::to_string),
                "turn": intent.turn,
            });
            let decision = chain.evaluate(
                &AgentGuardrailContext::new(AgentGuardrailBoundary::ModelRequest, scope),
                &content,
            );
            let (checkpoint_satisfied, _) =
                self.evaluate_checkpoint_grant(context, scope, intent, attempt, now);
            refuse_guardrail_disposition(
                &decision.disposition,
                "the model call",
                checkpoint_satisfied,
            )?;
            if decision.transformed {
                // The descriptor evaluated here is synthesized, so a
                // transform of it cannot reach the model context; silently
                // treating it as Allow would fail open relative to the
                // transform contract, so it refuses instead — a stage that
                // means to gate a model call blocks or requires a checkpoint.
                return Err(AgentAuthorityRefusal::of(
                    "guardrail-transform-unsupported",
                    "a guardrail transform at the model-request boundary cannot be applied \
                     until context snapshots carry content; the stage must block or require a \
                     checkpoint instead",
                ));
            }
            reports = decision.reports;
        }

        // Visibility is not authority: the model is shown only what this
        // agent could actually dispatch under the current envelopes and
        // settings, narrowed by the run's setup exactly as `authorize_tool`
        // consults it.
        let mut tools: Vec<AgentToolDescriptor> = self
            .registry
            .model_visible(context.definition.envelope(), settings)
            .into_iter()
            .cloned()
            .collect();
        if let Some(setup) = context.setup {
            tools.retain(|descriptor| setup.envelope().tools.contains_key(&descriptor.tool));
        }

        Ok(AgentGrantedDispatch {
            grant: {
                let mut grant = self.grant(
                    context,
                    scope,
                    task,
                    goal,
                    intent,
                    None,
                    BTreeSet::new(),
                    now,
                );
                if grant.credential_binding.is_none() {
                    grant.credential_binding = model_credential_binding.clone();
                }
                grant.model_profile_revision = model_profile_revision;
                grant.model_profile_digest = model_profile_digest;
                grant
            },
            tool_call: None,
            model_profile: profile,
            sampling: Some(settings.sampling),
            model_credential_binding,
            tools,
            transforms: Vec::new(),
            reports,
            checkpoint: None,
        })
    }

    /// The compensation half of [`Self::authorize`]
    /// ([specification 12.5](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// An explicitly scheduled compensation carries no tool binding — the
    /// operator's reconciliation decision is its authorization — but its
    /// credential binding and execution-policy routing are still checked
    /// against the current envelopes and settings, so an immediate revocation
    /// fences it exactly like any other dispatch.
    ///
    /// The lifecycle check lets a terminated agent's compensation through
    /// (issue #231): the undo is part of clearing the work a terminated agent
    /// leaves, and it has no later chance to run. A suspended agent's is
    /// refused there as transient, as any dispatch is, so the dispatcher
    /// defers it, spending nothing, until the agent resumes or is terminated:
    /// terminating a suspended agent releases the compensations its
    /// suspension held. The guardrail-policy selection and the argument
    /// digest are checked before this arm, as for any dispatch.
    fn authorize_compensation(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;
        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                BTreeSet::new(),
                now,
            ),
            tool_call: None,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint: None,
        })
    }

    /// Authorizes one memory-promotion attempt
    /// ([specification 13.3](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// No tool binding exists to consult: the deduplicated run command that
    /// committed the promotion is its authorization, exactly as the
    /// operator's decision is a compensation's. The common preamble has
    /// already enforced termination, suspension, the guardrail-policy
    /// selection, and the argument-digest fence; this arm checks the
    /// credential binding and execution-policy routability the intent
    /// carries, and issues the per-attempt grant.
    fn authorize_memory_promotion(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;
        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                BTreeSet::new(),
                now,
            ),
            tool_call: None,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint: None,
        })
    }

    /// Authorizes one outbound A2A send attempt
    /// ([specification 14.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The deduplicated run command that committed the delegation record is
    /// its authorization, as with a compensation or promotion: the loop's
    /// interception already parsed the closed vocabulary, applied the goal's
    /// skill narrowing, and recorded the catalog's resolution, all inside the
    /// committing compare-and-set. What remains at dispatch time is the
    /// immediate-safety layer every attempt passes — lifecycle, guardrail
    /// policy, credential class, execution policy — under the revisions the
    /// intent pinned.
    fn authorize_a2a_send(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;
        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                BTreeSet::new(),
                now,
            ),
            tool_call: None,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint: None,
        })
    }

    /// Authorizes one outbound handoff send attempt
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The deduplicated run command that committed the handoff record is its
    /// authorization, as with a delegation send — plus the envelope door
    /// re-checked per attempt, the workflow-start posture: dropping the
    /// handoff capability from the definition revokes the very next attempt
    /// ([specification 7.3](../../../docs/plans/rakka-agent/spec.md)) —
    /// transferring responsibility for a task is a coordination transition,
    /// not a routine send.
    fn authorize_a2a_handoff(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        if !context
            .definition
            .envelope()
            .coordination_capabilities
            .contains(&crate::definition::AgentCoordinationCapabilityKind::Handoff)
        {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::CoordinationCapability.as_label(),
                "the definition does not declare the handoff coordination capability",
            ));
        }
        if let Some(setup) = context.setup {
            if !setup
                .envelope()
                .coordination_capabilities
                .contains(&crate::definition::AgentCoordinationCapabilityKind::Handoff)
            {
                return Err(AgentAuthorityRefusal::of(
                    AgentEnvelopeDimension::CoordinationCapability.as_label(),
                    "the run's setup does not select the handoff coordination capability",
                ));
            }
        }
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;
        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                BTreeSet::new(),
                now,
            ),
            tool_call: None,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint: None,
        })
    }

    /// Authorizes one workflow-start attempt
    /// ([specification 8.6](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The deduplicated run command that committed the invocation record is
    /// its authorization, as with an A2A send: the loop's interception
    /// already resolved the descriptor and applied the goal's workflow
    /// narrowing inside the committing compare-and-set. What remains at
    /// dispatch time is the immediate-safety layer every attempt passes —
    /// lifecycle, guardrail policy, credential class, execution policy — plus
    /// the envelope door re-checked here per attempt, so dropping the
    /// workflow tool from the definition or setup revokes the very next
    /// attempt ([specification 7.3](../../../docs/plans/rakka-agent/spec.md)).
    #[allow(clippy::too_many_arguments)]
    fn authorize_workflow_start(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        invocation: &crate::workflow_tool::AgentWorkflowInvocationRecord,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        if !context
            .definition
            .envelope()
            .workflow_tools
            .contains(&invocation.workflow_tool)
        {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::WorkflowTool.as_label(),
                format!(
                    "the workflow tool {} is not declared by the definition",
                    invocation.workflow_tool
                ),
            ));
        }
        if let Some(setup) = context.setup {
            if !setup
                .envelope()
                .workflow_tools
                .contains(&invocation.workflow_tool)
            {
                return Err(AgentAuthorityRefusal::of(
                    AgentEnvelopeDimension::WorkflowTool.as_label(),
                    format!(
                        "the run's setup does not select the workflow tool {}",
                        invocation.workflow_tool
                    ),
                ));
            }
        }
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;
        Ok(AgentGrantedDispatch {
            // The grant carries the capability surface the descriptor
            // declared, copied onto the record at commit — the regular tool
            // binding's discipline. The definition envelope declares workflow
            // tools by id only, so the per-tool capability subset check
            // awaits an envelope-side declaration (recorded follow-up work).
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                invocation.required_capabilities.clone(),
                now,
            ),
            tool_call: None,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint: None,
        })
    }

    /// Authorizes one workflow-cancel attempt
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The wind-down that committed the effect is its authorization, the
    /// compensation posture rather than the start's: a cancel exercises no
    /// new capability against the world — it asks earlier-authorized work to
    /// stop — so the envelope door is deliberately absent, and dropping the
    /// workflow tool from the definition or setup mid-flight cannot strand a
    /// winding-down parent on a request it may no longer send. For the same
    /// reason the lifecycle check lets it through for a stopped agent,
    /// suspended or terminated (issue #231): refused, it held a cancelled run
    /// `Cancelling` on a child nothing told to stop, until a resume that also
    /// let the agent start new work, or, for a terminated agent, for as long
    /// as the child ran. The rest of the immediate-safety layer every attempt
    /// passes — guardrail policy, argument digest, credential class,
    /// execution policy — still applies.
    #[allow(clippy::too_many_arguments)]
    fn authorize_workflow_cancel(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        invocation: &crate::workflow_tool::AgentWorkflowInvocationRecord,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;
        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                invocation.required_capabilities.clone(),
                now,
            ),
            tool_call: None,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint: None,
        })
    }

    /// Authorizes one claim-append attempt
    /// ([specification 8.5 and 13.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The deduplicated run command that committed the append is its
    /// authorization, as with a promotion; what is re-checked here, per
    /// attempt, is the space against current durable authority — the
    /// definition envelope, the setup narrowing, and the run's delegated
    /// grant — so dropping a space from any layer revokes the very next
    /// attempt, the immediate-safety posture.
    #[allow(clippy::too_many_arguments)]
    fn authorize_claim_append(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        append: &crate::effect::AgentClaimAppendRequest,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        if !context
            .definition
            .envelope()
            .knowledge_spaces
            .contains(&append.space)
        {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::KnowledgeSpace.as_label(),
                format!(
                    "the knowledge space {} is not granted by the definition envelope",
                    append.space
                ),
            ));
        }
        if let Some(setup) = context.setup {
            if !setup.envelope().knowledge_spaces.contains(&append.space) {
                return Err(AgentAuthorityRefusal::of(
                    "setup-excludes-knowledge-space",
                    format!(
                        "the run's setup does not select the knowledge space {}",
                        append.space
                    ),
                ));
            }
        }
        if let Some(delegation) = context.delegation {
            let granted = match delegation.knowledge_spaces.as_ref() {
                Some(granted) => granted.contains(&append.space),
                None => delegation.lineage.is_empty(),
            };
            if !granted {
                return Err(AgentAuthorityRefusal::of(
                    "claim-space-not-delegated",
                    format!(
                        "the communal space {} is not delegated to this run",
                        append.space
                    ),
                ));
            }
        }
        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;
        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                BTreeSet::new(),
                now,
            ),
            tool_call: None,
            model_profile: None,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint: None,
        })
    }

    /// Authorizes one goal-evaluation attempt
    /// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The deduplicated run command that committed the evaluation is its
    /// authorization, as with a compensation or promotion. What is distinct
    /// here is the model profile: an evaluator model runs under the profile
    /// the *request* pins — the "distinct policy" of specification 8.3 —
    /// validated against the definition and setup envelopes, and the agent's
    /// current settings profile never enters the resolution, so a worker's
    /// turn-bound profile cannot silently stand in for the evaluator's. A
    /// human review dispatches only under the effect-bound approval grant,
    /// which the granted dispatch carries so the executor arm can record the
    /// resolver.
    #[allow(clippy::too_many_arguments)]
    fn authorize_goal_evaluation(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        evaluation: &crate::evaluation::AgentGoalEvaluationRequest,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> Result<AgentGrantedDispatch, AgentAuthorityRefusal> {
        let profile = match &evaluation.method {
            crate::evaluation::AgentGoalEvaluationMethod::EvaluatorModel { profile } => {
                profile.clone()
            }
            _ => None,
        };
        if let Some(profile) = &profile {
            if !context
                .definition
                .envelope()
                .model_profiles
                .contains(profile)
            {
                return Err(AgentAuthorityRefusal::of(
                    AgentEnvelopeDimension::ModelProfile.as_label(),
                    format!(
                        "the evaluator model profile {profile} is not approved by the definition"
                    ),
                ));
            }
            if let Some(setup) = context.setup {
                if !setup.envelope().model_profiles.contains(profile) {
                    return Err(AgentAuthorityRefusal::of(
                        AgentEnvelopeDimension::ModelProfile.as_label(),
                        format!(
                            "the run's setup does not select the evaluator model profile {profile}"
                        ),
                    ));
                }
            }
        }

        if let Some(credential) = &intent.credential_binding {
            self.check_credential(context, credential)?;
        }
        self.check_execution_policy(intent.execution_policy.as_ref())?;

        // The effect-bound checkpoint gate: a human review — or an evaluation
        // the deployment gates — dispatches only under a digest-bound grant
        // that binds this exact intent
        // ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)).
        let (checkpoint_satisfied, checkpoint_grant_refusal) =
            self.evaluate_checkpoint_grant(context, scope, intent, attempt, now);
        if intent.checkpoint_required && !checkpoint_satisfied {
            return Err(checkpoint_grant_refusal.unwrap_or_else(|| {
                AgentAuthorityRefusal::of(
                    "checkpoint-required",
                    "the goal evaluation requires an effect-bound checkpoint grant, and none \
                     exists",
                )
            }));
        }
        let checkpoint = if checkpoint_satisfied {
            context.checkpoint_grant.cloned().map(Box::new)
        } else {
            None
        };

        Ok(AgentGrantedDispatch {
            grant: self.grant(
                context,
                scope,
                task,
                goal,
                intent,
                None,
                BTreeSet::new(),
                now,
            ),
            tool_call: None,
            model_profile: profile,
            sampling: None,
            model_credential_binding: None,
            tools: Vec::new(),
            transforms: Vec::new(),
            reports: Vec::new(),
            checkpoint,
        })
    }

    /// Checks that the settings' guardrail-policy selection — an
    /// immediate-safety field — is implemented by the deployed chain.
    fn check_guardrail_policy(
        &self,
        context: &AgentAuthorityContext<'_>,
    ) -> Result<(), AgentAuthorityRefusal> {
        let Some(required) = &context.settings.settings().guardrail_policy else {
            return Ok(());
        };
        let implemented = self
            .guardrails
            .as_ref()
            .is_some_and(|chain| chain.policy_ref() == Some(required));
        if !implemented {
            return Err(AgentAuthorityRefusal::of(
                "guardrail-policy-mismatch",
                format!(
                    "the current settings select the guardrail policy {required}, and the \
                     deployed chain does not implement it; the effect stays undispatchable \
                     rather than running under the wrong policy"
                ),
            ));
        }
        Ok(())
    }

    /// Checks that a credential binding is authorized and not revoked.
    fn check_credential(
        &self,
        context: &AgentAuthorityContext<'_>,
        credential: &AgentCredentialBindingRef,
    ) -> Result<(), AgentAuthorityRefusal> {
        if !context
            .definition
            .envelope()
            .credential_bindings
            .contains(credential)
        {
            return Err(AgentAuthorityRefusal::of(
                AgentEnvelopeDimension::CredentialBinding.as_label(),
                format!("the credential binding {credential} is not authorized by the definition"),
            ));
        }
        if let Some(setup) = context.setup {
            if !setup.envelope().credential_bindings.contains(credential) {
                return Err(AgentAuthorityRefusal::of(
                    AgentEnvelopeDimension::CredentialBinding.as_label(),
                    format!("the run's setup does not select the credential binding {credential}"),
                ));
            }
        }
        if context
            .settings
            .settings()
            .revoked_credential_bindings
            .contains(credential)
        {
            return Err(AgentAuthorityRefusal::of(
                "credential-revoked",
                format!("the credential binding {credential} is revoked by the current settings"),
            ));
        }
        Ok(())
    }

    /// Checks that an execution-policy reference is routable here.
    fn check_execution_policy(
        &self,
        policy: Option<&AgentExecutionPolicyRef>,
    ) -> Result<(), AgentAuthorityRefusal> {
        let Some(policy) = policy else {
            if self.substrate_execution_policy.is_some() {
                // Definitive, not transient: no worker will ever accept a
                // class that does not exist, and clearing the condition means
                // re-declaring the tool.
                return Err(AgentAuthorityRefusal::of(
                    "execution-policy-required",
                    "this deployment routes every effect by trust class and the intent names \
                     none; it stays undispatchable rather than running with ambient authority. \
                     A tool takes its class from its registered binding's declaration; every \
                     effect Rakka itself commits takes it from \
                     AgentEffectPolicies::with_substrate_execution_policy, which \
                     AgentToolAuthority::effect_policies applies",
                ));
            }
            return Ok(());
        };
        let routable = self
            .execution_router
            .as_ref()
            .is_some_and(|router| router.accepts(policy));
        if !routable {
            return Err(AgentAuthorityRefusal::of(
                "execution-policy-unroutable",
                format!(
                    "no configured executor accepts the execution policy {policy}; the effect \
                     stays undispatchable rather than running with ambient authority"
                ),
            ));
        }
        Ok(())
    }

    /// The guardrail stages the definition and setup envelopes require.
    fn required_stages(
        &self,
        context: &AgentAuthorityContext<'_>,
    ) -> BTreeSet<AgentGuardrailStageId> {
        let mut required = context.definition.envelope().mandatory_guardrails.clone();
        if let Some(setup) = context.setup {
            // A setup may add mandatory stages; the narrowing validation
            // already refused one that dropped any.
            required.extend(setup.envelope().mandatory_guardrails.iter().cloned());
        }
        required
    }

    /// Checks that every required stage is both held by the configured chain
    /// and actually runnable — bound to a boundary this authority evaluates
    /// ([`AGENT_EVALUATED_GUARDRAIL_BOUNDARIES`]). A stage that is present but
    /// inert satisfies nothing.
    fn check_guardrail_coverage(
        &self,
        required: &BTreeSet<AgentGuardrailStageId>,
    ) -> Result<(), AgentAuthorityRefusal> {
        if required.is_empty() {
            return Ok(());
        }
        let Some(chain) = &self.guardrails else {
            return Err(AgentAuthorityRefusal::of(
                "guardrail-stage-missing",
                "the envelope requires guardrail stages and no chain is configured",
            ));
        };
        chain
            .validate_covers(required, self.evaluated_boundaries())
            .map_err(|error| AgentAuthorityRefusal::of(error.code(), error.to_string()))
    }

    /// Assembles the grant record for one validated intent.
    #[allow(clippy::too_many_arguments)]
    fn grant(
        &self,
        context: &AgentAuthorityContext<'_>,
        scope: &AgentRunScope,
        task: Option<&AgentTaskId>,
        goal: Option<&AgentGoalId>,
        intent: &AgentRunEffect,
        descriptor: Option<AgentGrantDescriptor>,
        capabilities: BTreeSet<AgentCapabilityId>,
        now: AgentTimestampMillis,
    ) -> AgentDispatchGrant {
        let target = intent.request.target();
        AgentDispatchGrant {
            scope: scope.clone(),
            task: task.cloned(),
            goal: goal.cloned(),
            effect_id: intent.effect_id.clone(),
            generation: intent.generation,
            descriptor,
            target: format!("{}:{}", target.target_type, target.name),
            argument_digest: intent.argument_digest.clone(),
            safety_class: intent.safety.class(),
            definition_revision: context.definition.revision(),
            settings_revision: context.settings.revision(),
            setup_revision: context.setup.map(AgentSetupRevision::revision),
            guardrail_revision: self.guardrails.as_ref().map(AgentGuardrailChain::revision),
            capabilities,
            credential_binding: intent.credential_binding.clone(),
            execution_policy: intent.execution_policy.clone(),
            model_profile_revision: None,
            model_profile_digest: None,
            issued_at: now,
            expires_at: AgentTimestampMillis::new(
                now.as_millis().saturating_add(self.grant_ttl_ms),
            ),
            allowed_use_count: intent.max_attempts,
        }
    }
}

impl Debug for AgentToolAuthority {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentToolAuthority")
            .field("registry", &self.registry)
            .field("guardrails", &self.guardrails)
            .field("grant_ttl_ms", &self.grant_ttl_ms)
            .finish_non_exhaustive()
    }
}

/// Maps one guardrail disposition onto the authority's refusal, identically
/// at every boundary, carrying the block's protected evidence reference into
/// the durable failure detail rather than discarding it.
///
/// A `CheckpointRequired` disposition is satisfied by a valid checkpoint grant
/// exactly as a `checkpoint_required` binding is: `checkpoint_satisfied` is the
/// verdict of `AgentToolAuthority::evaluate_checkpoint_grant` (private to
/// this module) against the same intent. Without a grant the disposition
/// still fails closed.
///
/// Public so `rakka-a2a`'s A2A-ingress and A2A-egress evaluation points map a
/// disposition onto a refusal identically to every boundary this crate
/// evaluates itself, rather than reimplementing the mapping.
///
/// The refusal names the deciding stage and its reason code in `reason`, so
/// the identity survives to the failed effect's record; the message keeps
/// them too, and the block's evidence reference stays in the message only.
///
/// # Errors
///
/// The refusal the disposition maps to: `guardrail-blocked` for a block,
/// `checkpoint-required` for an unsatisfied checkpoint requirement.
pub fn refuse_guardrail_disposition(
    disposition: &AgentGuardrailDisposition,
    what: &str,
    checkpoint_satisfied: bool,
) -> Result<(), AgentAuthorityRefusal> {
    match disposition {
        AgentGuardrailDisposition::Allowed => Ok(()),
        AgentGuardrailDisposition::Blocked {
            stage,
            reason_code,
            evidence,
        } => {
            let evidence = evidence
                .as_ref()
                .map(|artifact| format!(" (evidence: {})", artifact.artifact_id))
                .unwrap_or_default();
            Err(AgentAuthorityRefusal::of(
                "guardrail-blocked",
                format!("guardrail stage {stage} blocked {what}: {reason_code}{evidence}"),
            )
            .with_reason(Some(crate::failure::AgentFailureReason::guardrail(
                stage.clone(),
                reason_code,
            ))))
        }
        AgentGuardrailDisposition::CheckpointRequired { stage, reason_code } => {
            if checkpoint_satisfied {
                return Ok(());
            }
            Err(AgentAuthorityRefusal::of(
                "checkpoint-required",
                format!(
                    "guardrail stage {stage} requires a checkpoint grant, and none binds this \
                     intent: {reason_code}"
                ),
            )
            .with_reason(Some(crate::failure::AgentFailureReason::guardrail(
                stage.clone(),
                reason_code,
            ))))
        }
    }
}

/// Rejection of a tool descriptor, binding, or registry operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentToolError {
    /// The mandatory model-facing description was empty.
    EmptyDescription {
        /// The tool whose descriptor was refused.
        tool: AgentToolId,
    },
    /// The description exceeded its bounded length.
    DescriptionTooLong {
        /// The tool whose descriptor was refused.
        tool: AgentToolId,
        /// Length of the rejected description, in bytes.
        length: usize,
        /// Maximum accepted length, in bytes.
        maximum: usize,
    },
    /// The inline parameter schema exceeded its bound.
    ParametersTooLarge {
        /// The tool whose descriptor was refused.
        tool: AgentToolId,
        /// Size of the rejected schema, in bytes.
        bytes: usize,
        /// Maximum accepted size, in bytes.
        maximum: usize,
    },
    /// The registry already holds as many tools as it may.
    RegistryFull {
        /// The maximum number of tools.
        maximum: usize,
    },
    /// A tool with the same identity is already registered.
    DuplicateTool {
        /// The duplicated tool.
        tool: AgentToolId,
    },
    /// The binding's failure policy could not be honored by the
    /// crash-and-timeout rules.
    Policy {
        /// What made it unenforceable.
        message: String,
    },
    /// A mutating environment tool declared no external concurrency class
    /// ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)).
    EnvironmentConcurrencyMissing {
        /// The tool whose binding was refused.
        tool: AgentToolId,
    },
    /// An environment-concurrency class was declared for a tool that touches
    /// no environment.
    EnvironmentConcurrencyUnexpected {
        /// The tool whose binding was refused.
        tool: AgentToolId,
    },
    /// An `Environment`-kind descriptor declared no environment reference,
    /// which would escape all environment gating.
    EnvironmentRefMissing {
        /// The tool whose binding was refused.
        tool: AgentToolId,
    },
}

impl AgentToolError {
    /// Stable machine-readable error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::EmptyDescription { .. } => "tool-description-empty",
            Self::DescriptionTooLong { .. } => "tool-description-too-long",
            Self::ParametersTooLarge { .. } => "tool-parameters-too-large",
            Self::RegistryFull { .. } => "tool-registry-full",
            Self::DuplicateTool { .. } => "tool-already-registered",
            Self::Policy { .. } => "tool-policy-invalid",
            Self::EnvironmentConcurrencyMissing { .. } => "environment-concurrency-missing",
            Self::EnvironmentConcurrencyUnexpected { .. } => "environment-concurrency-unexpected",
            Self::EnvironmentRefMissing { .. } => "environment-ref-missing",
        }
    }
}

impl Display for AgentToolError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyDescription { tool } => {
                write!(
                    f,
                    "the tool {tool} requires a bounded model-facing description"
                )
            }
            Self::DescriptionTooLong {
                tool,
                length,
                maximum,
            } => write!(
                f,
                "the description of tool {tool} is {length} bytes, which exceeds the {maximum} \
                 byte limit"
            ),
            Self::ParametersTooLarge {
                tool,
                bytes,
                maximum,
            } => write!(
                f,
                "the parameter schema of tool {tool} is {bytes} bytes, which exceeds the \
                 {maximum} byte limit"
            ),
            Self::RegistryFull { maximum } => {
                write!(f, "a tool registry may hold at most {maximum} tools")
            }
            Self::DuplicateTool { tool } => {
                write!(f, "the tool {tool} is already registered")
            }
            Self::Policy { message } => {
                write!(f, "the tool binding's policy cannot be honored: {message}")
            }
            Self::EnvironmentConcurrencyMissing { tool } => write!(
                f,
                "the tool {tool} mutates a declared environment but names no external \
                 concurrency class"
            ),
            Self::EnvironmentConcurrencyUnexpected { tool } => write!(
                f,
                "the tool {tool} declares an environment concurrency class but touches no \
                 environment"
            ),
            Self::EnvironmentRefMissing { tool } => write!(
                f,
                "the environment-kind tool {tool} declares no environment reference"
            ),
        }
    }
}

impl Error for AgentToolError {}

impl From<AgentEffectError> for AgentToolError {
    fn from(error: AgentEffectError) -> Self {
        Self::Policy {
            message: error.to_string(),
        }
    }
}

impl From<AgentToolError> for AgentEffectError {
    fn from(error: AgentToolError) -> Self {
        Self::InvalidPolicy {
            message: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoints::{
        AgentApprovalDecision, AgentCheckpoint, AgentCheckpointDecision, AgentCheckpointKind,
        AgentCheckpointOutcome,
    };
    use crate::definition::{
        AgentDefinition, AgentDefinitionId, AgentPolicyRef, AgentRevisionProvenance,
        AgentSettingsChange,
    };
    use crate::guardrails::{
        AgentGuardrail, AgentGuardrailBoundary, AgentGuardrailOutcome, AgentGuardrailStage,
    };
    use crate::identity::{
        AgentEnvironmentRef, AgentId, AgentOperationId, AgentOperationKind, AgentRunId, TenantId,
    };
    use crate::memory::AgentContextSnapshotRef;
    use crate::model_profile::{
        AgentModelCapabilities, AgentModelProfile, AgentModelProviderKind,
        StaticAgentModelProfileCatalog,
    };
    use crate::schema::{VersionedAgentRecord, CURRENT_AGENT_SETUP_SCHEMA_VERSION};
    use crate::task::AgentSchemaId;
    use rakka_agent_workflow::HumanCheckpointId;
    use rakka_agent_workflow::{AgentAuditEventId, AgentCausationId, PrincipalRef};

    fn schema(id: &str) -> AgentSchemaRef {
        AgentSchemaRef::new(
            AgentSchemaId::new(id).expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        )
    }

    fn tool_id(id: &str) -> AgentToolId {
        AgentToolId::new(id).expect("the tool id is valid")
    }

    fn descriptor(tool: &str) -> AgentToolDescriptor {
        AgentToolDescriptor::new(
            tool_id(tool),
            AgentToolKind::Function,
            "Charges a card.",
            schema("charge-input"),
            schema("charge-output"),
        )
        .expect("the descriptor is valid")
    }

    fn provenance() -> AgentRevisionProvenance {
        AgentRevisionProvenance {
            principal: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "test".to_string(),
                display_name: None,
            },
            accepted_at: AgentTimestampMillis::new(1),
            causation_id: AgentCausationId::new("cause"),
            audit_ref: AgentAuditEventId::new("audit"),
        }
    }

    fn scope() -> AgentRunScope {
        AgentRunScope::new(
            TenantId::new("acme"),
            AgentId::new("support").expect("the agent id is valid"),
            AgentRunId::new("t-gen-1").expect("the run id is valid"),
        )
        .expect("the scope is valid")
    }

    fn definition_with(
        tools: BTreeMap<AgentToolId, AgentToolDeclaration>,
    ) -> AgentDefinitionRevision {
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.tools = tools;
        for declaration in envelope.tools.values() {
            if let Some(credential) = &declaration.credential_binding {
                envelope.credential_bindings.insert(credential.clone());
            }
        }
        let definition = AgentDefinition::new(
            AgentDefinitionId::new("support-v1").expect("the definition id is valid"),
            "Resolves tickets.",
            envelope,
        )
        .expect("the definition is valid");
        AgentDefinitionRevision::initial(definition, provenance())
    }

    fn settings_for(definition: &AgentDefinitionRevision) -> SettingsRevision {
        SettingsRevision::initial(definition, AgentSettings::default(), provenance())
            .expect("the settings are valid")
    }

    fn tool_intent(tool: &str, spec: &AgentEffectSpec) -> AgentRunEffect {
        let call = AgentToolCallRequest::new(
            crate::model::AgentToolCallId::new("call-1").expect("the call id is valid"),
            tool_id(tool),
            serde_json::json!({ "amount": 42 }),
        )
        .expect("the call is bounded");
        AgentRunEffect::new(
            &scope(),
            1,
            0,
            AgentRunEffectRequest::Tool {
                call: Box::new(call),
            },
            spec,
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives")
    }

    /// A model intent for turn 1, taking its profile from the current
    /// settings exactly as the run's own model call does.
    fn model_intent(spec: &AgentEffectSpec) -> AgentRunEffect {
        let scope = scope();
        AgentRunEffect::new(
            &scope,
            1,
            0,
            AgentRunEffectRequest::Model {
                context: AgentContextSnapshotRef::for_turn(&scope, 1).expect("the ref derives"),
                profile: None,
            },
            spec,
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives")
    }

    #[test]
    fn an_unclassified_binding_fails_safe_and_the_registry_projects_policies() {
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::unclassified(descriptor("charge-card")))
            .expect("the tool registers");

        let binding = registry
            .binding(&tool_id("charge-card"))
            .expect("the binding exists");
        let spec = binding.effect_spec().expect("the spec derives");
        assert_eq!(spec.safety_class, AgentEffectSafetyClass::NonIdempotent);
        assert_eq!(spec.max_attempts, 1);

        // The projected policies stamp the same spec at commit time.
        let policies = registry.effect_policies().expect("the policies derive");
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        assert_eq!(policies.spec_for(&intent.request), &spec);
    }

    #[test]
    fn the_environment_contract_is_validated_at_registration() {
        let environment = AgentEnvironmentRef::new("workspace-1").expect("the ref is valid");

        // A mutating environment tool without a concurrency class is refused:
        // there is no fail-open default.
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::Idempotent)
            .with_environment(environment.clone());
        let refused = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("sync-workspace"),
                declaration.clone(),
                1,
            ))
            .expect_err("a mutating environment tool must declare its protocol");
        assert_eq!(refused.code(), "environment-concurrency-missing");

        // A declared class admits it, and observation needs none.
        AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(descriptor("sync-workspace"), declaration, 1)
                    .with_environment_concurrency(
                        AgentEnvironmentConcurrencyProtocol::CompareAndSwap,
                    ),
            )
            .expect("the declared protocol admits the tool");
        AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("watch-workspace"),
                AgentToolDeclaration::new(AgentEffectSafetyClass::ReadOnly)
                    .with_environment(environment),
                1,
            ))
            .expect("observation is the read-only class and needs no protocol");

        // A protocol on a tool that touches no environment is a wiring
        // mistake named at registration.
        let refused = AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(
                    descriptor("plain-tool"),
                    AgentToolDeclaration::new(AgentEffectSafetyClass::ReadOnly),
                    1,
                )
                .with_environment_concurrency(AgentEnvironmentConcurrencyProtocol::Lease),
            )
            .expect_err("a protocol needs an environment");
        assert_eq!(refused.code(), "environment-concurrency-unexpected");

        // An environment-kind descriptor with no declared ref would escape
        // all environment gating.
        let environment_kind = AgentToolDescriptor::new(
            tool_id("env-tool"),
            AgentToolKind::Environment,
            "Reads a workspace.",
            schema("workspace-in"),
            schema("workspace-out"),
        )
        .expect("the descriptor is valid");
        let refused = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                environment_kind,
                AgentToolDeclaration::new(AgentEffectSafetyClass::ReadOnly),
                1,
            ))
            .expect_err("an environment-kind tool names its refs");
        assert_eq!(refused.code(), "environment-ref-missing");
    }

    #[test]
    fn a_duplicate_registration_is_refused() {
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::unclassified(descriptor("charge-card")))
            .expect("the tool registers");
        let error = registry
            .register(AgentToolBinding::unclassified(descriptor("charge-card")))
            .expect_err("a duplicate is refused");
        assert_eq!(error.code(), "tool-already-registered");
    }

    #[test]
    fn the_descriptor_digest_moves_with_the_model_visible_shape() {
        let first = descriptor("charge-card");
        let same = descriptor("charge-card");
        assert_eq!(first.schema_digest(), same.schema_digest());

        let revised = descriptor("charge-card").with_version(AgentRevisionNumber::new(2));
        assert_ne!(first.schema_digest(), revised.schema_digest());
    }

    #[test]
    fn model_visibility_is_declared_and_not_revoked() {
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::unclassified(descriptor("charge-card")))
            .expect("the tool registers")
            .register(AgentToolBinding::unclassified(descriptor("refund-card")))
            .expect("the tool registers");

        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.tools.insert(
            tool_id("charge-card"),
            AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent),
        );

        // Declared and unrevoked: visible.
        let visible = registry.model_visible(&envelope, &AgentSettings::default());
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].tool, tool_id("charge-card"));

        // Revoked: invisible, though still declared and registered.
        let mut settings = AgentSettings::default();
        settings.revoked_tools.insert(tool_id("charge-card"));
        assert!(registry.model_visible(&envelope, &settings).is_empty());
    }

    #[test]
    fn a_coordination_tool_never_dispatches_as_a_generic_tool() {
        // A deployment that registers the delegation tool but does not wire
        // the run's delegation configuration lets its calls fall through to
        // the generic path — where this refusal is the defense in depth
        // behind the structural guarantee that model output cannot construct
        // a peer send ([specification 14.4]).
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::Idempotent);
        let coordination = AgentToolDescriptor::new(
            tool_id("delegate"),
            AgentToolKind::AgentCoordination,
            "Delegates a skill to a specialist.",
            schema("delegate-input"),
            schema("delegate-output"),
        )
        .expect("the descriptor is valid");
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::new(coordination, declaration.clone(), 1))
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("delegate"), declaration)]));
        let settings = settings_for(&definition);
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };

        let authority = AgentToolAuthority::new(registry);
        let intent = tool_intent(
            "delegate",
            &AgentEffectSpec::idempotent(1).expect("the spec is valid"),
        );
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("a coordination tool on the generic path is refused");
        assert_eq!(refusal.code, "coordination-tool-not-intercepted");
    }

    /// The shared-environment doors, per attempt and in order: the binding may
    /// not touch an environment the definition's own declaration for that tool
    /// never named, the declaration must sit inside the definition envelope, a
    /// setup may narrow it away, and the run's goal-scope envelope binds last.
    #[test]
    fn the_environment_doors_refuse_in_order_at_every_attempt() {
        let environment = AgentEnvironmentRef::new("workspace-1").expect("the ref is valid");
        let other = AgentEnvironmentRef::new("workspace-2").expect("the ref is valid");
        let declared = AgentToolDeclaration::new(AgentEffectSafetyClass::Idempotent)
            .with_environment(environment.clone());
        let registry = AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(descriptor("charge-card"), declared.clone(), 1)
                    .with_environment_concurrency(AgentEnvironmentConcurrencyProtocol::Lease),
            )
            .expect("the tool registers");
        let authority = AgentToolAuthority::new(registry);
        let intent = tool_intent(
            "charge-card",
            &AgentEffectSpec::idempotent(1).expect("the spec is valid"),
        );
        let authorize = |context: &AgentAuthorityContext<'_>| {
            authority.authorize(
                context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
        };

        // The definition declares the tool but grants no environment at all:
        // the declared reference is outside the envelope.
        let definition =
            definition_with(BTreeMap::from([(tool_id("charge-card"), declared.clone())]));
        let settings = settings_for(&definition);
        let refusal = authorize(&AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        })
        .expect_err("an ungranted environment is refused");
        assert_eq!(refusal.code, AgentEnvelopeDimension::Environment.as_label());

        // Granting it in the envelope opens the door.
        let mut granted =
            definition_with(BTreeMap::from([(tool_id("charge-card"), declared.clone())]));
        let mut envelope = granted.envelope().clone();
        envelope.environments.insert(environment.clone());
        granted = AgentDefinitionRevision::initial(
            AgentDefinition::new(
                AgentDefinitionId::new("support-v1").expect("the definition id is valid"),
                "Resolves tickets.",
                envelope.clone(),
            )
            .expect("the definition is valid"),
            provenance(),
        );
        let settings = settings_for(&granted);
        let base = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &granted,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        authorize(&base).expect("the granted environment dispatches");

        // A setup that narrows the environment away revokes the very next
        // attempt, even though the definition still grants it.
        let mut narrowed = envelope.clone();
        narrowed.environments.clear();
        let setup = AgentSetupRevision::new(
            AgentRevisionNumber::INITIAL,
            &granted,
            narrowed,
            provenance(),
        )
        .expect("the narrowing setup is valid");
        let refusal = authorize(&AgentAuthorityContext {
            setup: Some(&setup),
            ..base
        })
        .expect_err("a setup may narrow the environment away");
        assert_eq!(refusal.code, "setup-excludes-environment");

        // The goal scope binds last: a non-empty narrowing that does not name
        // the environment refuses, and one that names it passes.
        let goal_scoped = crate::delegation::AgentRunDelegationEnvelope {
            environments: BTreeSet::from([other]),
            ..Default::default()
        };
        let refusal = authorize(&AgentAuthorityContext {
            delegation: Some(&goal_scoped),
            ..base
        })
        .expect_err("the goal's environment narrowing binds");
        assert_eq!(refusal.code, "goal-environment-not-allowed");
        let allowed = crate::delegation::AgentRunDelegationEnvelope {
            environments: BTreeSet::from([environment]),
            ..Default::default()
        };
        authorize(&AgentAuthorityContext {
            delegation: Some(&allowed),
            ..base
        })
        .expect("the goal narrowing that names the environment passes");
    }

    /// A binding may not reach an environment the definition's declaration for
    /// that tool never named — the deployment is stricter than the definition
    /// or equal to it, never wider.
    #[test]
    fn a_binding_cannot_widen_the_declarations_environments() {
        let declared_ref = AgentEnvironmentRef::new("workspace-1").expect("the ref is valid");
        let extra = AgentEnvironmentRef::new("workspace-2").expect("the ref is valid");
        let declared = AgentToolDeclaration::new(AgentEffectSafetyClass::Idempotent)
            .with_environment(declared_ref.clone());
        let bound = AgentToolDeclaration::new(AgentEffectSafetyClass::Idempotent)
            .with_environment(declared_ref.clone())
            .with_environment(extra);
        let registry = AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(descriptor("charge-card"), bound, 1)
                    .with_environment_concurrency(AgentEnvironmentConcurrencyProtocol::Lease),
            )
            .expect("the tool registers");
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.tools = BTreeMap::from([(tool_id("charge-card"), declared)]);
        envelope.environments.insert(declared_ref);
        let definition = AgentDefinitionRevision::initial(
            AgentDefinition::new(
                AgentDefinitionId::new("support-v1").expect("the definition id is valid"),
                "Resolves tickets.",
                envelope,
            )
            .expect("the definition is valid"),
            provenance(),
        );
        let settings = settings_for(&definition);
        let refusal = AgentToolAuthority::new(registry)
            .authorize(
                &AgentAuthorityContext {
                    status: AgentLifecycleStatus::Active,
                    definition: &definition,
                    settings: &settings,
                    setup: None,
                    checkpoint_grant: None,
                    delegation: None,
                },
                &scope(),
                None,
                None,
                &tool_intent(
                    "charge-card",
                    &AgentEffectSpec::idempotent(1).expect("the spec is valid"),
                ),
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("the binding may not widen the declaration");
        assert_eq!(refusal.code, AgentEnvelopeDimension::Environment.as_label());
    }

    /// The claim-append doors: the definition envelope grants the space, a
    /// setup may narrow it away, and the run's delegated grant binds last —
    /// with a chain that carries no grant statement failing closed.
    #[test]
    fn the_claim_append_doors_gate_the_knowledge_space() {
        let space =
            crate::identity::KnowledgeSpaceId::new("space-alpha").expect("the space id is valid");
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope.knowledge_spaces.insert(space.clone());
        let definition = AgentDefinitionRevision::initial(
            AgentDefinition::new(
                AgentDefinitionId::new("support-v1").expect("the definition id is valid"),
                "Resolves tickets.",
                envelope.clone(),
            )
            .expect("the definition is valid"),
            provenance(),
        );
        let settings = settings_for(&definition);
        let append = crate::effect::AgentClaimAppendRequest {
            space: space.clone(),
            subject: "finding".to_string(),
            predicate: "links".to_string(),
            object: crate::effect::AgentClaimObjectRequest::Node("evidence".to_string()),
            confidence_bps: 5_000,
            classification: crate::memory::MemoryClassification::Unclassified,
            evidence: Vec::new(),
            requested_by: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "researcher".to_string(),
                display_name: None,
            },
        };
        let provenance_record = crate::effect::AgentClaimAppendProvenance {
            agent: AgentId::new("support").expect("the agent id is valid"),
            goal: None,
            task: crate::identity::AgentTaskId::new("t").expect("the task id is valid"),
            run: AgentRunId::new("t-gen-1").expect("the run id is valid"),
            delegation: None,
        };
        let intent = AgentRunEffect::new(
            &scope(),
            1,
            0,
            AgentRunEffectRequest::ClaimAppend {
                append: Box::new(append),
                provenance: Box::new(provenance_record),
            },
            &AgentEffectSpec::idempotent(1).expect("the spec is valid"),
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives");
        let authority = AgentToolAuthority::new(AgentToolRegistry::new());
        let authorize = |context: &AgentAuthorityContext<'_>| {
            authority.authorize(
                context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
        };
        let base = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        authorize(&base).expect("the granted space appends");

        // A setup that narrows the space away revokes the next attempt.
        let mut narrowed = envelope.clone();
        narrowed.knowledge_spaces.clear();
        let setup = AgentSetupRevision::new(
            AgentRevisionNumber::INITIAL,
            &definition,
            narrowed,
            provenance(),
        )
        .expect("the narrowing setup is valid");
        let refusal = authorize(&AgentAuthorityContext {
            setup: Some(&setup),
            ..base
        })
        .expect_err("a setup may narrow the space away");
        assert_eq!(refusal.code, "setup-excludes-knowledge-space");

        // The delegated grant binds last: a grant that does not name the
        // space refuses, and a delegated chain with no grant statement at all
        // fails closed.
        let ungranted = crate::delegation::AgentRunDelegationEnvelope {
            knowledge_spaces: Some(BTreeSet::new()),
            ..Default::default()
        };
        let refusal = authorize(&AgentAuthorityContext {
            delegation: Some(&ungranted),
            ..base
        })
        .expect_err("an ungranted space is refused");
        assert_eq!(refusal.code, "claim-space-not-delegated");

        let unstated = crate::delegation::AgentRunDelegationEnvelope {
            lineage: vec![
                crate::identity::AgentDelegationId::new("delegation-1").expect("the id is valid")
            ],
            ..Default::default()
        };
        let refusal = authorize(&AgentAuthorityContext {
            delegation: Some(&unstated),
            ..base
        })
        .expect_err("a delegated chain with no grant statement fails closed");
        assert_eq!(refusal.code, "claim-space-not-delegated");

        let granted = crate::delegation::AgentRunDelegationEnvelope {
            knowledge_spaces: Some(BTreeSet::from([space])),
            ..Default::default()
        };
        authorize(&AgentAuthorityContext {
            delegation: Some(&granted),
            ..base
        })
        .expect("the delegated grant that names the space passes");
    }

    #[test]
    fn an_intent_cannot_downgrade_the_bindings_safety_class() {
        // The binding declares the tool non-idempotent; an intent claiming a
        // read-only class — however it was produced — is refused. This is the
        // "model output cannot widen anything" rule at the intent layer.
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("charge-card"),
                declaration.clone(),
                1,
            ))
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let settings = settings_for(&definition);
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };

        let authority = AgentToolAuthority::new(registry);
        let intent = tool_intent("charge-card", &AgentEffectSpec::read_only());
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("a downgraded intent is refused");
        assert_eq!(refusal.code, "downgraded-effect-safety");
        assert!(!refusal.retryable);
    }

    #[test]
    fn a_grant_validates_its_exact_intent_expiry_and_use_count() {
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("charge-card"),
                declaration.clone(),
                1,
            ))
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let settings = settings_for(&definition);
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };

        let authority = AgentToolAuthority::new(registry).with_grant_ttl_ms(1_000);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        let granted = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect("the dispatch is granted");
        let grant = &granted.grant;

        // The grant binds the descriptor identity and the exact intent.
        let descriptor = grant.descriptor.as_ref().expect("a tool grant has one");
        assert_eq!(descriptor.tool, tool_id("charge-card"));
        assert_eq!(grant.allowed_use_count, 1);

        // Valid for its first attempt, inside its window.
        grant
            .validate_for(&scope(), &intent, 1, AgentTimestampMillis::new(500))
            .expect("the grant covers the attempt");

        // Spent uses and elapsed windows fail closed.
        assert_eq!(
            grant
                .validate_for(&scope(), &intent, 2, AgentTimestampMillis::new(500))
                .expect_err("a spent grant is refused")
                .code,
            "grant-uses-exhausted"
        );
        // The grant is valid *through* its expiry instant — a grant minted
        // and spent at the same `now` must never refuse itself — and refused
        // strictly after it.
        grant
            .validate_for(&scope(), &intent, 1, AgentTimestampMillis::new(1_010))
            .expect("the expiry instant is still covered");
        assert_eq!(
            grant
                .validate_for(&scope(), &intent, 1, AgentTimestampMillis::new(1_011))
                .expect_err("an expired grant is refused")
                .code,
            "grant-expired"
        );

        // A different generation is a different intent: the grant refuses it.
        let mut later = intent.clone();
        later.generation = later.generation.next();
        assert_eq!(
            grant
                .validate_for(&scope(), &later, 1, AgentTimestampMillis::new(500))
                .expect_err("a superseded intent is refused")
                .code,
            "grant-intent-mismatch"
        );
    }

    fn resolver() -> PrincipalRef {
        PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "approver".to_string(),
            display_name: None,
        }
    }

    fn tool_intent_amount(tool: &str, spec: &AgentEffectSpec, amount: i64) -> AgentRunEffect {
        let call = AgentToolCallRequest::new(
            crate::model::AgentToolCallId::new("call-1").expect("the call id is valid"),
            tool_id(tool),
            serde_json::json!({ "amount": amount }),
        )
        .expect("the call is bounded");
        AgentRunEffect::new(
            &scope(),
            1,
            0,
            AgentRunEffectRequest::Tool {
                call: Box::new(call),
            },
            spec,
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives")
    }

    /// Opens an approval checkpoint bound to `intent` and resolves it `Approve`,
    /// returning the digest-bound grant the resolution issues.
    fn approved_grant(
        intent: &AgentRunEffect,
        expires_at: AgentTimestampMillis,
        allowed_use_count: u32,
    ) -> AgentCheckpointGrant {
        grant_of_kind(
            AgentCheckpointKind::Approval,
            intent,
            expires_at,
            allowed_use_count,
        )
    }

    /// Opens a checkpoint of `kind` bound to `intent` and resolves it `Approve`,
    /// returning the digest-bound grant the resolution issues.
    fn grant_of_kind(
        kind: AgentCheckpointKind,
        intent: &AgentRunEffect,
        expires_at: AgentTimestampMillis,
        allowed_use_count: u32,
    ) -> AgentCheckpointGrant {
        let mut checkpoint = AgentCheckpoint::open(
            HumanCheckpointId::new("ck-1"),
            kind,
            scope(),
            intent,
            "Approve charging the card.",
            resolver(),
            AgentTimestampMillis::new(1),
        )
        .expect("the checkpoint opens");
        let report = checkpoint
            .resolve(
                AgentOperationId::new(
                    AgentOperationKind::CheckpointResolution,
                    ["acme", "support", "t-gen-1", "ck-1"],
                )
                .expect("the decision key derives"),
                resolver(),
                AgentCheckpointDecision::Approval(AgentApprovalDecision::Approve {
                    credential_binding: None,
                    expires_at,
                    allowed_use_count,
                }),
                AgentTimestampMillis::new(2),
            )
            .expect("the checkpoint resolves");
        match report.outcome {
            AgentCheckpointOutcome::Granted(grant) => *grant,
            other => panic!("expected a grant, got {other:?}"),
        }
    }

    fn checkpoint_required_fixture() -> (AgentToolRegistry, AgentDefinitionRevision) {
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(descriptor("charge-card"), declaration.clone(), 1)
                    .with_checkpoint_required(),
            )
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        (registry, definition)
    }

    #[test]
    fn a_checkpoint_required_tool_fails_closed_without_a_grant_and_dispatches_under_one() {
        let (registry, definition) = checkpoint_required_fixture();
        let settings = settings_for(&definition);
        let authority = AgentToolAuthority::new(registry).with_grant_ttl_ms(1_000);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());

        // No grant: the tool stays undispatchable.
        let without = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let refusal = authority
            .authorize(
                &without,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect_err("a checkpoint-required tool with no grant is refused");
        assert_eq!(refusal.code, "checkpoint-required");
        assert!(
            !refusal.retryable,
            "a missing checkpoint is a definitive refusal"
        );

        // A valid digest-bound grant satisfies the gate.
        let grant = approved_grant(&intent, AgentTimestampMillis::new(1_000), 1);
        let with = without.with_checkpoint_grant(&grant);
        authority
            .authorize(
                &with,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect("a checkpoint-required tool dispatches under a valid grant");
    }

    #[test]
    fn an_authorization_required_tool_needs_a_security_authorization_grant() {
        // Specification 12.4: the gate is stricter than the checkpoint gate —
        // a valid grant satisfies it only when a `SecurityAuthorization`
        // checkpoint issued it.
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(descriptor("charge-card"), declaration.clone(), 1)
                    .with_authorization_required(),
            )
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let settings = settings_for(&definition);
        let authority = AgentToolAuthority::new(registry).with_grant_ttl_ms(1_000);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());

        // No grant: undispatchable, with the authorization-specific code.
        let without = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let refusal = authority
            .authorize(
                &without,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect_err("an authorization-required tool with no grant is refused");
        assert_eq!(refusal.code, "authorization-required");

        // A valid *approval* grant: still refused. A human approval can never
        // stand in for the capability or credential a security authorization
        // supplies.
        let approval = approved_grant(&intent, AgentTimestampMillis::new(1_000), 1);
        let with_approval = without.with_checkpoint_grant(&approval);
        let refusal = authority
            .authorize(
                &with_approval,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect_err("an approval-kind grant does not satisfy the authorization gate");
        assert_eq!(refusal.code, "authorization-required");

        // The same grant issued by a security-authorization checkpoint
        // dispatches.
        let authorization = grant_of_kind(
            AgentCheckpointKind::SecurityAuthorization,
            &intent,
            AgentTimestampMillis::new(1_000),
            1,
        );
        let with_authorization = without.with_checkpoint_grant(&authorization);
        authority
            .authorize(
                &with_authorization,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect("an authorization-required tool dispatches under an authorization grant");
    }

    #[test]
    fn a_changed_effect_digest_invalidates_an_old_approval() {
        // Scenario 12: the human approved charging 42; the intent now charges
        // 99 under the same effect identity. The stale grant no longer binds.
        let (registry, definition) = checkpoint_required_fixture();
        let settings = settings_for(&definition);
        let authority = AgentToolAuthority::new(registry).with_grant_ttl_ms(1_000);

        let approved_intent =
            tool_intent_amount("charge-card", &AgentEffectSpec::non_idempotent(), 42);
        let grant = approved_grant(&approved_intent, AgentTimestampMillis::new(1_000), 1);

        // Same effect id and generation, different arguments.
        let changed_intent =
            tool_intent_amount("charge-card", &AgentEffectSpec::non_idempotent(), 99);
        assert_eq!(approved_intent.effect_id, changed_intent.effect_id);
        assert_eq!(approved_intent.generation, changed_intent.generation);

        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: Some(&grant),
            delegation: None,
        };
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &changed_intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect_err("a changed argument digest invalidates the approval");
        assert_eq!(refusal.code, "checkpoint-argument-digest-mismatch");

        // The unchanged intent still dispatches under the same grant, so the
        // invalidation is the digest change, not a broken grant.
        let ok_context = context.with_checkpoint_grant(&grant);
        authority
            .authorize(
                &ok_context,
                &scope(),
                None,
                None,
                &approved_intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect("the approved intent still binds");
    }

    #[test]
    fn an_immediate_revocation_refuses_even_under_a_valid_checkpoint_grant() {
        // Scenario 13: a valid approval cannot outrun an immediate revocation.
        // The tool is revoked in the current settings; the grant is beside the
        // point, because revocation is checked before the checkpoint gate.
        let (registry, definition) = checkpoint_required_fixture();
        let settings = settings_for(&definition);
        let revoked = settings
            .apply(
                &definition,
                vec![AgentSettingsChange::RevokeTool(tool_id("charge-card"))],
                provenance(),
            )
            .expect("the revocation applies");
        let authority = AgentToolAuthority::new(registry).with_grant_ttl_ms(1_000);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        let grant = approved_grant(&intent, AgentTimestampMillis::new(1_000), 1);

        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &revoked,
            setup: None,
            checkpoint_grant: Some(&grant),
            delegation: None,
        };
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect_err("a revoked tool is refused despite a valid grant");
        assert_eq!(refusal.code, "tool-revoked");
    }

    #[test]
    fn a_spent_checkpoint_grant_does_not_cover_a_retry_attempt() {
        // Specification 12.3: the grant's allowed use count is enforced against
        // the attempt the pipeline is about to make — a grant covering one
        // attempt authorizes the first and refuses the second, and a wider
        // grant covers exactly the attempts it names.
        let (registry, definition) = checkpoint_required_fixture();
        let settings = settings_for(&definition);
        let authority = AgentToolAuthority::new(registry).with_grant_ttl_ms(1_000);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        let grant = approved_grant(&intent, AgentTimestampMillis::new(1_000), 1);

        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: Some(&grant),
            delegation: None,
        };
        authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(10),
            )
            .expect("the first attempt dispatches under the grant");
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                2,
                AgentTimestampMillis::new(10),
            )
            .expect_err("a spent grant does not cover the retry");
        assert_eq!(refusal.code, "checkpoint-grant-uses-exhausted");

        let wider = approved_grant(&intent, AgentTimestampMillis::new(1_000), 2);
        let context = context.with_checkpoint_grant(&wider);
        authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                2,
                AgentTimestampMillis::new(10),
            )
            .expect("a two-use grant covers the retry");
    }

    #[test]
    fn a_setup_that_excludes_a_declared_tool_is_enforced_at_dispatch() {
        // Scenario 44's dispatch half: the definition declares the tool, the
        // run's setup narrows it away, and the dispatch refuses even though
        // construction-time validation accepted the setup as a legal
        // narrowing.
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("charge-card"),
                declaration.clone(),
                1,
            ))
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let settings = settings_for(&definition);
        let setup = AgentSetupRevision::new(
            AgentRevisionNumber::INITIAL,
            &definition,
            AgentAuthorityEnvelope::empty(),
            provenance(),
        )
        .expect("an empty envelope is a legal narrowing");
        assert_eq!(
            setup.schema_version(),
            CURRENT_AGENT_SETUP_SCHEMA_VERSION,
            "the setup carries its schema version"
        );
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: Some(&setup),
            checkpoint_grant: None,
            delegation: None,
        };

        let authority = AgentToolAuthority::new(registry);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("the setup's narrowing is enforced at dispatch");
        assert_eq!(refusal.code, "setup-excludes-tool");
    }

    #[test]
    fn an_immediate_safety_revocation_reaches_the_next_dispatch() {
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("charge-card"),
                declaration.clone(),
                1,
            ))
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let settings = settings_for(&definition);
        let revoked = settings
            .apply(
                &definition,
                vec![AgentSettingsChange::RevokeTool(tool_id("charge-card"))],
                provenance(),
            )
            .expect("the revocation applies");
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &revoked,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };

        let authority = AgentToolAuthority::new(registry);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("a revoked tool is refused");
        assert_eq!(refusal.code, "tool-revoked");
    }

    #[test]
    fn suspension_is_a_transient_refusal_and_termination_a_definitive_one() {
        let registry = AgentToolRegistry::new();
        let definition = definition_with(BTreeMap::new());
        let settings = settings_for(&definition);
        let authority = AgentToolAuthority::new(registry);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());

        let suspended = AgentAuthorityContext {
            status: AgentLifecycleStatus::Suspended,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let refusal = authority
            .authorize(
                &suspended,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("a suspended agent dispatches nothing");
        assert_eq!(refusal.code, "agent-dispatch-suspended");
        assert!(refusal.retryable, "a suspension may be resumed");

        let terminated = AgentAuthorityContext {
            status: AgentLifecycleStatus::Terminated,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let refusal = authority
            .authorize(
                &terminated,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("a terminated agent dispatches nothing");
        assert_eq!(refusal.code, "agent-terminated");
        assert!(!refusal.retryable);
    }

    /// The preamble's refusal of a terminated agent carries the lifecycle
    /// marker the run winds down on, and a suspension's does not (issue
    /// #231): the run keys on the marker, never on the code alone.
    #[test]
    fn the_lifecycle_refusal_carries_its_marker() {
        let registry = AgentToolRegistry::new();
        let definition = definition_with(BTreeMap::new());
        let settings = settings_for(&definition);
        let authority = AgentToolAuthority::new(registry);
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        let refusal_for = |status| {
            let context = AgentAuthorityContext {
                status,
                definition: &definition,
                settings: &settings,
                setup: None,
                checkpoint_grant: None,
                delegation: None,
            };
            authority
                .authorize(
                    &context,
                    &scope(),
                    None,
                    None,
                    &intent,
                    1,
                    AgentTimestampMillis::new(2),
                )
                .expect_err("a stopped agent dispatches nothing")
        };

        let terminated = refusal_for(AgentLifecycleStatus::Terminated);
        assert_eq!(terminated.code, AGENT_TERMINATED_CODE);
        assert!(!terminated.retryable);
        let marker = terminated
            .reason
            .as_ref()
            .expect("the refusal names the deciding party");
        assert_eq!(marker.code(), AGENT_LIFECYCLE_REFUSAL_REASON);
        assert!(marker.is_definitive());
        assert_eq!(
            terminated,
            AgentAuthorityRefusal::agent_terminated(terminated.message.clone()),
            "the preamble refuses through the public constructor"
        );

        let suspended = refusal_for(AgentLifecycleStatus::Suspended);
        assert_eq!(suspended.reason, None, "a suspension carries no marker");
    }

    /// The lifecycle check over every request kind and every status (issue
    /// #231). An active agent's requests all pass. A suspended agent's pass
    /// only for a workflow cancel, and the rest are refused as transient,
    /// `agent-dispatch-suspended`. A terminated agent's pass only for a
    /// workflow cancel and a compensation, and the rest are refused
    /// `agent-terminated` with the lifecycle marker. A widened or narrowed
    /// exemption fails here, whichever kind it moves.
    #[test]
    fn the_lifecycle_check_passes_only_a_wind_downs_sends() {
        // Written out per kind, not derived from the check, and naming every
        // variant, so a new kind decides here what a stopped agent may send.
        // The two flags are: passes while suspended, passes once terminated.
        let expected = |request: &AgentRunEffectRequest| match request {
            AgentRunEffectRequest::Model { .. } => ("model", false, false),
            AgentRunEffectRequest::Tool { .. } => ("tool", false, false),
            AgentRunEffectRequest::Compensation { .. } => ("compensation", false, true),
            AgentRunEffectRequest::MemoryPromotion { .. } => ("memory-promotion", false, false),
            AgentRunEffectRequest::Evaluation { .. } => ("evaluation", false, false),
            AgentRunEffectRequest::A2aSend { .. } => ("a2a-send", false, false),
            AgentRunEffectRequest::A2aHandoff { .. } => ("a2a-handoff", false, false),
            AgentRunEffectRequest::WorkflowStart { .. } => ("workflow-start", false, false),
            AgentRunEffectRequest::WorkflowCancel { .. } => ("workflow-cancel", true, true),
            AgentRunEffectRequest::ClaimAppend { .. } => ("claim-append", false, false),
        };
        let requests: Vec<AgentRunEffectRequest> = crate::effect::tests::guard_fixtures()
            .into_iter()
            .map(|(effect, _)| effect.request)
            .collect();
        let covered: BTreeSet<&str> = requests.iter().map(|request| expected(request).0).collect();
        assert_eq!(covered.len(), 10, "one request of every kind: {covered:?}");

        // The match on the status names every status too, so a new one must
        // say here what it lets through.
        let statuses = [
            AgentLifecycleStatus::Active,
            AgentLifecycleStatus::Suspended,
            AgentLifecycleStatus::Terminated,
        ];
        for request in &requests {
            let (kind, passes_suspended, passes_terminated) = expected(request);
            for status in statuses {
                let refusal = lifecycle_refusal(status, request);
                match status {
                    AgentLifecycleStatus::Active => {
                        assert_eq!(refusal, None, "an active agent's {kind} passes");
                    }
                    AgentLifecycleStatus::Suspended if passes_suspended => {
                        assert_eq!(refusal, None, "a suspended agent's {kind} passes");
                    }
                    AgentLifecycleStatus::Suspended => {
                        let refusal = refusal
                            .unwrap_or_else(|| panic!("a suspended agent's {kind} is refused"));
                        assert_eq!(
                            refusal,
                            AgentAuthorityRefusal::transient(
                                "agent-dispatch-suspended",
                                refusal.message.clone()
                            ),
                            "a suspended agent's {kind} is refused as transient, with no marker"
                        );
                    }
                    AgentLifecycleStatus::Terminated if passes_terminated => {
                        assert_eq!(refusal, None, "a terminated agent's {kind} passes");
                    }
                    AgentLifecycleStatus::Terminated => {
                        let refusal = refusal
                            .unwrap_or_else(|| panic!("a terminated agent's {kind} is refused"));
                        assert_eq!(
                            refusal,
                            AgentAuthorityRefusal::agent_terminated(refusal.message.clone()),
                            "a terminated agent's {kind} is refused definitively"
                        );
                        assert_eq!(
                            refusal
                                .reason
                                .as_ref()
                                .map(crate::failure::AgentFailureReason::code),
                            Some(AGENT_LIFECYCLE_REFUSAL_REASON),
                            "a terminated agent's {kind} refusal carries the lifecycle marker"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn an_intent_naming_the_wrong_reconciliation_protocol_is_refused() {
        // The binding's protocol is the system of record an ambiguous loss is
        // reconciled against; an intent naming another ledger would have its
        // "proven absent" answered by the wrong one.
        let protocol =
            AgentReconciliationProtocolRef::new("payment-ledger").expect("the ref is valid");
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::Reconcileable);
        let registry = AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(descriptor("charge-card"), declaration.clone(), 3)
                    .with_reconciliation_protocol(protocol),
            )
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let settings = settings_for(&definition);
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };

        let authority = AgentToolAuthority::new(registry);
        let other = AgentReconciliationProtocolRef::new("other-ledger").expect("the ref is valid");
        let intent = tool_intent(
            "charge-card",
            &AgentEffectSpec::reconcileable(other, 3).expect("the spec is valid"),
        );
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("a divergent reconciliation protocol is refused");
        assert_eq!(refusal.code, "tool-policy-conflict");
    }

    #[test]
    fn an_intent_that_ignores_the_bindings_timeout_bound_is_refused() {
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(
                AgentToolBinding::new(descriptor("charge-card"), declaration.clone(), 1)
                    .with_timeout_ms(1_000),
            )
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let settings = settings_for(&definition);
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let authority = AgentToolAuthority::new(registry);

        // An unbounded intent against a binding that demanded a bound is a
        // widening; a narrower timeout is a legal narrowing.
        let unbounded = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());
        let refusal = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &unbounded,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("an unbounded attempt is refused");
        assert_eq!(refusal.code, "tool-policy-conflict");

        let narrowed = tool_intent(
            "charge-card",
            &AgentEffectSpec::non_idempotent().with_timeout_ms(500),
        );
        authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &narrowed,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect("a narrower timeout is granted");
    }

    #[test]
    fn a_guardrail_policy_the_chain_does_not_implement_is_refused() {
        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("charge-card"),
                declaration.clone(),
                1,
            ))
            .expect("the tool registers");
        let definition = definition_with(BTreeMap::from([(tool_id("charge-card"), declaration)]));
        let policy = AgentPolicyRef::new("pii-v2").expect("the policy ref is valid");
        let selected = AgentSettings {
            guardrail_policy: Some(policy.clone()),
            ..AgentSettings::default()
        };
        let settings = SettingsRevision::initial(&definition, selected, provenance())
            .expect("the settings are valid");
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let intent = tool_intent("charge-card", &AgentEffectSpec::non_idempotent());

        // No chain at all: the selected policy is provably not implemented.
        let refusal = AgentToolAuthority::new(registry.clone())
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("an unimplemented guardrail policy refuses dispatch");
        assert_eq!(refusal.code, "guardrail-policy-mismatch");
        assert!(!refusal.retryable);

        // A chain labeled with the selected policy implements it.
        let chain = AgentGuardrailChain::new(AgentRevisionNumber::INITIAL).with_policy_ref(policy);
        AgentToolAuthority::new(registry)
            .with_guardrails(chain)
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect("the labeled chain satisfies the selection");
    }

    #[test]
    fn a_model_request_transform_is_refused_not_ignored() {
        struct AlwaysTransform;

        impl AgentGuardrail for AlwaysTransform {
            fn evaluate(&self, _: &AgentGuardrailContext<'_>, _: &Value) -> AgentGuardrailOutcome {
                AgentGuardrailOutcome::Transform {
                    content: serde_json::json!({}),
                    reason_code: "redacted".to_string(),
                }
            }
        }

        let definition = definition_with(BTreeMap::new());
        let settings = settings_for(&definition);
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let chain = AgentGuardrailChain::new(AgentRevisionNumber::INITIAL)
            .with_stage(
                AgentGuardrailStage::new(
                    AgentGuardrailStageId::new("redactor").expect("the stage id is valid"),
                    AgentRevisionNumber::INITIAL,
                    Arc::new(AlwaysTransform),
                )
                .at_boundary(AgentGuardrailBoundary::ModelRequest),
            )
            .expect("the stage registers");
        let authority = AgentToolAuthority::new(AgentToolRegistry::new()).with_guardrails(chain);

        let scope = scope();
        let context_ref = AgentContextSnapshotRef::for_turn(&scope, 1).expect("the ref derives");
        let intent = AgentRunEffect::new(
            &scope,
            1,
            0,
            AgentRunEffectRequest::Model {
                context: context_ref,
                profile: None,
            },
            &AgentEffectSpec::read_only().with_guardrail_revision(AgentRevisionNumber::INITIAL),
            AgentRevisionNumber::INITIAL,
            AgentTimestampMillis::new(1),
        )
        .expect("the effect derives");

        let refusal = authority
            .authorize(
                &context,
                &scope,
                None,
                None,
                &intent,
                1,
                AgentTimestampMillis::new(2),
            )
            .expect_err("a model-request transform cannot be applied, so it refuses");
        assert_eq!(refusal.code, "guardrail-transform-unsupported");
        assert!(!refusal.retryable);
    }

    /// The grant a model call is authorized under carries what the profile
    /// record decided: its revision and digest, its credential binding when
    /// the intent names none, and the descriptor list the model may be shown.
    ///
    /// Read from the returned [`AgentGrantedDispatch`] rather than inferred
    /// from a refusal code, because a refusal proves only that a gate fired —
    /// nothing about what rides a grant that was issued.
    #[test]
    fn a_model_grant_records_the_profile_record_and_the_visible_tools() {
        let profile_id = AgentModelProfileId::new("anthropic-sonnet").expect("the id is valid");
        let profile_binding =
            AgentCredentialBindingRef::new("anthropic-key").expect("the binding is valid");
        let intent_binding =
            AgentCredentialBindingRef::new("tenant-key").expect("the binding is valid");
        let record = AgentModelProfile {
            profile_id: profile_id.clone(),
            revision: AgentRevisionNumber::new(3),
            provider: AgentModelProviderKind::Anthropic,
            model: "claude-sonnet-5".to_string(),
            base_url: None,
            credential_binding: Some(profile_binding.clone()),
            default_sampling: AgentSamplingSettings::default(),
            capabilities: AgentModelCapabilities { tool_calls: true },
            attributes: BTreeMap::new(),
        };
        let catalog: Arc<dyn AgentModelProfileCatalog> = Arc::new(
            StaticAgentModelProfileCatalog::new()
                .with_profile(record.clone())
                .expect("the record is valid"),
        );

        let declaration = AgentToolDeclaration::new(AgentEffectSafetyClass::NonIdempotent);
        let registry = AgentToolRegistry::new()
            .register(AgentToolBinding::new(
                descriptor("charge-card"),
                declaration.clone(),
                1,
            ))
            .expect("the tool registers");
        let mut envelope = AgentAuthorityEnvelope::empty();
        envelope
            .tools
            .insert(tool_id("charge-card"), declaration.clone());
        envelope.model_profiles.insert(profile_id.clone());
        envelope.credential_bindings.insert(profile_binding.clone());
        envelope.credential_bindings.insert(intent_binding.clone());
        let definition = AgentDefinitionRevision::initial(
            AgentDefinition::new(
                AgentDefinitionId::new("support-v1").expect("the definition id is valid"),
                "Resolves tickets.",
                envelope.clone(),
            )
            .expect("the definition is valid"),
            provenance(),
        );
        let selected = AgentSettings {
            model_profile: Some(profile_id.clone()),
            ..AgentSettings::default()
        };
        let settings = SettingsRevision::initial(&definition, selected, provenance())
            .expect("the settings are valid");
        let context = AgentAuthorityContext {
            status: AgentLifecycleStatus::Active,
            definition: &definition,
            settings: &settings,
            setup: None,
            checkpoint_grant: None,
            delegation: None,
        };
        let authority = AgentToolAuthority::new(registry).with_model_profiles(catalog);

        // A credential-bearing model call carries the attempt bound, so the
        // grant is issued and can be read.
        let granted = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &model_intent(&AgentEffectSpec::read_only().with_timeout_ms(30_000)),
                1,
                AgentTimestampMillis::new(2),
            )
            .expect("the profiled model call is granted");
        assert_eq!(
            granted.grant.model_profile_revision,
            Some(AgentRevisionNumber::new(3)),
            "the record's revision rides the grant"
        );
        assert_eq!(
            granted.grant.model_profile_digest,
            Some(record.digest()),
            "the record's digest rides the grant"
        );
        assert_eq!(
            granted.model_credential_binding.as_ref(),
            Some(&profile_binding)
        );
        assert_eq!(
            granted.grant.credential_binding.as_ref(),
            Some(&profile_binding),
            "an intent naming no binding takes the profile's"
        );
        assert_eq!(
            granted
                .tools
                .iter()
                .map(|descriptor| descriptor.tool.clone())
                .collect::<Vec<_>>(),
            vec![tool_id("charge-card")],
            "the model is shown the registered, declared, unrevoked tool"
        );

        // The other precedence arm: an intent that names its own binding keeps
        // it, and the profile's binding is still reported separately.
        let owned = authority
            .authorize(
                &context,
                &scope(),
                None,
                None,
                &model_intent(
                    &AgentEffectSpec::read_only()
                        .with_timeout_ms(30_000)
                        .with_credential_binding(intent_binding.clone()),
                ),
                1,
                AgentTimestampMillis::new(2),
            )
            .expect("the intent's own binding is authorized");
        assert_eq!(
            owned.grant.credential_binding.as_ref(),
            Some(&intent_binding),
            "the intent's own binding is never replaced by the profile's"
        );
        assert_eq!(
            owned.model_credential_binding.as_ref(),
            Some(&profile_binding)
        );

        // A setup that omits the tool narrows what the model is shown, even
        // though the definition still declares it.
        let mut narrowed = AgentAuthorityEnvelope::empty();
        narrowed.model_profiles.insert(profile_id);
        narrowed.credential_bindings.insert(profile_binding);
        let setup = AgentSetupRevision::new(
            AgentRevisionNumber::INITIAL,
            &definition,
            narrowed,
            provenance(),
        )
        .expect("dropping a tool is a legal narrowing");
        let narrowed_context = context.with_setup(&setup);
        let narrowed_grant = authority
            .authorize(
                &narrowed_context,
                &scope(),
                None,
                None,
                &model_intent(&AgentEffectSpec::read_only().with_timeout_ms(30_000)),
                1,
                AgentTimestampMillis::new(2),
            )
            .expect("the model call is still granted");
        assert!(
            narrowed_grant.tools.is_empty(),
            "the run's setup narrows the model-visible list, not just dispatch"
        );
    }

    #[test]
    fn a_disposition_maps_its_stage_and_reason_onto_the_refusal() {
        let stage = AgentGuardrailStageId::new("pii-filter").expect("id");
        let blocked = AgentGuardrailDisposition::Blocked {
            stage: stage.clone(),
            reason_code: "denied-substring".to_string(),
            evidence: None,
        };
        let refusal =
            refuse_guardrail_disposition(&blocked, "the call", false).expect_err("a block refuses");
        assert_eq!(refusal.code, "guardrail-blocked");
        let reason = refusal.reason.expect("named");
        assert_eq!(reason.stage(), Some(&stage));
        assert_eq!(reason.code(), "denied-substring");

        let gated = AgentGuardrailDisposition::CheckpointRequired {
            stage: stage.clone(),
            reason_code: "needs-approval".to_string(),
        };
        let refusal = refuse_guardrail_disposition(&gated, "the call", false)
            .expect_err("no grant binds the intent");
        assert_eq!(refusal.code, "checkpoint-required");
        assert_eq!(
            refusal.reason.as_ref().map(|reason| reason.code()),
            Some("needs-approval")
        );
        assert!(refuse_guardrail_disposition(&gated, "the call", true).is_ok());
        assert!(refuse_guardrail_disposition(
            &AgentGuardrailDisposition::Allowed,
            "the call",
            false
        )
        .is_ok());
    }

    #[test]
    fn a_refusal_without_a_reason_serializes_as_it_always_did() {
        let refusal = AgentAuthorityRefusal::of("tool-undeclared", "no such tool");
        assert_eq!(
            serde_json::to_value(&refusal).expect("encodes"),
            serde_json::json!({
                "code": "tool-undeclared",
                "message": "no such tool",
                "retryable": false
            })
        );
    }
}
