//! Compiled graph effect bridge.
//!
//! This module maps effect-producing compiled graph nodes to first-class
//! [`AgentEffect`] values and schedules them through the existing durable
//! outbox boundary. It does not dispatch external work directly.
//!
//! # The reconciliation park
//!
//! An effect whose call may have run and whose answer was lost is reported
//! with [`AgentGraphEffectFailureDisposition::Reconcile`]; the bridge parks
//! the node on a person, but only once the effect's outbox entry is terminal
//! and never due (`Exhausted` or `Cancelled`), refusing otherwise with
//! [`AgentGraphEffectBridgeError::EffectNotTerminal`] before acceptance. The
//! dispatcher's contract: report an outcome-unknown exhaustion with
//! `reconcile`, never with `exhausted` first (that fails the run for good),
//! and record the entry exhausted before sending the command. The exhaust
//! mutator (`rakka-workflow`'s `record_outbox_exhausted`) admits an entry
//! that is `Dispatching` or `Dispatched`, since the doubt can arise after the
//! call began or after it was recorded sent; a `rakka-workflow` test pins
//! that. A parked node
//! still answers a real result: a late `EffectCompleted` completes it and a
//! definitive `EffectFailed` fails it. The person's decision arrives as
//! [`AgentCommandKind::GraphReconciliationDecided`] through
//! [`AgentGraphEffectBridge::accept_and_apply_reconciliation_decision`]:
//! `not-executed` resumes the node on its next effect generation and
//! `abandon` fails the node and the run (`reconciliation-abandoned` is the
//! recommended code).
//!
//! # Effect generations
//!
//! [`AgentGraphEffectBridge::effect_from_node_in_state`] mints the effect
//! under the node's `effect_generation` (an iterator with an effect body:
//! under its active iteration's, below). For a node without an effect body,
//! generation zero is exactly what [`AgentGraphEffectBridge::effect_from_node`]
//! yields, so no stored id moves; an iterator with an effect body has no
//! stateless mapping (`effect_from_node` refuses it), and an iteration's
//! generation zero carries no suffix either. From generation one the effect
//! id and dedupe key carry `;gen={g}`, a new outbox entry with a fresh retry
//! budget, while the idempotency key follows the target's declared safety
//! class ([`ATTR_AGENT_EFFECT_SAFETY_CLASS`]). Every effect-keyed command is
//! fenced by the generation read back from its effect id: a superseded
//! generation's command is a no-op. An iterator with an effect body is fenced
//! by its active iteration's expected id instead (below). A node's attempt
//! bound travels as the target attribute
//! [`crate::ATTR_AGENT_EFFECT_MAX_ATTEMPTS`], validated here and applied by
//! the shared outbox conversion.
//!
//! # An iterator with an effect body
//!
//! An [`AgentCompiledNodeKind::Iterator`] whose policy declares a body kind
//! (issue #71 item 2) is scheduled as an effect node of that kind, one
//! iteration at a time:
//!
//! - **Its effect** takes the body kind's effect kind and wait reason, and
//!   its target carries the body kind's label as `node_kind` (and as the
//!   default target class's kind).
//! - **Its loop key** is the active iteration's `<node>:<index>`, derived from
//!   the graph state and never taken from the request: a request naming
//!   another loop instance is refused, and so is a schedule with no active
//!   iteration. Its generation is the iteration's own `effect_generation`;
//!   the node's stays 0.
//! - **Its commands** (`EffectCompleted`, `EffectFailed`, a reconciliation
//!   decision) act only when they name the active iteration's expected id,
//!   the id this bridge would mint for it now; any other id of the node's (an
//!   earlier iteration's, or a superseded generation's) is a no-op. That
//!   replaces the node-generation fence, and the command completes, fails or
//!   resumes the iteration through the scheduler's iteration transitions.
//! - **A lost generation is refused** (issue #234). The re-encode of a build
//!   that does not know an iteration's generation can put a re-offered
//!   iteration back on an earlier one. Two states it leaves are refused, and
//!   the refusal writes nothing:
//!   - a command naming the active iteration's effect, already listed on the
//!     node, at a generation above the iteration's is refused under
//!     `effect-generation-ahead`, before the inbox accepts it;
//!   - a schedule while the node is `Running` that would mint an effect the
//!     node already lists is refused under `effect-already-scheduled`,
//!     before the outbox write.
//!
//!   A plain effect node keeps its answers to the same loss.
//! - **Recovery** treats an effect whose `loop_instance_id` attribute names
//!   its own node as exactly `<node>:<index>` as an iteration's: it is
//!   linked only when the node's active, running iteration has that index
//!   and the generation its id carries is that iteration's
//!   `effect_generation`, and is otherwise left alone. An effect whose loop
//!   attribute does not name its own node that way keeps the rule every
//!   effect node has.
//!
//! An iterator without a body maps to no effect, as before.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{self, Display, Formatter};

use rakka_persistence::DurableStateStore;
use rakka_workflow::{
    DeduplicationKey, OutboxMessageId, OutboxStatus, WorkflowClock, WorkflowMessageId,
    WorkflowState,
};
use serde::{Deserialize, Serialize};

use crate::graph_state::bounded_node_error_code;
use crate::{
    agent_run_workflow_id, validate_compiled_execution_plan, AgentCausationId, AgentCommand,
    AgentCommandKind, AgentCommandMetadata, AgentCompiledExecutionPlan, AgentCompiledNodeId,
    AgentCompiledNodeKind, AgentCompiledNodeTarget, AgentCompiledPlanNode, AgentCompiledPortId,
    AgentCorrelationId, AgentDeduplicationKey, AgentDurabilityMetadata, AgentEffect, AgentEffectId,
    AgentEffectKind, AgentEffectMetadata, AgentEffectSchedule, AgentEffectTarget, AgentFacadeError,
    AgentGraphLoopInstanceState, AgentGraphNodeState, AgentGraphNodeStatus,
    AgentGraphReconciliationDecision, AgentGraphRunState, AgentGraphScheduler,
    AgentGraphSchedulerError, AgentGraphSchedulerTransition, AgentGraphTerminalStatus,
    AgentGraphWaitReason, AgentHumanApprovalRequest, AgentHumanCheckpointError,
    AgentIdempotencyKey, AgentInboxAcceptance, AgentInboxError, AgentOutboxAcceptance,
    AgentOutboxError, AgentRunId, AgentRunInbox, AgentTelemetryContext, AgentTenantId,
    AgentTimerEntry, AgentTimerError, AgentTimerId, AgentTimerPolicy, AgentTimerStore,
    AgentTimerStoreState, AgentTimestampMillis, ArtifactRef, HumanCheckpoint, HumanCheckpointId,
    HumanCheckpointStatus, AGENT_CREDENTIAL_BINDING_REF_ATTRIBUTE,
    AGENT_GRAPH_NODE_ERROR_CODE_MAX_LENGTH, ATTR_AGENT_EFFECT_MAX_ATTEMPTS,
    CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION,
};

const ATTR_COMPILED_NODE_ID: &str = "compiled_node_id";
const ATTR_COMPILED_PLAN_FINGERPRINT: &str = "compiled_plan_fingerprint";
const ATTR_LOOP_INSTANCE_ID: &str = "loop_instance_id";
const ATTR_NODE_KIND: &str = "node_kind";
const ATTR_TARGET_CLASS: &str = "target_class";
const ROOT_LOOP_INSTANCE_ID: &str = "root";
const ATTR_FAILURE_DISPOSITION: &str = "failure_disposition";
const ATTR_DECISION_STATUS: &str = "decision_status";
const EFFECT_GENERATION_SUFFIX: &str = ";gen=";

/// Node-target attribute naming the effect's safety class, in `rakka-agent`'s
/// dispatch-ticket vocabulary: `read-only`, `idempotent`, `non-idempotent` or
/// `reconcileable`.
///
/// The bridge reads it when it mints an effect generation above zero: only
/// `idempotent` gets a generation-suffixed idempotency key; every other class,
/// and an absent attribute, keeps the generation-zero key so a target that
/// deduplicates by key refuses to run the call a second time. Any other value
/// refuses the schedule with `invalid-effect-safety-class`.
pub const ATTR_AGENT_EFFECT_SAFETY_CLASS: &str = "agent_effect_safety_class";

/// Result type for compiled graph effect bridge operations.
pub type AgentGraphEffectBridgeResult<T> = Result<T, AgentGraphEffectBridgeError>;

/// Stable failures returned while mapping graph nodes to durable effects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentGraphEffectBridgeError {
    /// Compiled plan validation failed before effect mapping.
    InvalidCompiledPlan {
        /// Stable compiled-plan validation code.
        validation_code: &'static str,
        /// Bounded diagnostic reason.
        reason: String,
    },
    /// Durable graph state does not match the compiled plan.
    PlanStateMismatch {
        /// Mismatched field.
        field: &'static str,
        /// Bounded diagnostic reason.
        reason: String,
    },
    /// Effect scheduling was requested against the wrong run inbox.
    RunInboxMismatch {
        /// Expected durable workflow id.
        expected_workflow_id: String,
        /// Actual durable workflow id.
        actual_workflow_id: String,
    },
    /// Effect scheduling was requested for a terminal graph.
    TerminalGraph {
        /// Terminal graph status.
        status: AgentGraphTerminalStatus,
    },
    /// A caller referenced a node not present in the compiled plan.
    UnknownNode {
        /// Unknown node id.
        node_id: AgentCompiledNodeId,
    },
    /// Durable graph state is missing a node from the compiled plan.
    MissingNodeState {
        /// Missing node id.
        node_id: AgentCompiledNodeId,
    },
    /// The compiled node kind does not map to a durable outbox effect.
    UnsupportedNodeKind {
        /// Node id.
        node_id: AgentCompiledNodeId,
        /// Unsupported node kind.
        kind: AgentCompiledNodeKind,
    },
    /// An effect-producing node is missing its logical target.
    MissingTarget {
        /// Node id.
        node_id: AgentCompiledNodeId,
        /// Node kind.
        kind: AgentCompiledNodeKind,
    },
    /// The node state is not in a status that can schedule an effect.
    InvalidNodeStatus {
        /// Node id.
        node_id: AgentCompiledNodeId,
        /// Current node status.
        status: AgentGraphNodeStatus,
    },
    /// Agent effect facade validation rejected the mapped effect.
    InvalidEffect {
        /// Validation failure.
        error: AgentFacadeError,
    },
    /// Agent command facade validation rejected the mapped command.
    InvalidCommand {
        /// Validation failure.
        error: AgentFacadeError,
    },
    /// Durable inbox command acceptance failed.
    Inbox {
        /// Durable inbox failure.
        error: AgentInboxError,
    },
    /// Durable outbox scheduling failed.
    Outbox {
        /// Durable outbox failure.
        error: AgentOutboxError,
    },
    /// Scheduler rejected a graph transition.
    Scheduler {
        /// Scheduler failure.
        error: AgentGraphSchedulerError,
    },
    /// A `Reconcile` disposition named an effect whose outbox entry is still live.
    EffectNotTerminal {
        /// Effect id.
        effect_id: AgentEffectId,
        /// Current outbox entry status.
        status: OutboxStatus,
    },
    /// Command kind did not match the requested graph effect operation.
    UnexpectedCommandKind {
        /// Expected command type name.
        expected: &'static str,
        /// Actual command type name.
        actual: &'static str,
    },
    /// No graph node has the referenced scheduled effect id.
    UnknownEffect {
        /// Unknown effect id.
        effect_id: AgentEffectId,
    },
    /// No graph node has the referenced durable timer id.
    UnknownTimer {
        /// Unknown timer id.
        timer_id: AgentTimerId,
    },
    /// No graph node has the referenced human checkpoint id.
    UnknownCheckpoint {
        /// Unknown checkpoint id.
        checkpoint_id: HumanCheckpointId,
    },
    /// Failure command did not carry a supported failure disposition.
    InvalidFailureDisposition {
        /// Unsupported disposition label.
        disposition: Option<String>,
    },
    /// Durable timer mapping or persistence failed.
    Timer {
        /// Timer failure.
        error: AgentTimerError,
    },
    /// Human checkpoint mapping failed.
    HumanCheckpoint {
        /// Human checkpoint failure.
        error: AgentHumanCheckpointError,
    },
    /// An effect-keyed command names the active iteration of an iterator
    /// with an effect body at a generation above the iteration's own.
    ///
    /// The node already lists the effect, so the iteration once reached that
    /// generation and has since lost it: the re-encode of a build that does
    /// not know an iteration's generation leaves this state (issue #234).
    /// The command is refused before the inbox accepts it.
    EffectGenerationAhead {
        /// The iterator node.
        node_id: AgentCompiledNodeId,
        /// The effect the command names.
        effect_id: AgentEffectId,
        /// The active iteration's index.
        iteration_index: u32,
        /// The generation the effect id carries.
        generation: u32,
        /// The generation the active iteration is on.
        current: u32,
    },
    /// A schedule of an iterator with an effect body while it is `Running`
    /// would mint an effect the node already lists.
    ///
    /// A running node's active iteration has never had its expected effect
    /// scheduled, so a listed one means the iteration lost a generation: the
    /// re-encode of a build that does not know an iteration's generation
    /// leaves this state (issue #234). Scheduling it would wait on an entry
    /// already spent: `Exhausted`, with its outcome decided as never
    /// executed, or removed where the application compacts its workflow
    /// state. The schedule is refused before the outbox write.
    EffectAlreadyScheduled {
        /// The iterator node.
        node_id: AgentCompiledNodeId,
        /// The effect the schedule would mint.
        effect_id: AgentEffectId,
        /// The active iteration's index.
        iteration_index: u32,
    },
    /// An `Abandon` decision carries a code longer than a node stores
    /// ([`AGENT_GRAPH_NODE_ERROR_CODE_MAX_LENGTH`]).
    ///
    /// The decision is refused before the inbox accepts it, so the same
    /// command can be sent again under a shorter code.
    AbandonCodeTooLong {
        /// The parked node.
        node_id: AgentCompiledNodeId,
        /// Length of the refused code, in bytes.
        length: usize,
    },
}

impl AgentGraphEffectBridgeError {
    /// Stable machine-readable error code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidCompiledPlan { .. } => "invalid-compiled-plan",
            Self::PlanStateMismatch { .. } => "graph-plan-state-mismatch",
            Self::RunInboxMismatch { .. } => "graph-effect-run-inbox-mismatch",
            Self::TerminalGraph { .. } => "terminal-graph",
            Self::UnknownNode { .. } => "unknown-graph-node",
            Self::MissingNodeState { .. } => "missing-graph-node-state",
            Self::UnsupportedNodeKind { .. } => "unsupported-graph-effect-node-kind",
            Self::MissingTarget { .. } => "missing-graph-effect-target",
            Self::InvalidNodeStatus { .. } => "invalid-graph-effect-node-status",
            Self::InvalidEffect { .. } => "invalid-graph-effect",
            Self::InvalidCommand { .. } => "invalid-graph-effect-command",
            Self::Inbox { error } => error.code(),
            Self::Outbox { error } => error.code(),
            Self::Scheduler { error } => error.code(),
            Self::EffectNotTerminal { .. } => "graph-effect-not-terminal",
            Self::UnexpectedCommandKind { .. } => "unexpected-graph-effect-command-kind",
            Self::UnknownEffect { .. } => "unknown-graph-effect",
            Self::UnknownTimer { .. } => "unknown-graph-timer",
            Self::UnknownCheckpoint { .. } => "unknown-graph-human-checkpoint",
            Self::InvalidFailureDisposition { .. } => "invalid-effect-failure-disposition",
            Self::Timer { error } => error.code(),
            Self::HumanCheckpoint { error } => error.code(),
            Self::EffectGenerationAhead { .. } => "effect-generation-ahead",
            Self::EffectAlreadyScheduled { .. } => "effect-already-scheduled",
            Self::AbandonCodeTooLong { .. } => "reconciliation-cause-too-long",
        }
    }
}

impl Display for AgentGraphEffectBridgeError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCompiledPlan {
                validation_code,
                reason,
            } => write!(
                f,
                "compiled graph plan failed validation ({validation_code}): {reason}"
            ),
            Self::PlanStateMismatch { field, reason } => {
                write!(
                    f,
                    "graph state field `{field}` does not match plan: {reason}"
                )
            }
            Self::RunInboxMismatch {
                expected_workflow_id,
                actual_workflow_id,
            } => write!(
                f,
                "effect request targets workflow `{expected_workflow_id}` but inbox is `{actual_workflow_id}`"
            ),
            Self::TerminalGraph { status } => {
                write!(
                    f,
                    "graph is already terminal with status `{}`",
                    status.as_label()
                )
            }
            Self::UnknownNode { node_id } => {
                write!(f, "compiled graph does not contain node `{node_id}`")
            }
            Self::MissingNodeState { node_id } => {
                write!(f, "graph state is missing node `{node_id}`")
            }
            Self::UnsupportedNodeKind { node_id, kind } => write!(
                f,
                "node `{node_id}` with kind `{}` cannot be mapped to a durable outbox effect",
                kind.as_label()
            ),
            Self::MissingTarget { node_id, kind } => write!(
                f,
                "node `{node_id}` with kind `{}` is missing a logical target",
                kind.as_label()
            ),
            Self::InvalidNodeStatus { node_id, status } => write!(
                f,
                "node `{node_id}` cannot schedule an effect while `{}`",
                status.as_label()
            ),
            Self::InvalidEffect { error } => write!(f, "mapped graph effect is invalid: {error}"),
            Self::InvalidCommand { error } => {
                write!(f, "graph effect command is invalid: {error}")
            }
            Self::Inbox { error } => write!(f, "graph effect command acceptance failed: {error}"),
            Self::Outbox { error } => write!(f, "graph effect outbox scheduling failed: {error}"),
            Self::Scheduler { error } => write!(f, "graph effect transition failed: {error}"),
            Self::EffectNotTerminal { effect_id, status } => write!(
                f,
                "effect `{effect_id}` cannot be parked while its outbox entry is `{status:?}`"
            ),
            Self::UnexpectedCommandKind { expected, actual } => write!(
                f,
                "expected graph effect command `{expected}` but received `{actual}`"
            ),
            Self::UnknownEffect { effect_id } => {
                write!(f, "graph state has no node waiting on effect `{effect_id}`")
            }
            Self::UnknownTimer { timer_id } => {
                write!(f, "graph state has no node waiting on timer `{timer_id}`")
            }
            Self::UnknownCheckpoint { checkpoint_id } => write!(
                f,
                "graph state has no node waiting on checkpoint `{checkpoint_id}`"
            ),
            Self::InvalidFailureDisposition { disposition } => write!(
                f,
                "effect failure disposition `{}` is invalid",
                disposition.as_deref().unwrap_or("<missing>")
            ),
            Self::Timer { error } => write!(f, "graph timer operation failed: {error}"),
            Self::HumanCheckpoint { error } => {
                write!(f, "graph human checkpoint operation failed: {error}")
            }
            Self::EffectGenerationAhead {
                node_id,
                effect_id,
                iteration_index,
                generation,
                current,
            } => write!(
                f,
                "effect `{effect_id}` names generation {generation} of iteration {iteration_index} of iterator `{node_id}`, which is on generation {current}: the iteration's generation is behind an effect the node already lists"
            ),
            Self::EffectAlreadyScheduled {
                node_id,
                effect_id,
                iteration_index,
            } => write!(
                f,
                "iterator `{node_id}` is running iteration {iteration_index}, but its effect `{effect_id}` is already listed: the iteration's generation is behind an effect it already scheduled"
            ),
            Self::AbandonCodeTooLong { node_id, length } => write!(
                f,
                "node `{node_id}` cannot be abandoned under a code of {length} bytes: the most is {AGENT_GRAPH_NODE_ERROR_CODE_MAX_LENGTH}"
            ),
        }
    }
}

impl Error for AgentGraphEffectBridgeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidEffect { error } | Self::InvalidCommand { error } => Some(error),
            Self::Inbox { error } => Some(error),
            Self::Outbox { error } => Some(error),
            Self::Scheduler { error } => Some(error),
            Self::Timer { error } => Some(error),
            Self::HumanCheckpoint { error } => Some(error),
            Self::InvalidCompiledPlan { .. }
            | Self::PlanStateMismatch { .. }
            | Self::RunInboxMismatch { .. }
            | Self::TerminalGraph { .. }
            | Self::UnknownNode { .. }
            | Self::MissingNodeState { .. }
            | Self::UnsupportedNodeKind { .. }
            | Self::MissingTarget { .. }
            | Self::InvalidNodeStatus { .. }
            | Self::EffectNotTerminal { .. }
            | Self::UnexpectedCommandKind { .. }
            | Self::UnknownEffect { .. }
            | Self::UnknownTimer { .. }
            | Self::UnknownCheckpoint { .. }
            | Self::InvalidFailureDisposition { .. }
            | Self::EffectGenerationAhead { .. }
            | Self::EffectAlreadyScheduled { .. }
            | Self::AbandonCodeTooLong { .. } => None,
        }
    }
}

impl From<AgentFacadeError> for AgentGraphEffectBridgeError {
    fn from(error: AgentFacadeError) -> Self {
        Self::InvalidEffect { error }
    }
}

impl From<AgentOutboxError> for AgentGraphEffectBridgeError {
    fn from(error: AgentOutboxError) -> Self {
        Self::Outbox { error }
    }
}

impl From<AgentInboxError> for AgentGraphEffectBridgeError {
    fn from(error: AgentInboxError) -> Self {
        Self::Inbox { error }
    }
}

impl From<AgentGraphSchedulerError> for AgentGraphEffectBridgeError {
    fn from(error: AgentGraphSchedulerError) -> Self {
        Self::Scheduler { error }
    }
}

impl From<AgentTimerError> for AgentGraphEffectBridgeError {
    fn from(error: AgentTimerError) -> Self {
        Self::Timer { error }
    }
}

impl From<AgentHumanCheckpointError> for AgentGraphEffectBridgeError {
    fn from(error: AgentHumanCheckpointError) -> Self {
        Self::HumanCheckpoint { error }
    }
}

/// Request metadata used to map one running graph node to a durable effect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentGraphEffectScheduleRequest {
    /// Durable run id used in the effect identity and inbox check.
    pub run_id: AgentRunId,
    /// Compiled node id being scheduled.
    pub node_id: AgentCompiledNodeId,
    /// Optional deterministic loop instance id.
    ///
    /// For an iterator with an effect body the bridge derives it from the
    /// active iteration, `<node>:<index>`: `None` takes that key, and a value
    /// naming any other loop instance is refused.
    pub loop_instance_id: Option<String>,
    /// Optional out-of-line request payload.
    pub payload_ref: Option<ArtifactRef>,
    /// First due timestamp for dispatch.
    pub due_at: Option<AgentTimestampMillis>,
    /// Timeout in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Expected result type name.
    pub expected_result_type: Option<String>,
    /// Attempt bound for this schedule; written onto the effect target as
    /// [`ATTR_AGENT_EFFECT_MAX_ATTEMPTS`] and winning over the plan's value.
    #[serde(default)]
    pub max_attempts: Option<u32>,
    /// Effect creation timestamp.
    pub created_at: AgentTimestampMillis,
    /// Command or event that caused this effect.
    pub causation_id: AgentCausationId,
    /// Correlation id shared across related commands, effects, logs, and audit events.
    pub correlation_id: AgentCorrelationId,
    /// Trace, baggage, and span-link context.
    pub telemetry_context: AgentTelemetryContext,
}

impl AgentGraphEffectScheduleRequest {
    /// Creates a graph effect schedule request.
    #[must_use]
    pub fn new(
        run_id: AgentRunId,
        node_id: impl Into<AgentCompiledNodeId>,
        created_at: AgentTimestampMillis,
        causation_id: AgentCausationId,
        correlation_id: AgentCorrelationId,
    ) -> Self {
        Self {
            run_id,
            node_id: node_id.into(),
            loop_instance_id: None,
            payload_ref: None,
            due_at: None,
            timeout_ms: None,
            expected_result_type: None,
            max_attempts: None,
            created_at,
            causation_id,
            correlation_id,
            telemetry_context: AgentTelemetryContext::default(),
        }
    }

    /// Sets the attempt bound for this schedule, overriding the bound the
    /// plan declares on the node target. Zero is refused at schedule time.
    #[must_use]
    pub const fn max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = Some(max_attempts);
        self
    }

    /// Sets a deterministic loop instance id.
    #[must_use]
    pub fn loop_instance_id(mut self, loop_instance_id: impl Into<String>) -> Self {
        self.loop_instance_id = Some(loop_instance_id.into());
        self
    }

    /// Sets an out-of-line request payload reference.
    #[must_use]
    pub fn payload_ref(mut self, payload_ref: ArtifactRef) -> Self {
        self.payload_ref = Some(payload_ref);
        self
    }

    /// Sets the first due timestamp for dispatch.
    #[must_use]
    pub const fn due_at(mut self, due_at: AgentTimestampMillis) -> Self {
        self.due_at = Some(due_at);
        self
    }

    /// Sets the effect timeout in milliseconds.
    #[must_use]
    pub const fn timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Sets the expected result type name.
    #[must_use]
    pub fn expected_result_type(mut self, expected_result_type: impl Into<String>) -> Self {
        self.expected_result_type = Some(expected_result_type.into());
        self
    }

    /// Sets trace, baggage, and span-link context.
    #[must_use]
    pub fn telemetry_context(mut self, telemetry_context: AgentTelemetryContext) -> Self {
        self.telemetry_context = telemetry_context;
        self
    }
}

/// Request metadata used to map one running timer node to a durable timer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentGraphTimerScheduleRequest {
    /// Durable run id used in the timer identity.
    pub run_id: AgentRunId,
    /// Tenant or namespace that owns the timer.
    pub tenant: AgentTenantId,
    /// Compiled timer node id being scheduled.
    pub node_id: AgentCompiledNodeId,
    /// Optional deterministic loop instance id.
    pub loop_instance_id: Option<String>,
    /// Due timestamp for the durable timer.
    pub due_at: AgentTimestampMillis,
    /// Timer creation timestamp.
    pub created_at: AgentTimestampMillis,
    /// Command or event that caused this timer.
    pub causation_id: AgentCausationId,
    /// Correlation id shared across related commands, effects, logs, and audit events.
    pub correlation_id: AgentCorrelationId,
    /// Trace, baggage, and span-link context.
    pub telemetry_context: AgentTelemetryContext,
}

impl AgentGraphTimerScheduleRequest {
    /// Creates a graph timer schedule request.
    #[must_use]
    pub fn new(
        run_id: AgentRunId,
        tenant: AgentTenantId,
        node_id: impl Into<AgentCompiledNodeId>,
        due_at: AgentTimestampMillis,
        created_at: AgentTimestampMillis,
        causation_id: AgentCausationId,
        correlation_id: AgentCorrelationId,
    ) -> Self {
        Self {
            run_id,
            tenant,
            node_id: node_id.into(),
            loop_instance_id: None,
            due_at,
            created_at,
            causation_id,
            correlation_id,
            telemetry_context: AgentTelemetryContext::default(),
        }
    }

    /// Sets a deterministic loop instance id.
    #[must_use]
    pub fn loop_instance_id(mut self, loop_instance_id: impl Into<String>) -> Self {
        self.loop_instance_id = Some(loop_instance_id.into());
        self
    }

    /// Sets trace, baggage, and span-link context.
    #[must_use]
    pub fn telemetry_context(mut self, telemetry_context: AgentTelemetryContext) -> Self {
        self.telemetry_context = telemetry_context;
        self
    }
}

/// Result of scheduling one graph timer node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentGraphTimerScheduleOutcome {
    /// Durable timer entry.
    pub timer: AgentTimerEntry,
    /// True when the timer already existed with the same logical identity.
    pub duplicate: bool,
    /// Graph state transition after the durable timer boundary succeeded.
    pub transition: AgentGraphSchedulerTransition,
}

/// Request metadata used to map one running human checkpoint node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentGraphHumanCheckpointScheduleRequest {
    /// Durable run id used in the checkpoint identity.
    pub run_id: AgentRunId,
    /// Compiled human checkpoint node id being opened.
    pub node_id: AgentCompiledNodeId,
    /// Optional deterministic loop instance id.
    pub loop_instance_id: Option<String>,
    /// Checkpoint record supplied by the application compiler/runtime.
    pub checkpoint: HumanCheckpoint,
    /// Target that should receive the human approval request.
    pub target: AgentEffectTarget,
    /// Optional approval payload artifact.
    pub payload_ref: Option<ArtifactRef>,
    /// First dispatch timestamp for the approval request.
    pub dispatch_at: Option<AgentTimestampMillis>,
    /// Target timeout in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Expected decision result type.
    pub expected_result_type: Option<String>,
    /// Checkpoint opening timestamp.
    pub created_at: AgentTimestampMillis,
    /// Command or event that caused this checkpoint.
    pub causation_id: AgentCausationId,
    /// Correlation id shared across related commands, effects, logs, and audit events.
    pub correlation_id: AgentCorrelationId,
    /// Trace, baggage, and span-link context.
    pub telemetry_context: AgentTelemetryContext,
}

impl AgentGraphHumanCheckpointScheduleRequest {
    /// Creates a graph human checkpoint schedule request.
    #[must_use]
    pub fn new(
        run_id: AgentRunId,
        node_id: impl Into<AgentCompiledNodeId>,
        checkpoint: HumanCheckpoint,
        target: AgentEffectTarget,
        created_at: AgentTimestampMillis,
        causation_id: AgentCausationId,
        correlation_id: AgentCorrelationId,
    ) -> Self {
        Self {
            run_id,
            node_id: node_id.into(),
            loop_instance_id: None,
            checkpoint,
            target,
            payload_ref: None,
            dispatch_at: None,
            timeout_ms: None,
            expected_result_type: Some("HumanDecision".to_string()),
            created_at,
            causation_id,
            correlation_id,
            telemetry_context: AgentTelemetryContext::default(),
        }
    }

    /// Sets a deterministic loop instance id.
    #[must_use]
    pub fn loop_instance_id(mut self, loop_instance_id: impl Into<String>) -> Self {
        self.loop_instance_id = Some(loop_instance_id.into());
        self
    }

    /// Sets an approval payload artifact.
    #[must_use]
    pub fn payload_ref(mut self, payload_ref: ArtifactRef) -> Self {
        self.payload_ref = Some(payload_ref);
        self
    }

    /// Sets first dispatch timestamp for the approval request.
    #[must_use]
    pub const fn dispatch_at(mut self, dispatch_at: AgentTimestampMillis) -> Self {
        self.dispatch_at = Some(dispatch_at);
        self
    }

    /// Sets target timeout in milliseconds.
    #[must_use]
    pub const fn timeout_ms(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    /// Sets expected decision result type.
    #[must_use]
    pub fn expected_result_type(mut self, expected_result_type: impl Into<String>) -> Self {
        self.expected_result_type = Some(expected_result_type.into());
        self
    }

    /// Sets trace, baggage, and span-link context.
    #[must_use]
    pub fn telemetry_context(mut self, telemetry_context: AgentTelemetryContext) -> Self {
        self.telemetry_context = telemetry_context;
        self
    }
}

/// Result of opening one graph human checkpoint node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentGraphHumanCheckpointScheduleOutcome {
    /// Checkpoint record supplied by the application runtime.
    pub checkpoint: HumanCheckpoint,
    /// Mapped human approval outbox effect.
    pub approval_effect: AgentEffect,
    /// Durable outbox acceptance result.
    pub acceptance: AgentOutboxAcceptance,
    /// Graph state transition after the durable outbox boundary succeeded.
    pub transition: AgentGraphSchedulerTransition,
}

/// Result of scheduling one graph node effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentGraphEffectScheduleOutcome {
    /// Mapped first-class effect.
    pub effect: AgentEffect,
    /// Durable outbox acceptance result.
    pub acceptance: AgentOutboxAcceptance,
    /// Graph state transition after the durable outbox boundary succeeded.
    pub transition: AgentGraphSchedulerTransition,
}

/// Failure disposition carried by an effect failure command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AgentGraphEffectFailureDisposition {
    /// Durable outbox retry policy scheduled another attempt.
    RetryScheduled,
    /// Durable outbox retry policy exhausted all attempts.
    Exhausted,
    /// Failure is terminal for graph scheduling policy.
    Terminal,
    /// The call may have run and nobody can say: park the node on a person.
    ///
    /// The bridge accepts it only once the effect's outbox entry is terminal
    /// and never due (`Exhausted` or `Cancelled`).
    Reconcile,
}

impl AgentGraphEffectFailureDisposition {
    /// Stable lowercase label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::RetryScheduled => "retry-scheduled",
            Self::Exhausted => "exhausted",
            Self::Terminal => "terminal",
            Self::Reconcile => "reconcile",
        }
    }
}

impl std::str::FromStr for AgentGraphEffectFailureDisposition {
    type Err = AgentGraphEffectBridgeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "retry-scheduled" => Ok(Self::RetryScheduled),
            "exhausted" => Ok(Self::Exhausted),
            "terminal" => Ok(Self::Terminal),
            "reconcile" => Ok(Self::Reconcile),
            _ => Err(AgentGraphEffectBridgeError::InvalidFailureDisposition {
                disposition: Some(value.to_string()),
            }),
        }
    }
}

/// Result of accepting and applying one effect callback command.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AgentGraphEffectCommandOutcome {
    /// Durable inbox acceptance result.
    pub acceptance: AgentInboxAcceptance,
    /// Graph state transition after applying the accepted command.
    pub transition: AgentGraphSchedulerTransition,
    /// The outbox entries this call settled, of the nodes the transition
    /// cancelled ([`AgentGraphEffectBridge::settle_cancelled_nodes`]). Empty
    /// when the transition cancelled no node, or every entry had already
    /// finished.
    pub settled_entries: Vec<AgentSettledOutboxEntry>,
}

/// What a settle did to one outbox entry of a cancelled node (issue #71
/// item 4).
///
/// The rule is the dispatcher fleet's ([`settle_cancelled_outbox_entries`]):
/// an entry whose attempt started is cancelled with that attempt counted, a
/// pending or retry-scheduled one is cancelled, and a finished or absent one
/// is left alone and not reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentOutboxSettlement {
    /// A pending or retry-scheduled entry, cancelled before any further
    /// attempt started.
    Cancelled,
    /// An entry whose attempt had started and whose outcome was never
    /// recorded, cancelled with that attempt counted under
    /// [`crate::DISPATCH_CANCELLED_IN_FLIGHT_LINE`]. The attempt may have
    /// reached its target.
    CancelledInFlight,
}

/// One outbox entry a settle wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AgentSettledOutboxEntry {
    /// The effect whose entry was settled; its outbox message id is the
    /// effect id.
    pub effect_id: AgentEffectId,
    /// What the settle did to it.
    pub settlement: AgentOutboxSettlement,
}

/// The reason a graph's cancelled node's pending outbox entry is cancelled
/// under.
pub const GRAPH_NODE_CANCELLED_REASON: &str = "graph-node-cancelled";

/// The reason a run's cancel settles an outbox entry under when it is not a
/// cancelled graph node's own: every entry of a run with no graph, and a
/// graph run's other entries that can still be cancelled (issue #228).
pub const RUN_CANCELLED_REASON: &str = "run-cancelled";

/// Effect-target attribute that, set to `true`, keeps the effect's outbox
/// entry due through its run's cancel (issue #228).
///
/// A run's cancel settles every entry of its outbox that can still be
/// cancelled, because those are the run's work. Some delivery shares a run's
/// outbox without being its work: an A2A push notification, which tells a
/// client about a task's events and must still reach it after the task is
/// cancelled. Its producer sets this attribute. Only the exact value `true`
/// opts out; any other value, and an entry whose effect cannot be decoded,
/// is settled. A cancelled graph node's own entries are settled whatever
/// they carry.
pub const ATTR_AGENT_EFFECT_OUTLIVES_RUN_CANCEL: &str = "agent_effect_outlives_run_cancel";

/// Settles the outbox entries of `effect_ids` as cancelled, under the
/// dispatcher fleet's rule, and returns the entries it wrote, in order.
///
/// - **An entry mid-dispatch** (`Dispatching`) is cancelled with its attempt
///   counted, under [`crate::DISPATCH_CANCELLED_IN_FLIGHT_LINE`], so it still
///   says the attempt started (issue #209).
/// - **A pending or retry-scheduled entry** is cancelled under `reason`.
/// - **A finished entry, or one the outbox no longer holds** (compacted
///   away), is left alone and not reported.
///
/// Idempotent: a repeat finds every entry it settled already finished. A
/// write that fails returns its error. The entries written before it stay
/// settled, and a repeat settles the rest.
///
/// **Call it as the entries' only dispatcher.** The fleet cancels a
/// `Dispatching` row only when no worker holds a live lease on it. This
/// function sees no leases, so it cancels every `Dispatching` entry it is
/// given. An outcome recorded later on a cancelled entry rewrites it: a
/// failure with attempts left puts it back to `Failed` with a retry, so the
/// cancelled effect is sent again, and a success marks it `Dispatched`. A caller that is not the
/// entries' one dispatcher, as [`crate::AgentRunCore`]'s owner is, leaves out
/// the entries under a live attempt.
///
/// # Errors
///
/// The inbox not being recovered, or a store write failing.
pub async fn settle_cancelled_outbox_entries<Store, Clock>(
    inbox: &mut AgentRunInbox<Store, Clock>,
    effect_ids: &[AgentEffectId],
    reason: &str,
) -> Result<Vec<AgentSettledOutboxEntry>, AgentInboxError>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    let mut settled = Vec::new();
    for effect_id in effect_ids {
        let message_id = OutboxMessageId::new(effect_id.as_str());
        let status = inbox
            .inner()
            .state()?
            .outbox_entry(&message_id)
            .filter(|entry| entry.is_cancellable())
            .map(rakka_workflow::OutboxEntry::status);
        let settlement = match status {
            Some(OutboxStatus::Dispatching) => inbox
                .inner_mut()
                .record_outbox_cancelled_in_flight(
                    &message_id,
                    crate::DISPATCH_CANCELLED_IN_FLIGHT_LINE,
                )
                .await?
                .map(|_| AgentOutboxSettlement::CancelledInFlight),
            Some(_) => inbox
                .inner_mut()
                .record_outbox_cancelled(&message_id, reason)
                .await?
                .map(|_| AgentOutboxSettlement::Cancelled),
            None => None,
        };
        if let Some(settlement) = settlement {
            settled.push(AgentSettledOutboxEntry {
                effect_id: effect_id.clone(),
                settlement,
            });
        }
    }
    Ok(settled)
}

/// Bridge from compiled graph effect nodes to durable agent outbox effects.
#[derive(Debug, Clone, Copy, Default)]
pub struct AgentGraphEffectBridge;

impl AgentGraphEffectBridge {
    /// Creates a graph effect bridge.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Maps a compiled graph node to a first-class scheduled effect, at
    /// generation zero under the request's loop instance (`root` when it
    /// names none).
    ///
    /// An iterator with an effect body is refused under
    /// `invalid-iterator-transition`: its effect is minted from its active
    /// iteration, which only the run's state holds
    /// ([`Self::effect_from_node_in_state`]).
    pub fn effect_from_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        request: &AgentGraphEffectScheduleRequest,
    ) -> AgentGraphEffectBridgeResult<AgentEffect> {
        validate_plan(plan)?;
        let node = ensure_known_node(plan, &request.node_id)?;
        if body_kind(node).is_some() {
            return Err(invalid_iteration(
                node,
                "an iterator with an effect body mints its effect from its active iteration in the run's state",
            ));
        }
        effect_from_node_for_generation(plan, node, request, loop_instance_key(request), 0)
    }

    /// Maps a compiled graph node to a scheduled effect under the effect
    /// generation the durable state has opened for it.
    ///
    /// For a node without an effect body, at generation zero this is exactly
    /// [`Self::effect_from_node`]. From generation one (opened by a
    /// `not-executed` reconciliation decision) the effect id and dedupe key
    /// carry a `;gen={g}` suffix, so the re-offer is a new outbox entry with
    /// a fresh retry budget, and the idempotency key follows the target's
    /// declared safety class ([`ATTR_AGENT_EFFECT_SAFETY_CLASS`]).
    ///
    /// An iterator with an effect body, which [`Self::effect_from_node`]
    /// refuses, is mapped for its active, running iteration: under the loop
    /// key `<node>:<index>` and that iteration's own `effect_generation` (the
    /// node's stays 0), so an iteration's generation zero carries no suffix
    /// and its later generations carry `;gen={g}` as a node's do. With no
    /// active iteration, or a request naming another loop instance, it is
    /// refused under `invalid-iterator-transition`.
    pub fn effect_from_node_in_state(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: &AgentGraphRunState,
        request: &AgentGraphEffectScheduleRequest,
    ) -> AgentGraphEffectBridgeResult<AgentEffect> {
        validate_plan(plan)?;
        let node = ensure_known_node(plan, &request.node_id)?;
        let node_generation = state
            .node_states
            .get(&request.node_id)
            .map(|node_state| node_state.effect_generation)
            .ok_or_else(|| AgentGraphEffectBridgeError::MissingNodeState {
                node_id: request.node_id.clone(),
            })?;
        if body_kind(node).is_none() {
            return effect_from_node_for_generation(
                plan,
                node,
                request,
                loop_instance_key(request),
                node_generation,
            );
        }
        let iteration = active_body_iteration(state, &node.node_id)
            .ok_or_else(|| invalid_iteration(node, "no iteration is active"))?;
        let loop_key = iteration_loop_key(&node.node_id, iteration.iteration_index);
        if let Some(requested) = request
            .loop_instance_id
            .as_deref()
            .filter(|requested| *requested != loop_key)
        {
            return Err(invalid_iteration(
                node,
                &format!(
                    "the request names loop instance `{requested}`, but the active iteration is `{loop_key}`"
                ),
            ));
        }
        effect_from_node_for_generation(plan, node, request, &loop_key, iteration.effect_generation)
    }

    /// Schedules one running graph node as a durable outbox effect.
    ///
    /// The graph node is marked waiting only after
    /// [`AgentRunInbox::schedule_effect`] returns a durable scheduled or
    /// duplicate acceptance.
    ///
    /// A `Running` node schedules; a `Waiting` node admits only a repeat of
    /// the id it already holds under the same wait reason, the dedupe hit.
    /// For an iterator with an effect body the id is the active iteration's
    /// ([`Self::effect_from_node_in_state`]), so the node schedules one
    /// effect per iteration at a time: a repeat of the active iteration's
    /// schedule is that dedupe hit, and a parked node refuses a schedule until
    /// its iteration is resumed. A `Running` node whose minted id it already
    /// lists, a state only a lost iteration generation leaves, is refused
    /// under [`AgentGraphEffectBridgeError::EffectAlreadyScheduled`] before
    /// the outbox write (issue #234).
    pub async fn schedule_node_effect<Store, Clock>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        request: AgentGraphEffectScheduleRequest,
        inbox: &mut AgentRunInbox<Store, Clock>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphEffectScheduleOutcome>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        validate_plan_state(plan, &state)?;
        validate_inbox_matches_run(&request, inbox)?;
        let effect = self.effect_from_node_in_state(plan, &state, &request)?;
        ensure_iteration_effect_not_listed(plan, &state, &request.node_id, &effect.effect_id)?;
        let wait_reason = wait_reason_for_effect_node(plan, &request.node_id)?;
        ensure_node_can_schedule_effect(&state, &request.node_id, &effect.effect_id, wait_reason)?;

        let acceptance = inbox.schedule_effect(effect.clone()).await?;
        let transition = record_scheduled_effect(state, &request, &effect.effect_id, wait_reason)?;

        Ok(AgentGraphEffectScheduleOutcome {
            effect,
            acceptance,
            transition,
        })
    }

    /// Re-links recovered durable outbox effects to their graph nodes.
    ///
    /// [`AgentGraphEffectBridge::schedule_node_effect`] commits the durable
    /// outbox effect before the caller persists the graph transition that
    /// records the node's `scheduled_effect_ids` and `Waiting` status (the
    /// ordering documented above). A crash in that window leaves the effect
    /// durably enqueued while the node is still persisted in a pre-waiting
    /// status, so a later `EffectCompleted`/`EffectFailed` cannot resolve its
    /// node — `node_id_for_effect` returns
    /// [`AgentGraphEffectBridgeError::UnknownEffect`] and the result is
    /// orphaned. The run actor does not re-drive in-flight nodes on recovery,
    /// so recovery must heal the link itself.
    ///
    /// Given the durable run's graph state and the recovered in-flight outbox
    /// effects (each effect is self-describing: it carries its
    /// `compiled_node_id` and a deterministic `effect_id`), this restores
    /// `scheduled_effect_ids` and the `Waiting` status for every node that is
    /// not already waiting on its effect. It is idempotent: a node already
    /// linked to its effect, or already resolved, is left untouched, so the
    /// returned transition only carries genuine changes. The caller persists
    /// the returned state through the durable run store.
    ///
    /// Human approval requests ([`AgentEffectKind::HumanApprovalRequest`]) share
    /// the same outbox but link through `checkpoint_ids` rather than
    /// `scheduled_effect_ids`; they are owned by the human-checkpoint path and
    /// skipped here.
    ///
    /// An effect whose `loop_instance_id` attribute names its own node as
    /// `<node>:<index>` (an iteration's effect) is linked only when the
    /// node's active, running iteration has that index and the generation
    /// its id carries is that iteration's `effect_generation`. Any other such
    /// effect (an earlier iteration's, a superseded generation's, or one
    /// whose iteration start was never persisted) is left alone, as one for
    /// a resolved node is. An effect whose loop attribute does not name its
    /// own node that way keeps the rule above.
    #[must_use = "the reconciled transition must be persisted to the durable run store"]
    pub fn reconcile_recovered_effects(
        &self,
        mut state: AgentGraphRunState,
        effects: &[AgentEffect],
    ) -> AgentGraphSchedulerTransition {
        let mut changed_node_ids = Vec::new();
        for effect in effects {
            if effect.kind == AgentEffectKind::HumanApprovalRequest {
                continue;
            }
            let Some(node_id) = effect
                .target
                .attributes
                .get(ATTR_COMPILED_NODE_ID)
                .map(|value| AgentCompiledNodeId::new(value.clone()))
            else {
                continue;
            };
            if !recovered_effect_may_link(&state, &node_id, effect) {
                continue;
            }
            let Some(node_state) = state.node_states.get_mut(&node_id) else {
                continue;
            };
            if is_resolved_node_status(node_state.status) {
                continue;
            }
            if node_state
                .scheduled_effect_ids
                .iter()
                .any(|scheduled| scheduled == &effect.effect_id)
            {
                continue;
            }
            node_state
                .scheduled_effect_ids
                .push(effect.effect_id.clone());
            node_state.status = AgentGraphNodeStatus::Waiting;
            node_state.wait_reason = Some(effect_wait_reason(effect.kind));
            node_state.updated_at = effect.created_at;
            changed_node_ids.push(node_id);
        }
        if !changed_node_ids.is_empty() {
            state.scheduler_revision += 1;
            state.blocked_reason = None;
            changed_node_ids.sort();
            changed_node_ids.dedup();
        }
        let runnable_node_ids = AgentGraphScheduler::new().runnable_nodes(&state);
        AgentGraphSchedulerTransition {
            state,
            changed_node_ids,
            runnable_node_ids,
        }
    }

    /// Maps a compiled timer node to a durable timer entry.
    pub fn timer_from_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        request: &AgentGraphTimerScheduleRequest,
    ) -> AgentGraphEffectBridgeResult<AgentTimerEntry> {
        validate_plan(plan)?;
        let node = ensure_known_node(plan, &request.node_id)?;
        timer_from_node(plan, node, request)
    }

    /// Schedules one running graph timer node through the durable timer store.
    ///
    /// # Errors
    ///
    /// `revision-conflict` when another handle wrote the timer store since
    /// `timers` last read it. Neither the timer nor the node changed, and the
    /// same request on the same handle works on the current record. After any
    /// other store error the timer may have landed; the same request then
    /// finds it and answers `duplicate`.
    pub async fn schedule_node_timer<Store>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        request: AgentGraphTimerScheduleRequest,
        timers: &mut AgentTimerStore<Store>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphTimerScheduleOutcome>
    where
        Store: DurableStateStore<AgentTimerStoreState>,
    {
        validate_plan_state(plan, &state)?;
        let timer = self.timer_from_node(plan, &request)?;
        ensure_node_can_schedule_timer(&state, &request.node_id, &timer.timer_id)?;

        let (timer, duplicate) = schedule_timer_entry(timers, timer).await?;
        let transition = record_scheduled_timer(state, &request, &timer.timer_id)?;

        Ok(AgentGraphTimerScheduleOutcome {
            timer,
            duplicate,
            transition,
        })
    }

    /// Maps a compiled human checkpoint node to a durable approval request.
    pub fn human_approval_request_from_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        request: &AgentGraphHumanCheckpointScheduleRequest,
    ) -> AgentGraphEffectBridgeResult<AgentHumanApprovalRequest> {
        validate_plan(plan)?;
        let node = ensure_known_node(plan, &request.node_id)?;
        human_approval_request_from_node(plan, node, request)
    }

    /// Opens one graph human checkpoint by scheduling its approval request.
    ///
    /// The graph node is marked waiting only after the durable outbox boundary
    /// returns scheduled or duplicate acceptance.
    pub async fn open_node_human_checkpoint<Store, Clock>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        request: AgentGraphHumanCheckpointScheduleRequest,
        inbox: &mut AgentRunInbox<Store, Clock>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphHumanCheckpointScheduleOutcome>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        validate_plan_state(plan, &state)?;
        validate_human_inbox_matches_run(&request, inbox)?;
        let approval_request = self.human_approval_request_from_node(plan, &request)?;
        let approval_effect = approval_request.approval_effect()?;
        ensure_node_can_open_checkpoint(
            &state,
            &request.node_id,
            &request.checkpoint.checkpoint_id,
            &approval_effect.effect_id,
        )?;

        let acceptance = inbox.schedule_effect(approval_effect.clone()).await?;
        let transition = record_open_checkpoint(
            state,
            &request,
            &request.checkpoint.checkpoint_id,
            &approval_effect.effect_id,
        )?;

        Ok(AgentGraphHumanCheckpointScheduleOutcome {
            checkpoint: request.checkpoint,
            approval_effect,
            acceptance,
            transition,
        })
    }

    /// Builds an `EffectCompleted` command with an optional result artifact ref.
    pub fn effect_completed_command(
        &self,
        metadata: AgentCommandMetadata,
        effect_id: AgentEffectId,
        result_ref: Option<ArtifactRef>,
    ) -> AgentGraphEffectBridgeResult<AgentCommand> {
        let mut command =
            AgentCommand::new(AgentCommandKind::EffectCompleted { effect_id }, metadata)
                .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })?;
        if let Some(result_ref) = result_ref {
            command = command.payload_ref(result_ref);
        }
        Ok(command)
    }

    /// Builds an `EffectFailed` command with a graph failure disposition.
    pub fn effect_failed_command(
        &self,
        metadata: AgentCommandMetadata,
        effect_id: AgentEffectId,
        error_code: impl Into<String>,
        disposition: AgentGraphEffectFailureDisposition,
    ) -> AgentGraphEffectBridgeResult<AgentCommand> {
        AgentCommand::new(
            AgentCommandKind::EffectFailed {
                effect_id,
                error_code: error_code.into(),
            },
            metadata,
        )
        .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })?
        .attribute(ATTR_FAILURE_DISPOSITION, disposition.as_label())
        .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })
    }

    /// Builds a `GraphReconciliationDecided` command for a parked node's
    /// effect.
    pub fn reconciliation_decision_command(
        &self,
        metadata: AgentCommandMetadata,
        effect_id: AgentEffectId,
        decision: AgentGraphReconciliationDecision,
    ) -> AgentGraphEffectBridgeResult<AgentCommand> {
        AgentCommand::new(
            AgentCommandKind::GraphReconciliationDecided {
                effect_id,
                decision,
            },
            metadata,
        )
        .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })
    }

    /// Builds a `TimerFired` command for a durable graph timer.
    pub fn timer_fired_command(
        &self,
        metadata: AgentCommandMetadata,
        timer_id: AgentTimerId,
    ) -> AgentGraphEffectBridgeResult<AgentCommand> {
        AgentCommand::new(
            AgentCommandKind::TimerFired {
                timer_id: timer_id.as_str().to_string(),
            },
            metadata,
        )
        .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })?
        .attribute("timer_id", timer_id.as_str())
        .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })
    }

    /// Builds a `HumanDecisionSubmitted` command for a graph checkpoint.
    pub fn human_decision_submitted_command(
        &self,
        metadata: AgentCommandMetadata,
        checkpoint_id: HumanCheckpointId,
        decision: impl Into<String>,
        resolved_status: HumanCheckpointStatus,
        payload_ref: Option<ArtifactRef>,
    ) -> AgentGraphEffectBridgeResult<AgentCommand> {
        let mut command = AgentCommand::new(
            AgentCommandKind::HumanDecisionSubmitted {
                checkpoint_id,
                decision: decision.into(),
            },
            metadata,
        )
        .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })?
        .attribute(ATTR_DECISION_STATUS, resolved_status.as_label())
        .map_err(|error| AgentGraphEffectBridgeError::InvalidCommand { error })?;
        if let Some(payload_ref) = payload_ref {
            command = command.payload_ref(payload_ref);
        }
        Ok(command)
    }

    /// Settles the outbox entries of every node `transition` cancelled, before
    /// the transition is persisted (issue #71 item 4).
    ///
    /// A node counts when it is in `transition.changed_node_ids` and the
    /// transition's state shows it `Cancelled`. Its entries are those its
    /// `scheduled_effect_ids` name, which include the approval request its
    /// human checkpoint opened. They are settled under
    /// [`settle_cancelled_outbox_entries`]'s rule, with
    /// [`GRAPH_NODE_CANCELLED_REASON`].
    ///
    /// Call it after computing a transition that may cancel leftover nodes,
    /// and before persisting that transition: a run's cancel, a graph
    /// completing at a terminal node, or a graph failing. The run core and
    /// this bridge's failure paths call it themselves. An owner persisting a
    /// transition it computed itself calls it first. Settling first makes a
    /// crash in between harmless: the entries are settled and the transition
    /// is still unpersisted, and a repeat settles nothing more.
    ///
    /// It cancels an entry mid-dispatch whatever holds it, so its caller must
    /// be the entries' only dispatcher
    /// ([`settle_cancelled_outbox_entries`] says why).
    ///
    /// # Errors
    ///
    /// The inbox not being recovered, or a store write failing, which leaves
    /// the entries written before it settled.
    pub async fn settle_cancelled_nodes<Store, Clock>(
        &self,
        inbox: &mut AgentRunInbox<Store, Clock>,
        transition: &AgentGraphSchedulerTransition,
    ) -> AgentGraphEffectBridgeResult<Vec<AgentSettledOutboxEntry>>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        let effect_ids: Vec<AgentEffectId> = transition
            .changed_node_ids
            .iter()
            .filter_map(|node_id| transition.state.node_states.get(node_id))
            .filter(|node_state| node_state.status == AgentGraphNodeStatus::Cancelled)
            .flat_map(|node_state| node_state.scheduled_effect_ids.iter().cloned())
            .collect();
        if effect_ids.is_empty() {
            return Ok(Vec::new());
        }
        Ok(
            settle_cancelled_outbox_entries(inbox, &effect_ids, GRAPH_NODE_CANCELLED_REASON)
                .await?,
        )
    }

    /// Accepts an effect completion command and applies it to graph state.
    ///
    /// Duplicate inbox acceptance is still applied if graph state has not yet
    /// advanced, which covers recovery after a crash between command acceptance
    /// and graph transition persistence. If the node is already completed, the
    /// returned transition is a no-op, and so is a completion of a superseded
    /// effect generation.
    ///
    /// On an iterator with an effect body the fence is the active iteration's
    /// expected id, not the node's generation: that id completes the
    /// iteration with the result as its output, and the node runs again for
    /// the owner's next iteration. Any other id of the node's, an earlier
    /// iteration's or a superseded generation's, is a no-op. An id of the
    /// active iteration at a generation above its own is refused under
    /// [`AgentGraphEffectBridgeError::EffectGenerationAhead`] before
    /// acceptance (issue #234).
    pub async fn accept_and_apply_effect_completed<Store, Clock>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        command: AgentCommand,
        inbox: &mut AgentRunInbox<Store, Clock>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphEffectCommandOutcome>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        ensure_command_kind(&command, "EffectCompleted")?;
        validate_command_inbox_matches_run(&command, inbox)?;
        ensure_generation_not_ahead(plan, &state, &command)?;
        let acceptance = inbox.accept_command(command.clone()).await?;
        let transition = apply_effect_completed_command(plan, state, &command)?;
        Ok(AgentGraphEffectCommandOutcome {
            acceptance,
            transition,
            settled_entries: Vec::new(),
        })
    }

    /// Accepts an effect failure command and applies it to graph state.
    ///
    /// Retry-scheduled failures keep the graph node waiting. Exhausted or
    /// terminal failures fail the node and the graph, which cancels the
    /// graph's unresolved nodes: their outbox entries are settled before the
    /// transition is returned, and reported in the outcome's
    /// `settled_entries` (issue #71 item 4). The owner persists the
    /// transition after; a crash before that leaves the command accepted,
    /// and its re-application settles nothing more. A `Reconcile`
    /// disposition parks the node on a person; it is refused before
    /// acceptance, with [`AgentGraphEffectBridgeError::EffectNotTerminal`],
    /// unless the effect's outbox entry is already `Exhausted` or
    /// `Cancelled`, so a parked node never has a live retry under it. A
    /// failure of a superseded effect generation is a no-op.
    ///
    /// On an iterator with an effect body only the active iteration's
    /// expected id acts, in place of the node-generation fence: an exhausted
    /// or terminal failure fails that iteration, the node and the graph, and
    /// settles the cancelled nodes' entries as above; a retry report keeps
    /// the node waiting, and a `Reconcile` parks it with the iteration still
    /// running. Any other id of the node's, an earlier iteration's or a
    /// superseded generation's, is a no-op. An id of the active iteration at
    /// a generation above its own is refused under
    /// [`AgentGraphEffectBridgeError::EffectGenerationAhead`] before
    /// acceptance, after the `Reconcile` entry check (issue #234).
    ///
    /// A code longer than [`AGENT_GRAPH_NODE_ERROR_CODE_MAX_LENGTH`] bytes is
    /// cut to it on the node; the report itself is never refused for it.
    pub async fn accept_and_apply_effect_failed<Store, Clock>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        command: AgentCommand,
        inbox: &mut AgentRunInbox<Store, Clock>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphEffectCommandOutcome>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        ensure_command_kind(&command, "EffectFailed")?;
        validate_command_inbox_matches_run(&command, inbox)?;
        if matches!(
            failure_disposition(&command),
            Ok(AgentGraphEffectFailureDisposition::Reconcile)
        ) {
            ensure_effect_entry_terminal(&command, inbox)?;
        }
        ensure_generation_not_ahead(plan, &state, &command)?;
        let acceptance = inbox.accept_command(command.clone()).await?;
        let transition = apply_effect_failed_command(plan, state, &command)?;
        let settled_entries = self.settle_cancelled_nodes(inbox, &transition).await?;
        Ok(AgentGraphEffectCommandOutcome {
            acceptance,
            transition,
            settled_entries,
        })
    }

    /// Accepts a reconciliation decision and applies it to graph state.
    ///
    /// `NotExecuted` resumes the parked node as running on its next effect
    /// generation; `Abandon` fails the node and the graph under its code,
    /// settling the outbox entries of the nodes that cancels as an effect
    /// failure does ([`Self::accept_and_apply_effect_failed`]). A
    /// decision on a node that has resolved is a no-op; one on a node that
    /// was never parked is refused with
    /// [`AgentGraphEffectBridgeError::InvalidNodeStatus`]. An `Abandon`
    /// whose code is blank, or longer than
    /// [`AGENT_GRAPH_NODE_ERROR_CODE_MAX_LENGTH`] bytes, is refused before
    /// acceptance. One an earlier build already accepted under a longer code
    /// is applied when it is sent again, with the code cut. A decision on a
    /// superseded effect generation is a no-op.
    ///
    /// On an iterator with an effect body only the active iteration's
    /// expected id acts, in place of the node-generation fence: `NotExecuted`
    /// resumes the node with that iteration on its next generation (the
    /// node's stays 0, and the state is stamped
    /// [`CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION`]), and `Abandon` fails the
    /// iteration, the node and the graph. Any other id of the node's is a
    /// no-op. An id of the active iteration at a generation above its own is
    /// refused under [`AgentGraphEffectBridgeError::EffectGenerationAhead`]
    /// before acceptance (issue #234).
    pub async fn accept_and_apply_reconciliation_decision<Store, Clock>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        command: AgentCommand,
        inbox: &mut AgentRunInbox<Store, Clock>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphEffectCommandOutcome>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        ensure_command_kind(&command, "GraphReconciliationDecided")?;
        validate_command_inbox_matches_run(&command, inbox)?;
        ensure_decision_has_a_cause(&state, &command)?;
        ensure_abandon_code_fits(&state, &command, inbox)?;
        ensure_generation_not_ahead(plan, &state, &command)?;
        let acceptance = inbox.accept_command(command.clone()).await?;
        let transition = apply_reconciliation_decision_command(plan, state, &command)?;
        let settled_entries = self.settle_cancelled_nodes(inbox, &transition).await?;
        Ok(AgentGraphEffectCommandOutcome {
            acceptance,
            transition,
            settled_entries,
        })
    }

    /// Accepts a timer-fired command and applies it to graph state.
    ///
    /// Duplicate inbox acceptance is still apply-safe after a crash between
    /// command acceptance and graph transition persistence.
    pub async fn accept_and_apply_timer_fired<Store, Clock>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        command: AgentCommand,
        inbox: &mut AgentRunInbox<Store, Clock>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphEffectCommandOutcome>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        ensure_command_kind(&command, "TimerFired")?;
        validate_command_inbox_matches_run(&command, inbox)?;
        let acceptance = inbox.accept_command(command.clone()).await?;
        let transition = apply_timer_fired_command(plan, state, &command)?;
        Ok(AgentGraphEffectCommandOutcome {
            acceptance,
            transition,
            settled_entries: Vec::new(),
        })
    }

    /// Accepts a human decision command and applies it to graph state.
    ///
    /// Duplicate inbox acceptance is still apply-safe after a crash between
    /// command acceptance and graph transition persistence.
    pub async fn accept_and_apply_human_decision<Store, Clock>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        command: AgentCommand,
        inbox: &mut AgentRunInbox<Store, Clock>,
    ) -> AgentGraphEffectBridgeResult<AgentGraphEffectCommandOutcome>
    where
        Store: DurableStateStore<WorkflowState>,
        Clock: WorkflowClock,
    {
        ensure_command_kind(&command, "HumanDecisionSubmitted")?;
        validate_command_inbox_matches_run(&command, inbox)?;
        let acceptance = inbox.accept_command(command.clone()).await?;
        let transition = apply_human_decision_command(plan, state, &command)?;
        Ok(AgentGraphEffectCommandOutcome {
            acceptance,
            transition,
            settled_entries: Vec::new(),
        })
    }
}

fn validate_plan(plan: &AgentCompiledExecutionPlan) -> AgentGraphEffectBridgeResult<()> {
    validate_compiled_execution_plan(plan).map_err(|error| {
        AgentGraphEffectBridgeError::InvalidCompiledPlan {
            validation_code: error.code(),
            reason: error.to_string(),
        }
    })
}

fn validate_plan_state(
    plan: &AgentCompiledExecutionPlan,
    state: &AgentGraphRunState,
) -> AgentGraphEffectBridgeResult<()> {
    validate_plan(plan)?;
    if state.plan_id != plan.plan_id {
        return Err(AgentGraphEffectBridgeError::PlanStateMismatch {
            field: "plan_id",
            reason: format!("state has {}, plan has {}", state.plan_id, plan.plan_id),
        });
    }
    if state.plan_fingerprint != plan.plan_fingerprint {
        return Err(AgentGraphEffectBridgeError::PlanStateMismatch {
            field: "plan_fingerprint",
            reason: format!(
                "state has {}, plan has {}",
                state.plan_fingerprint, plan.plan_fingerprint
            ),
        });
    }
    if state.graph_schema_version > CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION {
        return Err(AgentGraphEffectBridgeError::Scheduler {
            error: AgentGraphSchedulerError::UnsupportedSchemaVersion {
                found: state.graph_schema_version,
                supported: CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION,
            },
        });
    }
    if let Some(status) = state.terminal_status {
        return Err(AgentGraphEffectBridgeError::TerminalGraph { status });
    }

    let plan_node_ids = plan
        .nodes
        .iter()
        .map(|node| node.node_id.clone())
        .collect::<BTreeSet<_>>();
    for node_id in &plan_node_ids {
        if !state.node_states.contains_key(node_id) {
            return Err(AgentGraphEffectBridgeError::MissingNodeState {
                node_id: node_id.clone(),
            });
        }
    }
    for node_id in state.node_states.keys() {
        if !plan_node_ids.contains(node_id) {
            return Err(AgentGraphEffectBridgeError::UnknownNode {
                node_id: node_id.clone(),
            });
        }
    }

    Ok(())
}

fn validate_inbox_matches_run<Store, Clock>(
    request: &AgentGraphEffectScheduleRequest,
    inbox: &AgentRunInbox<Store, Clock>,
) -> AgentGraphEffectBridgeResult<()>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    let expected_workflow_id = agent_run_workflow_id(&request.run_id);
    if inbox.workflow_id() != &expected_workflow_id {
        return Err(AgentGraphEffectBridgeError::RunInboxMismatch {
            expected_workflow_id: expected_workflow_id.as_str().to_string(),
            actual_workflow_id: inbox.workflow_id().as_str().to_string(),
        });
    }
    Ok(())
}

fn validate_human_inbox_matches_run<Store, Clock>(
    request: &AgentGraphHumanCheckpointScheduleRequest,
    inbox: &AgentRunInbox<Store, Clock>,
) -> AgentGraphEffectBridgeResult<()>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    let expected_workflow_id = agent_run_workflow_id(&request.run_id);
    if inbox.workflow_id() != &expected_workflow_id {
        return Err(AgentGraphEffectBridgeError::RunInboxMismatch {
            expected_workflow_id: expected_workflow_id.as_str().to_string(),
            actual_workflow_id: inbox.workflow_id().as_str().to_string(),
        });
    }
    Ok(())
}

fn validate_command_inbox_matches_run<Store, Clock>(
    command: &AgentCommand,
    inbox: &AgentRunInbox<Store, Clock>,
) -> AgentGraphEffectBridgeResult<()>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    let expected_workflow_id = agent_run_workflow_id(&command.metadata.run_id);
    if inbox.workflow_id() != &expected_workflow_id {
        return Err(AgentGraphEffectBridgeError::RunInboxMismatch {
            expected_workflow_id: expected_workflow_id.as_str().to_string(),
            actual_workflow_id: inbox.workflow_id().as_str().to_string(),
        });
    }
    Ok(())
}

async fn schedule_timer_entry<Store>(
    timers: &mut AgentTimerStore<Store>,
    entry: AgentTimerEntry,
) -> AgentGraphEffectBridgeResult<(AgentTimerEntry, bool)>
where
    Store: DurableStateStore<AgentTimerStoreState>,
{
    match timers.schedule_timer(entry.clone()).await {
        Ok(timer) => Ok((timer, false)),
        Err(AgentTimerError::TimerAlreadyExists { timer_id }) => {
            let existing = timers.state()?.timer(&timer_id).cloned().ok_or(
                AgentGraphEffectBridgeError::UnknownTimer {
                    timer_id: timer_id.clone(),
                },
            )?;
            ensure_timer_entry_compatible(&existing, &entry)?;
            Ok((existing, true))
        }
        Err(error) => Err(error.into()),
    }
}

fn ensure_timer_entry_compatible(
    existing: &AgentTimerEntry,
    expected: &AgentTimerEntry,
) -> AgentGraphEffectBridgeResult<()> {
    if existing.workflow_id != expected.workflow_id
        || existing.run_id != expected.run_id
        || existing.tenant != expected.tenant
        || existing.due_at != expected.due_at
        || existing.deduplication_key != expected.deduplication_key
        || existing.causation_id != expected.causation_id
        || existing.correlation_id != expected.correlation_id
    {
        return Err(AgentGraphEffectBridgeError::PlanStateMismatch {
            field: "timer_entry",
            reason: format!(
                "timer `{}` already exists with incompatible durable identity",
                existing.timer_id
            ),
        });
    }
    Ok(())
}

fn ensure_command_kind(
    command: &AgentCommand,
    expected: &'static str,
) -> AgentGraphEffectBridgeResult<()> {
    let actual = command.kind.type_name();
    if actual != expected {
        return Err(AgentGraphEffectBridgeError::UnexpectedCommandKind { expected, actual });
    }
    Ok(())
}

fn apply_timer_fired_command(
    plan: &AgentCompiledExecutionPlan,
    state: AgentGraphRunState,
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    validate_plan_state_for_command(plan, &state)?;
    let timer_id = match &command.kind {
        AgentCommandKind::TimerFired { timer_id } => AgentTimerId::new(timer_id.clone()),
        _ => {
            return Err(AgentGraphEffectBridgeError::UnexpectedCommandKind {
                expected: "TimerFired",
                actual: command.kind.type_name(),
            });
        }
    };
    let node_id = node_id_for_timer(&state, &timer_id)?;
    let node_state = state.node_states.get(&node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status == AgentGraphNodeStatus::Completed {
        return Ok(noop_transition(state));
    }
    if node_state.status != AgentGraphNodeStatus::Waiting
        || node_state.wait_reason != Some(AgentGraphWaitReason::Timer)
    {
        return Err(AgentGraphEffectBridgeError::InvalidNodeStatus {
            node_id,
            status: node_state.status,
        });
    }

    let output_refs = first_output_ref(plan, &node_id, command.payload_ref.clone())?;
    Ok(AgentGraphScheduler::new().complete_waiting_node(
        plan,
        state,
        node_id,
        AgentGraphWaitReason::Timer,
        output_refs,
        command.metadata.received_at,
    )?)
}

fn apply_human_decision_command(
    plan: &AgentCompiledExecutionPlan,
    state: AgentGraphRunState,
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    validate_plan_state_for_command(plan, &state)?;
    let checkpoint_id = match &command.kind {
        AgentCommandKind::HumanDecisionSubmitted { checkpoint_id, .. } => checkpoint_id,
        _ => {
            return Err(AgentGraphEffectBridgeError::UnexpectedCommandKind {
                expected: "HumanDecisionSubmitted",
                actual: command.kind.type_name(),
            });
        }
    };
    let node_id = node_id_for_checkpoint(&state, checkpoint_id)?;
    let node_state = state.node_states.get(&node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status == AgentGraphNodeStatus::Completed {
        return Ok(noop_transition(state));
    }
    if node_state.status != AgentGraphNodeStatus::Waiting
        || node_state.wait_reason != Some(AgentGraphWaitReason::Human)
    {
        return Err(AgentGraphEffectBridgeError::InvalidNodeStatus {
            node_id,
            status: node_state.status,
        });
    }

    let output_refs = first_output_ref(plan, &node_id, command.payload_ref.clone())?;
    Ok(AgentGraphScheduler::new().complete_waiting_node(
        plan,
        state,
        node_id,
        AgentGraphWaitReason::Human,
        output_refs,
        command.metadata.received_at,
    )?)
}

fn ensure_effect_entry_terminal<Store, Clock>(
    command: &AgentCommand,
    inbox: &AgentRunInbox<Store, Clock>,
) -> AgentGraphEffectBridgeResult<()>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    let effect_id = match &command.kind {
        AgentCommandKind::EffectFailed { effect_id, .. } => effect_id,
        _ => {
            return Err(AgentGraphEffectBridgeError::UnexpectedCommandKind {
                expected: "EffectFailed",
                actual: command.kind.type_name(),
            });
        }
    };
    let state = inbox.inner().state().map_err(AgentInboxError::from)?;
    let entry = state
        .outbox_entry(&OutboxMessageId::new(effect_id.as_str()))
        .ok_or_else(|| AgentGraphEffectBridgeError::UnknownEffect {
            effect_id: effect_id.clone(),
        })?;
    match entry.status() {
        OutboxStatus::Exhausted | OutboxStatus::Cancelled => Ok(()),
        status => Err(AgentGraphEffectBridgeError::EffectNotTerminal {
            effect_id: effect_id.clone(),
            status,
        }),
    }
}

fn ensure_decision_has_a_cause(
    state: &AgentGraphRunState,
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<()> {
    if let AgentCommandKind::GraphReconciliationDecided {
        effect_id,
        decision: AgentGraphReconciliationDecision::Abandon { error_code },
    } = &command.kind
    {
        if error_code.trim().is_empty() {
            let node_id = node_id_for_effect(state, effect_id)?;
            return Err(AgentGraphEffectBridgeError::Scheduler {
                error: AgentGraphSchedulerError::EmptyCauseCode { node_id },
            });
        }
    }
    Ok(())
}

/// Refuses an `Abandon` whose code is longer than a node stores.
///
/// A decision the inbox already holds passes: a build before issue #291
/// accepted it under any code, and refusing it here would leave it accepted
/// and never applied. The scheduler cuts its code.
fn ensure_abandon_code_fits<Store, Clock>(
    state: &AgentGraphRunState,
    command: &AgentCommand,
    inbox: &AgentRunInbox<Store, Clock>,
) -> AgentGraphEffectBridgeResult<()>
where
    Store: DurableStateStore<WorkflowState>,
    Clock: WorkflowClock,
{
    let AgentCommandKind::GraphReconciliationDecided {
        effect_id,
        decision: AgentGraphReconciliationDecision::Abandon { error_code },
    } = &command.kind
    else {
        return Ok(());
    };
    if error_code.len() <= AGENT_GRAPH_NODE_ERROR_CODE_MAX_LENGTH {
        return Ok(());
    }
    let node_id = node_id_for_effect(state, effect_id)?;
    let accepted = inbox.inner().state().map_err(AgentInboxError::from)?;
    let metadata = &command.metadata;
    if accepted
        .inbox_entry(&WorkflowMessageId::new(metadata.command_id.as_str()))
        .is_some()
        || accepted
            .inbox_entry_by_deduplication_key(&DeduplicationKey::new(
                metadata.deduplication_key.as_str(),
            ))
            .is_some()
    {
        return Ok(());
    }
    Err(AgentGraphEffectBridgeError::AbandonCodeTooLong {
        node_id,
        length: error_code.len(),
    })
}

fn apply_reconciliation_decision_command(
    plan: &AgentCompiledExecutionPlan,
    state: AgentGraphRunState,
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    validate_plan_state_for_command(plan, &state)?;
    let (effect_id, decision) = match &command.kind {
        AgentCommandKind::GraphReconciliationDecided {
            effect_id,
            decision,
        } => (effect_id, decision),
        _ => {
            return Err(AgentGraphEffectBridgeError::UnexpectedCommandKind {
                expected: "GraphReconciliationDecided",
                actual: command.kind.type_name(),
            });
        }
    };
    let node_id = node_id_for_effect(&state, effect_id)?;
    let node_state = state.node_states.get(&node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    let fence = effect_command_fence(
        plan,
        &state,
        node_state,
        effect_id,
        &command.metadata.run_id,
    )?;
    if fence == EffectCommandFence::Superseded {
        return Ok(noop_transition(state));
    }
    match node_state.status {
        AgentGraphNodeStatus::Completed
        | AgentGraphNodeStatus::Failed
        | AgentGraphNodeStatus::Cancelled => return Ok(noop_transition(state)),
        AgentGraphNodeStatus::Waiting
            if node_state.wait_reason == Some(AgentGraphWaitReason::Reconciliation) => {}
        status => {
            return Err(AgentGraphEffectBridgeError::InvalidNodeStatus { node_id, status });
        }
    }

    let received_at = command.metadata.received_at;
    let scheduler = AgentGraphScheduler::new();
    match (decision, fence) {
        (AgentGraphReconciliationDecision::NotExecuted, EffectCommandFence::Iteration(_)) => {
            Ok(scheduler.resume_parked_iteration(plan, state, node_id, received_at)?)
        }
        (AgentGraphReconciliationDecision::NotExecuted, _) => {
            Ok(scheduler.resume_parked_node(plan, state, node_id, received_at)?)
        }
        (
            AgentGraphReconciliationDecision::Abandon { error_code },
            EffectCommandFence::Iteration(index),
        ) => Ok(scheduler.fail_iterator_iteration(
            plan,
            state,
            node_id,
            AgentGraphWaitReason::Reconciliation,
            index,
            error_code.clone(),
            received_at,
        )?),
        (AgentGraphReconciliationDecision::Abandon { error_code }, _) => Ok(scheduler
            .fail_waiting_node(
                plan,
                state,
                node_id,
                AgentGraphWaitReason::Reconciliation,
                error_code.clone(),
                received_at,
            )?),
    }
}

/// Refuses an effect-keyed command that names the active iteration of an
/// iterator with an effect body at a generation above the iteration's own
/// (issue #234).
///
/// Only that state is refused, and before the inbox accepts the command, so
/// the refusal writes nothing. The node must already list the effect: an
/// iteration reaches a generation only by re-offering it, so a listed id
/// ahead of the iteration means the iteration lost the generation, which the
/// re-encode of a build that does not know it leaves. Every other command,
/// and every case a step here cannot settle (a plan that does not match the
/// state, an id no node lists, a plain node, no active iteration, an
/// earlier generation, another iteration's id), passes through to be
/// answered after acceptance as before.
fn ensure_generation_not_ahead(
    plan: &AgentCompiledExecutionPlan,
    state: &AgentGraphRunState,
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<()> {
    let effect_id = match &command.kind {
        AgentCommandKind::EffectCompleted { effect_id }
        | AgentCommandKind::EffectFailed { effect_id, .. }
        | AgentCommandKind::GraphReconciliationDecided { effect_id, .. } => effect_id,
        _ => return Ok(()),
    };
    if validate_plan_state_for_command(plan, state).is_err() {
        return Ok(());
    }
    let Ok(node_id) = node_id_for_effect(state, effect_id) else {
        return Ok(());
    };
    let Ok(node) = ensure_known_node(plan, &node_id) else {
        return Ok(());
    };
    if body_kind(node).is_none() {
        return Ok(());
    }
    let Some(iteration) = active_body_iteration(state, &node_id) else {
        return Ok(());
    };
    let generation = effect_generation_of(effect_id);
    if generation <= iteration.effect_generation {
        return Ok(());
    }
    let loop_key = iteration_loop_key(&node_id, iteration.iteration_index);
    let Ok(minted) = mint_effect(plan, node, &command.metadata.run_id, &loop_key, None) else {
        return Ok(());
    };
    let ahead = effect_id_for(&effect_identity_for_generation(
        &minted.generation_zero_identity,
        generation,
    ));
    if ahead != *effect_id {
        return Ok(());
    }
    Err(AgentGraphEffectBridgeError::EffectGenerationAhead {
        node_id,
        effect_id: effect_id.clone(),
        iteration_index: iteration.iteration_index,
        generation,
        current: iteration.effect_generation,
    })
}

/// What an effect-keyed command acts on, read from the effect id it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EffectCommandFence {
    /// The node itself: the id carries the node's current effect generation.
    Node,
    /// The active iteration, by index, of an iterator with an effect body:
    /// the id is that iteration's expected one.
    Iteration(u32),
    /// Nothing: a superseded generation's id, or for an iterator with an
    /// effect body any id but the active iteration's expected one (an
    /// earlier iteration's, or one arriving with no iteration active). The
    /// command is a no-op.
    Superseded,
}

/// Fences an effect-keyed command naming `effect_id` on its node.
///
/// A node is fenced by its own effect generation. An iterator with an effect
/// body keeps its node generation at 0, so it is fenced by the active
/// iteration's expected id instead ([`expected_iteration_effect_id`]), built
/// from the command's run.
fn effect_command_fence(
    plan: &AgentCompiledExecutionPlan,
    state: &AgentGraphRunState,
    node_state: &AgentGraphNodeState,
    effect_id: &AgentEffectId,
    run_id: &AgentRunId,
) -> AgentGraphEffectBridgeResult<EffectCommandFence> {
    let node = ensure_known_node(plan, &node_state.node_id)?;
    if body_kind(node).is_none() {
        return Ok(
            if effect_generation_of(effect_id) == node_state.effect_generation {
                EffectCommandFence::Node
            } else {
                EffectCommandFence::Superseded
            },
        );
    }
    let Some(iteration) = active_body_iteration(state, &node.node_id) else {
        return Ok(EffectCommandFence::Superseded);
    };
    if expected_iteration_effect_id(plan, node, run_id, iteration)? == *effect_id {
        Ok(EffectCommandFence::Iteration(iteration.iteration_index))
    } else {
        Ok(EffectCommandFence::Superseded)
    }
}

/// A node accepts an effect-keyed command while it waits on the kind's own
/// reason or is parked for reconciliation.
fn node_accepts_effect_command(
    node_state: &AgentGraphNodeState,
    kind_reason: AgentGraphWaitReason,
) -> bool {
    node_state.status == AgentGraphNodeStatus::Waiting
        && matches!(
            node_state.wait_reason,
            Some(reason) if reason == kind_reason || reason == AgentGraphWaitReason::Reconciliation
        )
}

fn apply_effect_completed_command(
    plan: &AgentCompiledExecutionPlan,
    state: AgentGraphRunState,
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    validate_plan_state_for_command(plan, &state)?;
    let effect_id = match &command.kind {
        AgentCommandKind::EffectCompleted { effect_id } => effect_id,
        _ => {
            return Err(AgentGraphEffectBridgeError::UnexpectedCommandKind {
                expected: "EffectCompleted",
                actual: command.kind.type_name(),
            });
        }
    };
    let node_id = node_id_for_effect(&state, effect_id)?;
    let node_state = state.node_states.get(&node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    let fence = effect_command_fence(
        plan,
        &state,
        node_state,
        effect_id,
        &command.metadata.run_id,
    )?;
    if fence == EffectCommandFence::Superseded {
        return Ok(noop_transition(state));
    }
    if node_state.status == AgentGraphNodeStatus::Completed {
        return Ok(noop_transition(state));
    }
    let kind_reason = wait_reason_for_effect_node(plan, &node_id)?;
    if !node_accepts_effect_command(node_state, kind_reason) {
        return Err(AgentGraphEffectBridgeError::InvalidNodeStatus {
            node_id,
            status: node_state.status,
        });
    }
    let wait_reason = node_state.wait_reason.unwrap_or(kind_reason);

    let output_refs = first_output_ref(plan, &node_id, command.payload_ref.clone())?;
    let received_at = command.metadata.received_at;
    let scheduler = AgentGraphScheduler::new();
    if let EffectCommandFence::Iteration(index) = fence {
        return Ok(scheduler.complete_iterator_iteration_from_effect(
            plan,
            state,
            node_id,
            wait_reason,
            index,
            output_refs,
            received_at,
        )?);
    }
    Ok(scheduler.complete_waiting_node(
        plan,
        state,
        node_id,
        wait_reason,
        output_refs,
        received_at,
    )?)
}

fn apply_effect_failed_command(
    plan: &AgentCompiledExecutionPlan,
    mut state: AgentGraphRunState,
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    validate_plan_state_for_command(plan, &state)?;
    let (effect_id, error_code) = match &command.kind {
        AgentCommandKind::EffectFailed {
            effect_id,
            error_code,
        } => (effect_id, bounded_node_error_code(error_code)),
        _ => {
            return Err(AgentGraphEffectBridgeError::UnexpectedCommandKind {
                expected: "EffectFailed",
                actual: command.kind.type_name(),
            });
        }
    };
    let node_id = node_id_for_effect(&state, effect_id)?;
    let node_state = state.node_states.get(&node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    let fence = effect_command_fence(
        plan,
        &state,
        node_state,
        effect_id,
        &command.metadata.run_id,
    )?;
    if fence == EffectCommandFence::Superseded {
        return Ok(noop_transition(state));
    }
    if matches!(
        node_state.status,
        AgentGraphNodeStatus::Failed | AgentGraphNodeStatus::Cancelled
    ) {
        return Ok(noop_transition(state));
    }
    let kind_reason = wait_reason_for_effect_node(plan, &node_id)?;
    if !node_accepts_effect_command(node_state, kind_reason) {
        return Err(AgentGraphEffectBridgeError::InvalidNodeStatus {
            node_id,
            status: node_state.status,
        });
    }
    let wait_reason = node_state.wait_reason.unwrap_or(kind_reason);
    let parked = wait_reason == AgentGraphWaitReason::Reconciliation;
    // An earlier build may have stored the whole of a code this one cuts.
    let same_cause = node_state
        .error_code
        .as_deref()
        .map(bounded_node_error_code)
        == Some(error_code);

    match failure_disposition(command)? {
        AgentGraphEffectFailureDisposition::RetryScheduled if parked => {
            // The entry was terminal when the park was accepted; a retry
            // report is stale.
            Ok(noop_transition(state))
        }
        AgentGraphEffectFailureDisposition::Reconcile if parked && same_cause => {
            Ok(noop_transition(state))
        }
        AgentGraphEffectFailureDisposition::Reconcile => Ok(AgentGraphScheduler::new()
            .park_waiting_node(
                plan,
                state,
                node_id,
                wait_reason,
                error_code,
                command.metadata.received_at,
            )?),
        AgentGraphEffectFailureDisposition::RetryScheduled => {
            let node_state = state.node_states.get_mut(&node_id).ok_or_else(|| {
                AgentGraphEffectBridgeError::MissingNodeState {
                    node_id: node_id.clone(),
                }
            })?;
            if same_cause {
                return Ok(noop_transition(state));
            }
            node_state.error_code = Some(error_code.to_string());
            node_state.updated_at = command.metadata.received_at;
            state.scheduler_revision += 1;
            state.blocked_reason = None;
            Ok(AgentGraphSchedulerTransition {
                state,
                changed_node_ids: vec![node_id],
                runnable_node_ids: Vec::new(),
            })
        }
        AgentGraphEffectFailureDisposition::Exhausted
        | AgentGraphEffectFailureDisposition::Terminal => {
            let scheduler = AgentGraphScheduler::new();
            let received_at = command.metadata.received_at;
            if let EffectCommandFence::Iteration(index) = fence {
                return Ok(scheduler.fail_iterator_iteration(
                    plan,
                    state,
                    node_id,
                    wait_reason,
                    index,
                    error_code,
                    received_at,
                )?);
            }
            Ok(scheduler.fail_waiting_node(
                plan,
                state,
                node_id,
                wait_reason,
                error_code,
                received_at,
            )?)
        }
    }
}

fn validate_plan_state_for_command(
    plan: &AgentCompiledExecutionPlan,
    state: &AgentGraphRunState,
) -> AgentGraphEffectBridgeResult<()> {
    validate_plan(plan)?;
    if state.plan_id != plan.plan_id {
        return Err(AgentGraphEffectBridgeError::PlanStateMismatch {
            field: "plan_id",
            reason: format!("state has {}, plan has {}", state.plan_id, plan.plan_id),
        });
    }
    if state.plan_fingerprint != plan.plan_fingerprint {
        return Err(AgentGraphEffectBridgeError::PlanStateMismatch {
            field: "plan_fingerprint",
            reason: format!(
                "state has {}, plan has {}",
                state.plan_fingerprint, plan.plan_fingerprint
            ),
        });
    }
    Ok(())
}

fn node_id_for_effect(
    state: &AgentGraphRunState,
    effect_id: &AgentEffectId,
) -> AgentGraphEffectBridgeResult<AgentCompiledNodeId> {
    state
        .node_states
        .values()
        .find(|node| {
            node.scheduled_effect_ids
                .iter()
                .any(|scheduled| scheduled == effect_id)
        })
        .map(|node| node.node_id.clone())
        .ok_or_else(|| AgentGraphEffectBridgeError::UnknownEffect {
            effect_id: effect_id.clone(),
        })
}

fn node_id_for_timer(
    state: &AgentGraphRunState,
    timer_id: &AgentTimerId,
) -> AgentGraphEffectBridgeResult<AgentCompiledNodeId> {
    state
        .node_states
        .values()
        .find(|node| node.timer_ids.iter().any(|scheduled| scheduled == timer_id))
        .map(|node| node.node_id.clone())
        .ok_or_else(|| AgentGraphEffectBridgeError::UnknownTimer {
            timer_id: timer_id.clone(),
        })
}

fn node_id_for_checkpoint(
    state: &AgentGraphRunState,
    checkpoint_id: &HumanCheckpointId,
) -> AgentGraphEffectBridgeResult<AgentCompiledNodeId> {
    state
        .node_states
        .values()
        .find(|node| {
            node.checkpoint_ids
                .iter()
                .any(|scheduled| scheduled == checkpoint_id)
        })
        .map(|node| node.node_id.clone())
        .ok_or_else(|| AgentGraphEffectBridgeError::UnknownCheckpoint {
            checkpoint_id: checkpoint_id.clone(),
        })
}

fn first_output_ref(
    plan: &AgentCompiledExecutionPlan,
    node_id: &AgentCompiledNodeId,
    result_ref: Option<ArtifactRef>,
) -> AgentGraphEffectBridgeResult<BTreeMap<AgentCompiledPortId, ArtifactRef>> {
    let Some(result_ref) = result_ref else {
        return Ok(BTreeMap::new());
    };
    let node = ensure_known_node(plan, node_id)?;
    let Some(port) = node
        .output_ports
        .iter()
        .min_by(|left, right| left.port_id.cmp(&right.port_id))
    else {
        return Ok(BTreeMap::new());
    };
    Ok(BTreeMap::from([(port.port_id.clone(), result_ref)]))
}

fn failure_disposition(
    command: &AgentCommand,
) -> AgentGraphEffectBridgeResult<AgentGraphEffectFailureDisposition> {
    command
        .attributes
        .get(ATTR_FAILURE_DISPOSITION)
        .ok_or(AgentGraphEffectBridgeError::InvalidFailureDisposition { disposition: None })?
        .parse()
}

fn noop_transition(state: AgentGraphRunState) -> AgentGraphSchedulerTransition {
    let runnable_node_ids = AgentGraphScheduler::new().runnable_nodes(&state);
    AgentGraphSchedulerTransition {
        state,
        changed_node_ids: Vec::new(),
        runnable_node_ids,
    }
}

fn ensure_known_node<'a>(
    plan: &'a AgentCompiledExecutionPlan,
    node_id: &AgentCompiledNodeId,
) -> AgentGraphEffectBridgeResult<&'a AgentCompiledPlanNode> {
    plan.nodes
        .iter()
        .find(|node| node.node_id == *node_id)
        .ok_or_else(|| AgentGraphEffectBridgeError::UnknownNode {
            node_id: node_id.clone(),
        })
}

/// Refuses a schedule of an iterator with an effect body that is `Running`
/// while it already lists the effect the schedule minted (issue #234).
///
/// A running node's active iteration has never had its expected effect
/// scheduled: a completion moves to the next iteration, and a `not-executed`
/// resume bumps the iteration's generation first. A listed one means the
/// iteration lost a generation, and scheduling it would dedupe onto an entry
/// already spent (`Exhausted`, its outcome decided as never executed) and
/// wait on it, or write that entry again where it was compacted away. A
/// plain effect node, and a `Waiting` repeat (the dedupe hit), pass through.
fn ensure_iteration_effect_not_listed(
    plan: &AgentCompiledExecutionPlan,
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    effect_id: &AgentEffectId,
) -> AgentGraphEffectBridgeResult<()> {
    let node = ensure_known_node(plan, node_id)?;
    if body_kind(node).is_none() {
        return Ok(());
    }
    let node_state = state.node_states.get(node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status != AgentGraphNodeStatus::Running
        || !node_state
            .scheduled_effect_ids
            .iter()
            .any(|scheduled| scheduled == effect_id)
    {
        return Ok(());
    }
    let Some(iteration) = active_body_iteration(state, node_id) else {
        return Ok(());
    };
    Err(AgentGraphEffectBridgeError::EffectAlreadyScheduled {
        node_id: node_id.clone(),
        effect_id: effect_id.clone(),
        iteration_index: iteration.iteration_index,
    })
}

/// A `Running` node schedules; a `Waiting` node admits only the id it
/// already holds under the same wait reason, a repeat that is the outbox's
/// dedupe hit.
///
/// For an iterator with an effect body `effect_id` is always the active
/// iteration's expected id (the loop key and generation are derived from the
/// state), so this holds it to one effect per iteration at a time: a repeat
/// of the active iteration's schedule is admitted, a schedule on a parked
/// node is refused until the iteration is resumed, and after an iteration
/// completes the node is `Running` for the next.
fn ensure_node_can_schedule_effect(
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    effect_id: &AgentEffectId,
    wait_reason: AgentGraphWaitReason,
) -> AgentGraphEffectBridgeResult<()> {
    let node_state = state.node_states.get(node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status == AgentGraphNodeStatus::Running {
        return Ok(());
    }
    if node_state.status == AgentGraphNodeStatus::Waiting
        && node_state.wait_reason == Some(wait_reason)
        && node_state
            .scheduled_effect_ids
            .iter()
            .any(|scheduled| scheduled == effect_id)
    {
        return Ok(());
    }

    Err(AgentGraphEffectBridgeError::InvalidNodeStatus {
        node_id: node_id.clone(),
        status: node_state.status,
    })
}

fn ensure_node_can_schedule_timer(
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    timer_id: &AgentTimerId,
) -> AgentGraphEffectBridgeResult<()> {
    let node_state = state.node_states.get(node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status == AgentGraphNodeStatus::Running {
        return Ok(());
    }
    if node_state.status == AgentGraphNodeStatus::Waiting
        && node_state.wait_reason == Some(AgentGraphWaitReason::Timer)
        && node_state
            .timer_ids
            .iter()
            .any(|scheduled| scheduled == timer_id)
    {
        return Ok(());
    }

    Err(AgentGraphEffectBridgeError::InvalidNodeStatus {
        node_id: node_id.clone(),
        status: node_state.status,
    })
}

fn ensure_node_can_open_checkpoint(
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    checkpoint_id: &HumanCheckpointId,
    effect_id: &AgentEffectId,
) -> AgentGraphEffectBridgeResult<()> {
    let node_state = state.node_states.get(node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status == AgentGraphNodeStatus::Running {
        return Ok(());
    }
    if node_state.status == AgentGraphNodeStatus::Waiting
        && node_state.wait_reason == Some(AgentGraphWaitReason::Human)
        && node_state
            .checkpoint_ids
            .iter()
            .any(|scheduled| scheduled == checkpoint_id)
        && node_state
            .scheduled_effect_ids
            .iter()
            .any(|scheduled| scheduled == effect_id)
    {
        return Ok(());
    }

    Err(AgentGraphEffectBridgeError::InvalidNodeStatus {
        node_id: node_id.clone(),
        status: node_state.status,
    })
}

/// What an effect of `node` minted under `loop_key` for `run_id` is, before
/// its generation: its kind, its target, and its generation-zero identity.
struct MintedEffect {
    kind: AgentEffectKind,
    target: AgentEffectTarget,
    generation_zero_identity: String,
}

/// Mints `node`'s effect kind, target and generation-zero identity under
/// `loop_key`, refusing a target class its own generation fence would
/// misread. Shared by the schedule and by the expected id a command is
/// matched against, so the two cannot drift.
fn mint_effect(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    run_id: &AgentRunId,
    loop_key: &str,
    max_attempts: Option<u32>,
) -> AgentGraphEffectBridgeResult<MintedEffect> {
    let kind = effect_kind_for_node(node)?;
    let target = effect_target_for_node(plan, node, loop_key, max_attempts)?;
    let target_class = target_class_from_attributes(&target.attributes, effect_node_kind(node));
    let generation_zero_identity =
        effect_identity(plan, node, run_id, loop_key, kind, &target_class);
    ensure_identity_reads_as_generation_zero(
        &node.node_id,
        &target_class,
        &generation_zero_identity,
    )?;
    Ok(MintedEffect {
        kind,
        target,
        generation_zero_identity,
    })
}

/// The effect id an identity names.
fn effect_id_for(identity: &str) -> AgentEffectId {
    AgentEffectId::new(format!("graph-effect:{identity}"))
}

/// The id [`effect_from_node_for_generation`] mints for `iteration` of the
/// iterator with an effect body `node` now: under the loop key
/// `<node>:<index>` at the iteration's own generation. Every command naming
/// one of the iterator's effects is matched against it; nothing about it is
/// stored.
pub(crate) fn expected_iteration_effect_id(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    run_id: &AgentRunId,
    iteration: &AgentGraphLoopInstanceState,
) -> AgentGraphEffectBridgeResult<AgentEffectId> {
    let loop_key = iteration_loop_key(&node.node_id, iteration.iteration_index);
    let minted = mint_effect(plan, node, run_id, &loop_key, None)?;
    Ok(effect_id_for(&effect_identity_for_generation(
        &minted.generation_zero_identity,
        iteration.effect_generation,
    )))
}

fn effect_from_node_for_generation(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    request: &AgentGraphEffectScheduleRequest,
    loop_key: &str,
    generation: u32,
) -> AgentGraphEffectBridgeResult<AgentEffect> {
    let MintedEffect {
        kind,
        target,
        generation_zero_identity,
    } = mint_effect(plan, node, &request.run_id, loop_key, request.max_attempts)?;
    let identity = effect_identity_for_generation(&generation_zero_identity, generation);
    let safety_class = node
        .target
        .as_ref()
        .and_then(|target| target.attributes.get(ATTR_AGENT_EFFECT_SAFETY_CLASS))
        .map(String::as_str);
    let idempotency_key = idempotency_key_for(
        &node.node_id,
        &generation_zero_identity,
        &identity,
        safety_class,
    )?;
    let durability = AgentDurabilityMetadata::new(
        AgentDeduplicationKey::new(format!("graph-effect-dedupe:{identity}")),
        request.causation_id.clone(),
        request.correlation_id.clone(),
    )
    .telemetry_context(request.telemetry_context.clone());
    let mut metadata = AgentEffectMetadata::new(
        effect_id_for(&identity),
        durability,
        AgentIdempotencyKey::new(idempotency_key),
        request.created_at,
    )?;
    if let Some(due_at) = request.due_at {
        metadata = metadata.due_at(due_at);
    }
    if let Some(timeout_ms) = request.timeout_ms {
        metadata = metadata.timeout_ms(timeout_ms);
    }

    let mut schedule = AgentEffectSchedule::new(kind, target, metadata)?;
    if let Some(payload_ref) = &request.payload_ref {
        schedule = schedule.payload_ref(payload_ref.clone());
    }
    if let Some(expected_result_type) = &request.expected_result_type {
        schedule = schedule.expected_result_type(expected_result_type.clone())?;
    }

    Ok(schedule.into_effect()?)
}

fn timer_from_node(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    request: &AgentGraphTimerScheduleRequest,
) -> AgentGraphEffectBridgeResult<AgentTimerEntry> {
    if node.kind != AgentCompiledNodeKind::TimerWait {
        return Err(AgentGraphEffectBridgeError::UnsupportedNodeKind {
            node_id: node.node_id.clone(),
            kind: node.kind,
        });
    }
    let identity = timer_identity(plan, node, request);
    let durability = AgentDurabilityMetadata::new(
        AgentDeduplicationKey::new(format!("graph-timer-dedupe:{identity}")),
        request.causation_id.clone(),
        request.correlation_id.clone(),
    )
    .telemetry_context(request.telemetry_context.clone());
    let policy = AgentTimerPolicy::new()
        .policy_name("graph-timer")
        .attribute(ATTR_NODE_KIND, node.kind.as_label())
        .attribute(ATTR_COMPILED_NODE_ID, node.node_id.as_str())
        .attribute(
            ATTR_COMPILED_PLAN_FINGERPRINT,
            plan.plan_fingerprint.as_str(),
        )
        .attribute(ATTR_LOOP_INSTANCE_ID, timer_loop_instance_key(request));
    Ok(AgentTimerEntry::new(
        AgentTimerId::new(format!("graph-timer:{identity}")),
        plan.workflow_id.clone(),
        request.run_id.clone(),
        request.tenant.clone(),
        request.due_at,
        durability,
        request.created_at,
    )?
    .policy(policy)?)
}

fn human_approval_request_from_node(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    request: &AgentGraphHumanCheckpointScheduleRequest,
) -> AgentGraphEffectBridgeResult<AgentHumanApprovalRequest> {
    if node.kind != AgentCompiledNodeKind::HumanCheckpoint {
        return Err(AgentGraphEffectBridgeError::UnsupportedNodeKind {
            node_id: node.node_id.clone(),
            kind: node.kind,
        });
    }
    let target = human_target_for_node(plan, node, request);
    let target_class = target_class_from_attributes(&target.attributes, node.kind);
    let identity = human_checkpoint_identity(plan, node, request, &target_class);
    let durability = AgentDurabilityMetadata::new(
        AgentDeduplicationKey::new(format!("graph-human-dedupe:{identity}")),
        request.causation_id.clone(),
        request.correlation_id.clone(),
    )
    .telemetry_context(request.telemetry_context.clone());
    let mut approval = AgentHumanApprovalRequest::new(
        request.checkpoint.clone(),
        AgentEffectId::new(format!("graph-human-approval:{identity}")),
        durability,
        AgentIdempotencyKey::new(format!("graph-human-idempotency:{identity}")),
        target,
    )?;
    if let Some(payload_ref) = &request.payload_ref {
        approval = approval.payload_ref(payload_ref.clone());
    }
    if let Some(expected_result_type) = &request.expected_result_type {
        approval = approval.expected_result_type(expected_result_type.clone())?;
    }
    if let Some(dispatch_at) = request.dispatch_at {
        approval = approval.dispatch_at(dispatch_at);
    }
    if let Some(timeout_ms) = request.timeout_ms {
        approval = approval.timeout_ms(timeout_ms);
    }
    Ok(approval)
}

fn human_target_for_node(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    request: &AgentGraphHumanCheckpointScheduleRequest,
) -> AgentEffectTarget {
    let mut target = request.target.clone();
    let target_class = target
        .attributes
        .get(ATTR_TARGET_CLASS)
        .filter(|value| !value.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| "human-checkpoint".to_string());
    target
        .attributes
        .entry(ATTR_TARGET_CLASS.to_string())
        .or_insert(target_class);
    target
        .attributes
        .insert(ATTR_NODE_KIND.to_string(), node.kind.as_label().to_string());
    target.attributes.insert(
        ATTR_COMPILED_NODE_ID.to_string(),
        node.node_id.as_str().to_string(),
    );
    target.attributes.insert(
        ATTR_COMPILED_PLAN_FINGERPRINT.to_string(),
        plan.plan_fingerprint.as_str().to_string(),
    );
    target.attributes.insert(
        ATTR_LOOP_INSTANCE_ID.to_string(),
        human_loop_instance_key(request).to_string(),
    );
    target
}

/// The effect kind `node` mints: its own kind's, or for an iterator with an
/// effect body the body kind's ([`effect_node_kind`]). An iterator without a
/// body, and every other kind that is no effect, is refused.
fn effect_kind_for_node(
    node: &AgentCompiledPlanNode,
) -> AgentGraphEffectBridgeResult<AgentEffectKind> {
    let kind = effect_node_kind(node);
    match kind {
        AgentCompiledNodeKind::ModelCall => Ok(AgentEffectKind::ModelCall),
        AgentCompiledNodeKind::ToolCall => Ok(AgentEffectKind::ToolCall),
        AgentCompiledNodeKind::ProcessCall => Ok(AgentEffectKind::ProcessCall),
        AgentCompiledNodeKind::HttpCall => Ok(AgentEffectKind::HttpCall),
        AgentCompiledNodeKind::GrpcCall => Ok(AgentEffectKind::GrpcCall),
        AgentCompiledNodeKind::StreamPublish => Ok(AgentEffectKind::StreamPublish),
        AgentCompiledNodeKind::ArtifactWrite => Ok(AgentEffectKind::ArtifactWrite),
        AgentCompiledNodeKind::ChildWorkflowCommand => Ok(AgentEffectKind::ChildWorkflowCommand),
        AgentCompiledNodeKind::Notification => Ok(AgentEffectKind::Notification),
        AgentCompiledNodeKind::AuditEvent => Ok(AgentEffectKind::AuditEvent),
        AgentCompiledNodeKind::Input
        | AgentCompiledNodeKind::Transform
        | AgentCompiledNodeKind::Branch
        | AgentCompiledNodeKind::Join
        | AgentCompiledNodeKind::Iterator
        | AgentCompiledNodeKind::HumanCheckpoint
        | AgentCompiledNodeKind::TimerWait
        | AgentCompiledNodeKind::Terminal => {
            Err(AgentGraphEffectBridgeError::UnsupportedNodeKind {
                node_id: node.node_id.clone(),
                kind,
            })
        }
    }
}

/// The wait reason `node`'s effect holds it on: its own kind's, or for an
/// iterator with an effect body the body kind's (`ChildWorkflow` for a
/// child-workflow command, `Effect` otherwise).
fn wait_reason_for_effect_node(
    plan: &AgentCompiledExecutionPlan,
    node_id: &AgentCompiledNodeId,
) -> AgentGraphEffectBridgeResult<AgentGraphWaitReason> {
    let node = ensure_known_node(plan, node_id)?;
    let kind = effect_node_kind(node);
    match kind {
        AgentCompiledNodeKind::ChildWorkflowCommand => Ok(AgentGraphWaitReason::ChildWorkflow),
        AgentCompiledNodeKind::ModelCall
        | AgentCompiledNodeKind::ToolCall
        | AgentCompiledNodeKind::ProcessCall
        | AgentCompiledNodeKind::HttpCall
        | AgentCompiledNodeKind::GrpcCall
        | AgentCompiledNodeKind::StreamPublish
        | AgentCompiledNodeKind::ArtifactWrite
        | AgentCompiledNodeKind::Notification
        | AgentCompiledNodeKind::AuditEvent => Ok(AgentGraphWaitReason::Effect),
        AgentCompiledNodeKind::Input
        | AgentCompiledNodeKind::Transform
        | AgentCompiledNodeKind::Branch
        | AgentCompiledNodeKind::Join
        | AgentCompiledNodeKind::Iterator
        | AgentCompiledNodeKind::HumanCheckpoint
        | AgentCompiledNodeKind::TimerWait
        | AgentCompiledNodeKind::Terminal => {
            Err(AgentGraphEffectBridgeError::UnsupportedNodeKind {
                node_id: node.node_id.clone(),
                kind,
            })
        }
    }
}

/// The effect body kind of an iterator that declares one; `None` for every
/// other node, an iterator without a body among them.
fn body_kind(node: &AgentCompiledPlanNode) -> Option<AgentCompiledNodeKind> {
    if node.kind != AgentCompiledNodeKind::Iterator {
        return None;
    }
    node.iterator_policy.and_then(|policy| policy.body_kind())
}

/// The kind `node`'s effects are minted as: an iterator with an effect body
/// mints its body kind's, every other node its own.
fn effect_node_kind(node: &AgentCompiledPlanNode) -> AgentCompiledNodeKind {
    body_kind(node).unwrap_or(node.kind)
}

/// The loop key of iteration `index` of the iterator `node_id`.
fn iteration_loop_key(node_id: &AgentCompiledNodeId, index: u32) -> String {
    format!("{node_id}:{index}")
}

/// The active iteration of the iterator `node_id`, when it is running: the
/// one an effect of an iterator with an effect body is minted for.
fn active_body_iteration<'a>(
    state: &'a AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
) -> Option<&'a AgentGraphLoopInstanceState> {
    AgentGraphScheduler::new()
        .active_iteration(state, node_id.clone())
        .filter(|iteration| iteration.status == AgentGraphNodeStatus::Running)
}

/// A refusal of an iterator's effect under `invalid-iterator-transition`.
fn invalid_iteration(node: &AgentCompiledPlanNode, reason: &str) -> AgentGraphEffectBridgeError {
    AgentGraphEffectBridgeError::Scheduler {
        error: AgentGraphSchedulerError::InvalidIteratorTransition {
            node_id: node.node_id.clone(),
            reason: reason.to_string(),
        },
    }
}

/// Recovery's rule for an iteration's effect, keyed off the effect.
///
/// An effect whose `loop_instance_id` attribute names its own node as
/// `<node>:<index>` ([`iteration_index_named`]) is an iteration's: it may
/// link only when the node's active, running iteration has that index and
/// the generation its id carries is that iteration's `effect_generation`.
/// Otherwise it is left alone, whatever the node's loop instances, so an
/// entry whose iteration start was never persisted links nothing. Every
/// other effect keeps the rule it had, which the caller's other checks
/// apply.
fn recovered_effect_may_link(
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    effect: &AgentEffect,
) -> bool {
    let Some(index) = effect
        .target
        .attributes
        .get(ATTR_LOOP_INSTANCE_ID)
        .and_then(|loop_key| iteration_index_named(node_id, loop_key))
    else {
        return true;
    };
    active_body_iteration(state, node_id).is_some_and(|iteration| {
        iteration.iteration_index == index
            && effect_generation_of(&effect.effect_id) == iteration.effect_generation
    })
}

/// The iteration index `loop_key` names for the node `node_id`, when it is
/// exactly the `<node>:<index>` [`iteration_loop_key`] writes: the node's own
/// id, a colon, and a `u32` in its canonical decimal form.
fn iteration_index_named(node_id: &AgentCompiledNodeId, loop_key: &str) -> Option<u32> {
    let index = loop_key
        .strip_prefix(node_id.as_str())?
        .strip_prefix(':')?
        .parse::<u32>()
        .ok()?;
    (iteration_loop_key(node_id, index) == loop_key).then_some(index)
}

/// Maps a recovered effect kind to the wait reason its graph node should carry.
///
/// This mirrors [`wait_reason_for_effect_node`] but keys off the effect kind
/// (available at recovery without the plan) instead of the node kind; the two
/// stay consistent because [`effect_kind_for_node`] derives the effect kind from
/// the node kind (for an iterator with an effect body, from its body kind, as
/// [`wait_reason_for_effect_node`] does).
fn effect_wait_reason(kind: AgentEffectKind) -> AgentGraphWaitReason {
    match kind {
        AgentEffectKind::ChildWorkflowCommand => AgentGraphWaitReason::ChildWorkflow,
        _ => AgentGraphWaitReason::Effect,
    }
}

/// Reports whether a node has reached a status that recovery must not resurrect
/// into `Waiting` (a stale outbox effect for such a node is a no-op on
/// completion).
const fn is_resolved_node_status(status: AgentGraphNodeStatus) -> bool {
    matches!(
        status,
        AgentGraphNodeStatus::Completed
            | AgentGraphNodeStatus::Skipped
            | AgentGraphNodeStatus::Failed
            | AgentGraphNodeStatus::Cancelled
            | AgentGraphNodeStatus::Terminal
    )
}

/// The target `node`'s effect is minted with under `loop_key`. For an
/// iterator with an effect body the kind it carries (as `node_kind`, and in
/// the default target class) is the body kind's.
fn effect_target_for_node(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    loop_key: &str,
    max_attempts: Option<u32>,
) -> AgentGraphEffectBridgeResult<AgentEffectTarget> {
    let target =
        node.target
            .as_ref()
            .ok_or_else(|| AgentGraphEffectBridgeError::MissingTarget {
                node_id: node.node_id.clone(),
                kind: node.kind,
            })?;
    let kind = effect_node_kind(node);
    let target_class = target_class(target, kind);
    let mut attributes = target.attributes.clone();
    attributes
        .entry(ATTR_TARGET_CLASS.to_string())
        .or_insert(target_class);
    attributes.insert(ATTR_NODE_KIND.to_string(), kind.as_label().to_string());
    attributes.insert(
        ATTR_COMPILED_NODE_ID.to_string(),
        node.node_id.as_str().to_string(),
    );
    attributes.insert(
        ATTR_COMPILED_PLAN_FINGERPRINT.to_string(),
        plan.plan_fingerprint.as_str().to_string(),
    );
    attributes.insert(ATTR_LOOP_INSTANCE_ID.to_string(), loop_key.to_string());
    if let Some(binding_ref) = &node.credential_binding_ref {
        attributes.insert(
            AGENT_CREDENTIAL_BINDING_REF_ATTRIBUTE.to_string(),
            binding_ref.as_str().to_string(),
        );
    }
    if let Some(max_attempts) = max_attempts {
        attributes.insert(
            ATTR_AGENT_EFFECT_MAX_ATTEMPTS.to_string(),
            max_attempts.to_string(),
        );
    }
    validate_max_attempts(&node.node_id, &attributes)?;

    Ok(AgentEffectTarget {
        target_type: target.target_type.clone(),
        name: target.name.clone(),
        address: target.address.clone(),
        attributes,
    })
}

/// Refuses an attempt bound that is not a positive decimal integer, so a
/// graph effect never reaches the lenient outbox conversion with a bad bound.
fn validate_max_attempts(
    node_id: &AgentCompiledNodeId,
    attributes: &BTreeMap<String, String>,
) -> AgentGraphEffectBridgeResult<()> {
    let Some(value) = attributes.get(ATTR_AGENT_EFFECT_MAX_ATTEMPTS) else {
        return Ok(());
    };
    match value.parse::<u32>() {
        Ok(max_attempts) if max_attempts > 0 => Ok(()),
        _ => Err(AgentGraphEffectBridgeError::InvalidCompiledPlan {
            validation_code: "invalid-effect-max-attempts",
            reason: format!(
                "node `{node_id}` declares `{ATTR_AGENT_EFFECT_MAX_ATTEMPTS}` = `{value}`; expected a positive decimal integer"
            ),
        }),
    }
}

fn target_class(target: &AgentCompiledNodeTarget, kind: AgentCompiledNodeKind) -> String {
    target
        .attributes
        .get(ATTR_TARGET_CLASS)
        .filter(|value| !value.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| format!("{}:{}", target.target_type, kind.as_label()))
}

fn target_class_from_attributes(
    attributes: &BTreeMap<String, String>,
    kind: AgentCompiledNodeKind,
) -> String {
    attributes
        .get(ATTR_TARGET_CLASS)
        .filter(|value| !value.trim().is_empty())
        .cloned()
        .unwrap_or_else(|| kind.as_label().to_string())
}

/// The generation-zero identity of `node`'s effect: from the run, the plan's
/// fingerprint, the node, the loop key, the effect kind and the target class,
/// and nothing else of a schedule request.
fn effect_identity(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    run_id: &AgentRunId,
    loop_key: &str,
    kind: AgentEffectKind,
    target_class: &str,
) -> String {
    format!(
        "run={};plan={};node={};loop={};kind={};target_class={}",
        run_id.as_str(),
        plan.plan_fingerprint.as_str(),
        node.node_id.as_str(),
        loop_key,
        kind.as_label(),
        target_class
    )
}

/// The identity for one effect generation: the generation-zero identity
/// itself at zero, so no stored id moves, and `{identity};gen={g}` from one.
fn effect_identity_for_generation(generation_zero_identity: &str, generation: u32) -> String {
    if generation == 0 {
        generation_zero_identity.to_string()
    } else {
        format!("{generation_zero_identity}{EFFECT_GENERATION_SUFFIX}{generation}")
    }
}

/// The generation an effect id was minted under, read back from its
/// trailing `;gen={g}`; zero when the suffix is absent or unparsable.
fn effect_generation_of(effect_id: &AgentEffectId) -> u32 {
    generation_read_from(effect_id.as_str())
}

fn generation_read_from(identity: &str) -> u32 {
    identity
        .rsplit_once(EFFECT_GENERATION_SUFFIX)
        .and_then(|(_, generation)| generation.parse::<u32>().ok())
        .unwrap_or(0)
}

/// The bridge never mints an id its own fence would misread: the identity
/// ends with the plan's free-form `target_class`, so a class ending in
/// `;gen=<n>` would make a generation-0 id read as generation `n` and the
/// node's own outcome would be fenced as superseded. Such a plan is refused
/// at every generation.
fn ensure_identity_reads_as_generation_zero(
    node_id: &AgentCompiledNodeId,
    target_class: &str,
    generation_zero_identity: &str,
) -> AgentGraphEffectBridgeResult<()> {
    if generation_read_from(generation_zero_identity) == 0 {
        return Ok(());
    }
    Err(AgentGraphEffectBridgeError::InvalidCompiledPlan {
        validation_code: "invalid-effect-target-class",
        reason: format!(
            "node `{node_id}` has target class `{target_class}`, which ends in `{EFFECT_GENERATION_SUFFIX}<n>` and would make its effect id read as another generation"
        ),
    })
}

/// The idempotency key for one generation by the target's declared safety
/// class: suffixed for `idempotent`, the bare generation-zero key for
/// `non-idempotent`, `reconcileable`, `read-only` and an absent class.
fn idempotency_key_for(
    node_id: &AgentCompiledNodeId,
    generation_zero_identity: &str,
    identity: &str,
    safety_class: Option<&str>,
) -> AgentGraphEffectBridgeResult<String> {
    match safety_class {
        Some("idempotent") => Ok(format!("graph-effect-idempotency:{identity}")),
        None | Some("non-idempotent" | "reconcileable" | "read-only") => Ok(format!(
            "graph-effect-idempotency:{generation_zero_identity}"
        )),
        Some(other) => Err(AgentGraphEffectBridgeError::InvalidCompiledPlan {
            validation_code: "invalid-effect-safety-class",
            reason: format!(
                "node `{node_id}` declares `{ATTR_AGENT_EFFECT_SAFETY_CLASS}` = `{other}`; expected read-only, idempotent, non-idempotent or reconcileable"
            ),
        }),
    }
}

fn timer_identity(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    request: &AgentGraphTimerScheduleRequest,
) -> String {
    format!(
        "run={};plan={};node={};loop={}",
        request.run_id.as_str(),
        plan.plan_fingerprint.as_str(),
        node.node_id.as_str(),
        timer_loop_instance_key(request)
    )
}

fn human_checkpoint_identity(
    plan: &AgentCompiledExecutionPlan,
    node: &AgentCompiledPlanNode,
    request: &AgentGraphHumanCheckpointScheduleRequest,
    target_class: &str,
) -> String {
    format!(
        "run={};plan={};node={};loop={};checkpoint={};target_class={}",
        request.run_id.as_str(),
        plan.plan_fingerprint.as_str(),
        node.node_id.as_str(),
        human_loop_instance_key(request),
        request.checkpoint.checkpoint_id.as_str(),
        target_class
    )
}

fn loop_instance_key(request: &AgentGraphEffectScheduleRequest) -> &str {
    request
        .loop_instance_id
        .as_deref()
        .unwrap_or(ROOT_LOOP_INSTANCE_ID)
}

fn timer_loop_instance_key(request: &AgentGraphTimerScheduleRequest) -> &str {
    request
        .loop_instance_id
        .as_deref()
        .unwrap_or(ROOT_LOOP_INSTANCE_ID)
}

fn human_loop_instance_key(request: &AgentGraphHumanCheckpointScheduleRequest) -> &str {
    request
        .loop_instance_id
        .as_deref()
        .unwrap_or(ROOT_LOOP_INSTANCE_ID)
}

/// Records `effect_id` on the node and holds it `Waiting` on `wait_reason`; a
/// repeat already recorded changes nothing.
///
/// For an iterator with an effect body this is the wait on the active
/// iteration's effect: its id joins the node's `scheduled_effect_ids` beside
/// every earlier iteration's, where cancellation's settle and recovery find
/// them.
fn record_scheduled_effect(
    mut state: AgentGraphRunState,
    request: &AgentGraphEffectScheduleRequest,
    effect_id: &AgentEffectId,
    wait_reason: AgentGraphWaitReason,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    let node_state = state.node_states.get_mut(&request.node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: request.node_id.clone(),
        }
    })?;
    let mut changed = false;
    if !node_state
        .scheduled_effect_ids
        .iter()
        .any(|scheduled| scheduled == effect_id)
    {
        node_state.scheduled_effect_ids.push(effect_id.clone());
        changed = true;
    }
    if node_state.status != AgentGraphNodeStatus::Waiting
        || node_state.wait_reason != Some(wait_reason)
    {
        node_state.status = AgentGraphNodeStatus::Waiting;
        node_state.wait_reason = Some(wait_reason);
        node_state.updated_at = request.created_at;
        changed = true;
    }

    let changed_node_ids = if changed {
        state.scheduler_revision += 1;
        state.blocked_reason = None;
        vec![request.node_id.clone()]
    } else {
        Vec::new()
    };
    let runnable_node_ids = AgentGraphScheduler::new().runnable_nodes(&state);

    Ok(AgentGraphSchedulerTransition {
        state,
        changed_node_ids,
        runnable_node_ids,
    })
}

fn record_scheduled_timer(
    mut state: AgentGraphRunState,
    request: &AgentGraphTimerScheduleRequest,
    timer_id: &AgentTimerId,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    let node_state = state.node_states.get_mut(&request.node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: request.node_id.clone(),
        }
    })?;
    let mut changed = false;
    if !node_state
        .timer_ids
        .iter()
        .any(|scheduled| scheduled == timer_id)
    {
        node_state.timer_ids.push(timer_id.clone());
        changed = true;
    }
    if node_state.status != AgentGraphNodeStatus::Waiting
        || node_state.wait_reason != Some(AgentGraphWaitReason::Timer)
    {
        node_state.status = AgentGraphNodeStatus::Waiting;
        node_state.wait_reason = Some(AgentGraphWaitReason::Timer);
        node_state.updated_at = request.created_at;
        changed = true;
    }

    let changed_node_ids = if changed {
        state.scheduler_revision += 1;
        state.blocked_reason = None;
        vec![request.node_id.clone()]
    } else {
        Vec::new()
    };
    let runnable_node_ids = AgentGraphScheduler::new().runnable_nodes(&state);

    Ok(AgentGraphSchedulerTransition {
        state,
        changed_node_ids,
        runnable_node_ids,
    })
}

fn record_open_checkpoint(
    mut state: AgentGraphRunState,
    request: &AgentGraphHumanCheckpointScheduleRequest,
    checkpoint_id: &HumanCheckpointId,
    effect_id: &AgentEffectId,
) -> AgentGraphEffectBridgeResult<AgentGraphSchedulerTransition> {
    let node_state = state.node_states.get_mut(&request.node_id).ok_or_else(|| {
        AgentGraphEffectBridgeError::MissingNodeState {
            node_id: request.node_id.clone(),
        }
    })?;
    let mut changed = false;
    if !node_state
        .checkpoint_ids
        .iter()
        .any(|scheduled| scheduled == checkpoint_id)
    {
        node_state.checkpoint_ids.push(checkpoint_id.clone());
        changed = true;
    }
    if !node_state
        .scheduled_effect_ids
        .iter()
        .any(|scheduled| scheduled == effect_id)
    {
        node_state.scheduled_effect_ids.push(effect_id.clone());
        changed = true;
    }
    if node_state.status != AgentGraphNodeStatus::Waiting
        || node_state.wait_reason != Some(AgentGraphWaitReason::Human)
    {
        node_state.status = AgentGraphNodeStatus::Waiting;
        node_state.wait_reason = Some(AgentGraphWaitReason::Human);
        node_state.updated_at = request.created_at;
        changed = true;
    }

    let changed_node_ids = if changed {
        state.scheduler_revision += 1;
        state.blocked_reason = None;
        vec![request.node_id.clone()]
    } else {
        Vec::new()
    };
    let runnable_node_ids = AgentGraphScheduler::new().runnable_nodes(&state);

    Ok(AgentGraphSchedulerTransition {
        state,
        changed_node_ids,
        runnable_node_ids,
    })
}
