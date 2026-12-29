//! The typed task entity, its definition, and its lifecycle.
//!
//! Owns [`AgentTaskEntity`], keyed by `(TenantId, AgentTaskId)`, with a
//! serializable command protocol; the versioned [`AgentTaskDefinition`] carrying
//! typed input and result schema references, deterministic result rules,
//! rejection limits, dependency policy, and per-task budgets; the task lifecycle
//! and its durable, bounded, acyclic dependencies; and the bounded materialized
//! state that keeps history and content behind cursors and artifact references.
//!
//! Result proposals are validated in-entity by deterministic rules only. Model-
//! assisted evaluation is a durable effect, never in-entity I/O. Tasks
//! deliberately left unassigned to an agent and completed by an authenticated
//! human or service travel the same typed validation path.
//!
//! Specification: sections 6.4, 9.1, 9.2, 9.6, and 9.8; human-owned tasks in
//! section 8.12. Filled by slice 1.4; human-owned completion by slice 5.4.
//!
//! # The entity is a choreography participant
//!
//! The task's durable state carries the [`AgentExchangeJournal`], so an exchange
//! it owes is persisted in the *same* compare-and-set as the domain transition
//! that owed it, and a decision it returns is persisted in the same
//! compare-and-set as the transition that produced it. Every cross-entity step
//! travels the substrate of [`crate::choreography`]; there is no colocated
//! shortcut.
//!
//! ```text
//! ingress (durable, deduplicated)
//!     -> Create command (operation id from the ingress)      [1 CAS]
//!     -> assignment decision, read from the agent's durable
//!        definition and admission state — never a synchronous
//!        round trip through AgentEntity                      [1 CAS + run-creation owed]
//!     -> run-creation exchange -> AgentRunEntity
//!     -> run acceptance reply -> task InProgress             [1 CAS]
//!     ...
//!     -> result-proposal exchange from the run
//!     -> deterministic validation, durable accept/reject     [1 CAS]
//!     -> the decision travels home as the exchange's reply
//! ```
//!
//! A delegating run (M4) creates a child task through the
//! [`AgentExchangeKind::Creation`] exchange instead of an ingress command; both
//! reach the same bounded transition, so the two paths cannot diverge.
//!
//! # The assignment decision is a separate transition
//!
//! Creating a task and deciding its assignment are two transitions, because the
//! decision needs the agent's durable definition and admission state and reading
//! it is I/O. The entity performs that bounded durable read *outside* the
//! transition — [`load_agent_entity_state`], never a command round trip through
//! [`crate::agent::AgentEntity`] ([specification 9.8](../../../docs/plans/rakka-agent/spec.md))
//! — and then runs a pure, bounded transition over the facts it read. The
//! transition is idempotent: it is fenced on the task's own status and current
//! assignment, and the run-creation operation id is derived from the task and
//! the assignment generation, so a replay resolves to the same run rather than a
//! second one.
//!
//! # Bounded state
//!
//! The materialized record ([`AgentTask`]) holds only what the next legal
//! transition needs: identity, status, revisions, a bounded dependency summary,
//! the *current* assignment, pending references, the accepted result reference,
//! and the terminal reason. It never accumulates: superseded assignments, result
//! proposals, and rejection decisions leave the record and become
//! [`AgentTaskHistoryEntry`] rows, readable only through the bounded, authorized
//! cursor of an [`AgentTaskHistoryStore`]
//! ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)). Content beyond
//! [`AGENT_TASK_INLINE_CONTENT_MAX_BYTES`] must arrive as an artifact reference;
//! a creation whose materialized record would exceed
//! [`AGENT_TASK_MATERIALIZED_MAX_BYTES`] is rejected rather than persisted.
//!
//! History is written through a bounded outbox in the entity's own state, for
//! the same reason the exchange journal is: an entry is committed by the
//! transition that produced it, and
//! [`AgentTaskEntityStore::settle_side_effects`] appends it to the sink
//! afterwards. An append is idempotent on `(scope, sequence)`, so a flush
//! interrupted anywhere is safe to re-drive, and no transition can commit while
//! forgetting the history it owes.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rakka_agent_workflow::{
    require_agent_trace_context, AgentCausationId, AgentCorrelationId, AgentSpanLink,
    AgentTelemetryContext, AgentTimestampMillis, AgentTraceContext, ArtifactRef,
    StateSchemaVersion,
};
use rakka_core::{
    actor_future, Actor, ActorAction, ActorContext, ActorFuture, ActorOptions, MetricsRecorder,
    NoopMetricsRecorder, ReplyTo,
};
use rakka_persistence::{DurableError, DurableStateStore, PersistenceId};
use rakka_sharding::{
    ClusterNodeRuntime, ClusterNodeRuntimeResult, ClusterSharding, ClusterShardingResult, Entity,
    EntityContext, EntityId, EntityTypeKey, EntityTypeRegistration, ShardBufferConfig,
    ShardedEntityRef,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::admission::AgentAdmissionRefusal;
use crate::agent::{
    load_agent_entity_state, AgentEntityState, AgentLifecycleStatus, AGENT_TERMINATED_CODE,
};
use crate::budget::{
    AgentBudgetAllocation, AgentBudgetConsumption, AgentBudgetDimension, AgentBudgetExhaustion,
    AgentBudgetGrant, AgentBudgetLimits, AgentChildEscrow, AgentEscrowChildId, AgentEscrowError,
    AgentEscrowLedger, AgentRunCapBinder, AGENT_ESCROW_CHILD_CAPACITY,
    AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN,
};
use crate::choreography::{
    drive_exchanges, AgentChoreographyError, AgentChoreographyResult, AgentEntityAddress,
    AgentExchangeDriveReport, AgentExchangeEnvelope, AgentExchangeHost, AgentExchangeInitiation,
    AgentExchangeJournal, AgentExchangeKind, AgentExchangeParticipant, AgentExchangePayload,
    AgentExchangeReply, AgentExchangeResult, AgentExchangeRouter, AgentExchangeState,
    AgentExchangeTransition, PublishedRows, AGENT_EXCHANGE_PENDING_CAPACITY,
};
use crate::decision_ledger::AgentDecisionLedger;
use crate::definition::{
    AgentBudgetCeilings, AgentCapabilityId, AgentCoordinationCapabilityKind, AgentOperationClass,
    AgentPolicyRefs, AgentRevisionNumber, AgentRevisionProvenance, AgentTaskDefinitionId,
};
use crate::evaluation::{
    AgentGoalEvaluationRecord, AgentGoalStagnationAction, AgentGoalStagnationPolicy,
    AgentStagnationTrigger,
};
use crate::goal::{
    AgentGoalCriteriaSource, AgentGoalDecision, AgentGoalDelegationBudget, AgentGoalError,
    AgentGoalExhaustionAction, AgentGoalMode, AgentGoalOutcome, AgentGoalSpecDraft,
    AgentGoalSpecRevision, AgentGoalState, AgentGoalStatus, AgentGoalStatusView,
    AgentGoalTerminalReason, AgentGoalWaitReason,
};
use crate::identity::{
    validated_id, AgentDelegationId, AgentGoalId, AgentId, AgentIdentityError, AgentOperationId,
    AgentOperationKind, AgentRunId, AgentRunScope, AgentScope, AgentTaskId, AgentTaskScope,
    AgentWakeId, TenantId, AGENT_IDENTITY_MAX_LENGTH,
};
use crate::observability::{
    agent_durable_span_identity, agent_linked_telemetry_context, agent_span_link,
    record_agent_domain_counter, record_unsettleable_exchanges, AgentSegmentIdentity,
    AgentSegmentOperation, AgentSegmentSink, AgentSegmentTimer, AgentTelemetrySegment,
    AGENT_WAIT_KIND_WAKE, AGENT_WAIT_RESOLUTION_ADMITTED, AGENT_WAIT_RESOLUTION_ENDED,
    LINK_KIND_PARKED_WAIT, LINK_KIND_RESUME_REQUEST, METRIC_AGENT_DEPENDENCY_OUTCOMES,
    METRIC_AGENT_EPOCHS, METRIC_AGENT_GOAL_LIFECYCLE, METRIC_AGENT_GOAL_STAGNATION,
    METRIC_AGENT_GOAL_STATUS, METRIC_AGENT_HUMAN_RESULTS, METRIC_AGENT_WAKE_DISPOSITIONS,
    METRIC_AGENT_WORK_GATE_FAULTS, SEGMENT_ATTR_WAIT_KIND, SEGMENT_ATTR_WAIT_RESOLUTION,
    SEGMENT_ATTR_WAKE_DISPOSITION, SEGMENT_ATTR_WAKE_TRIGGER,
};
use crate::schema::{
    AgentRecordKind, AgentSchemaError, AgentSchemaPolicy, VersionedAgentRecord,
    CURRENT_AGENT_TASK_DEFINITION_SCHEMA_VERSION, CURRENT_AGENT_TASK_HISTORY_SCHEMA_VERSION,
    CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION, INITIAL_AGENT_TASK_STATE_SCHEMA_VERSION,
};
use crate::wake::{
    epoch_admission_operation_id, epoch_result_operation_id, epoch_task_id_for_wake,
    AgentEpochOutcomeClass, AgentEpochRef, AgentGoalLifecycleStatus, AgentWakeBinding,
    AgentWakeControllerState, AgentWakeError, AgentWakeOutcome, AgentWakePolicyRevision,
    AgentWakeStatusView, ScheduleRevision, AGENT_WAKE_ID_PREFIX,
};
use crate::wake_timers::{AgentWakeRewakeParker, AgentWakeTimerError};
use crate::work_gate::{
    validate_work_hold_code, AgentWorkAdmission, AgentWorkAnswer, AgentWorkGate,
    AgentWorkGateFaultLog, AgentWorkOrigin, AgentWorkRequest, AGENT_WORK_HELD_CODE,
};

mod ended_run;

use ended_run::{owed_run_outcome_ask, owes_run_end, settle_ended_run};
pub use ended_run::{AGENT_RUN_CANCELLED_REASON, AGENT_RUN_END_UNREPORTED_CODE};

/// Default sharded entity type of the typed-task entity.
pub const DEFAULT_AGENT_TASK_ENTITY_TYPE: &str = "RakkaAgentTask";

/// Maximum length, in bytes, of a task definition's outcome-oriented
/// description.
pub const AGENT_TASK_DESCRIPTION_MAX_LENGTH: usize = 1024;

/// Maximum length, in bytes, of any bounded free-text detail persisted by the
/// task: a rejection detail, a refusal detail, a cancellation reason, or the
/// sanitized feedback returned to a run.
pub const AGENT_TASK_DETAIL_MAX_LENGTH: usize = 512;

/// Largest inline task input or result content, in bytes, once serialized.
///
/// Anything larger must arrive as an [`ArtifactRef`]. The bound is what keeps a
/// task's materialized state, its mailbox, and the exchange payload that carries
/// its assignment all within their own limits
/// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)).
pub const AGENT_TASK_INLINE_CONTENT_MAX_BYTES: usize = 8 * 1024;

/// Largest materialized task record, in bytes, once serialized.
///
/// Checked before a creation is persisted, so an oversized definition or input
/// is refused at admission rather than discovered when durable state has already
/// grown unbounded. It bounds [`AgentTask`], the task's own domain record; the
/// exchange journal alongside it is bounded by the substrate's own constants.
pub const AGENT_TASK_MATERIALIZED_MAX_BYTES: usize = 32 * 1024;

/// Bytes of growth headroom an admitted task record keeps below
/// [`AGENT_TASK_MATERIALIZED_MAX_BYTES`].
///
/// After admission, the materialized record may still grow by one live
/// assignment and its run's escrow child, one assignment refusal, one
/// rejection decision, one terminal reason, each declared dependency's
/// registration marker and resolution outcome, and, during a handoff, the
/// transfer record with the target's assignment and escrow child beside the
/// source's — each of them individually bounded, and together under this
/// reserve. Since issue #257 an escrow child may also record its cap (up to
/// about 230 bytes per child) and the task [`AgentTask::agent_cap_stop`]
/// (about 30 bytes). Since issue #305 the child may also record whose figure
/// each cap is (up to about 200 bytes more), and the task whose cap stopped a
/// run (about 35 bytes).
///
/// Measured at its widest (the longest tenant, agent and task ids, every
/// dependency the task may declare, a deployment cap in every conserved
/// dimension, a handoff with a minimal transfer record, a cap stop and a
/// cancellation under the longest reason), that lifecycle grows a record
/// admitted at the line by 8,361 bytes: about 900 for the registration
/// markers, 2,600 for the handoff, 1,800 for the rejection and 1,700 for
/// the first assignment (`the_growth_reserve_holds_the_worst_case_lifecycle`
/// in `tests/task_bounded_state.rs`). Issue #305 raised the reserve from
/// 6 KiB to 9 KiB to hold it. A transfer record wider than the room left is
/// refused by the handoff's own check against the full bound.
///
/// Creation and post-creation dependency declarations therefore enforce the
/// materialized bound *minus* this reserve: a task the entity admits can
/// never later be refused its own assignment, rejection, or terminal reason
/// because the record it was admitted with left no room. It is the same
/// reservation [`AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH`] makes for derived run
/// ids.
///
/// A continuous root's epochs and wake deliveries hold only the wake
/// controller's growth to the reserve (issue #248). A transition that adds an
/// occurrence, by admitting, promoting or parking one, keeps it; a delivery
/// measures it where the occurrence is added, before the goal projections,
/// whose own growth the reserve keeps room for. An epoch's settlement, a hand
/// release, or a delivery that adds no occurrence is checked against the full
/// bound, so a root that something else took past the reserve line still
/// takes its epochs' results. A release whose promotion would not fit within
/// the reserve applies without it, and the occurrence stays parked. The
/// goal's other commands keep the reserve.
pub const AGENT_TASK_STATE_GROWTH_RESERVE_BYTES: usize = 9 * 1024;

/// Default horizon, in milliseconds, a board-governed task may wait unclaimed
/// before the settle pass expires it: one day.
pub const AGENT_TASK_DEFAULT_MAX_UNCLAIMED_MILLIS: u64 = 86_400_000;

/// Maximum number of deterministic result rules one task definition may carry.
pub const AGENT_TASK_MAX_RESULT_RULES: usize = 32;

/// Maximum length, in bytes, of the JSON pointer one result rule inspects.
pub const AGENT_TASK_RULE_POINTER_MAX_LENGTH: usize = 256;

/// Maximum number of permitted values one one-of result rule may carry.
pub const AGENT_TASK_RULE_ONE_OF_MAX_VALUES: usize = 32;

/// Maximum length, in bytes, of one permitted one-of value.
pub const AGENT_TASK_RULE_VALUE_MAX_LENGTH: usize = 256;

/// Maximum number of dependencies one task may declare.
pub const AGENT_TASK_MAX_DEPENDENCIES: usize = 32;

/// Maximum declared ancestor depth carried by a dependency declaration.
///
/// The ancestors are what make the dependency graph acyclic without a global
/// read: a task refuses a dependency that already lists the task itself as an
/// ancestor. The chain is bounded because durable state is.
pub const AGENT_TASK_MAX_DEPENDENCY_DEPTH: usize = 32;

/// Maximum number of dependents one task may durably register.
///
/// Symmetric with [`AGENT_TASK_MAX_DEPENDENCIES`]: the reverse edges are
/// bounded exactly like the forward edges, so neither side of the dependency
/// graph can grow a task's materialized record without bound. Entries are
/// never pruned, so the ceiling counts every dependent that ever registered
/// while the task was nonterminal, not the ones still live.
///
/// The thirty-third registration is refused `task-dependents-exhausted`, and
/// the refusal stays outstanding: the dependent waits `Blocked`, and its edge
/// stays unresolved. The upstream holds no registry entry for it, so it is
/// owed no notification, but an upstream that has ended answers any
/// registration with its outcome before it checks this ceiling. The
/// dependent's first settle pass after the upstream ends therefore gets the
/// upstream's true outcome (issue #295). An upstream that never ends leaves
/// the dependent `Blocked`, as it leaves the dependents that fit.
pub const AGENT_TASK_MAX_DEPENDENTS: usize = 32;

/// How many rejected human-submission operation ids the task remembers past
/// the operation log's bounded window.
///
/// The ring is what keeps a replayed rejected submission from spending the
/// rejection budget twice: the most recent rejection echoes from the task's
/// materialized `last_rejection`, and an older replay found in the ring is
/// refused without a second validation decision. The rejection *limit* is
/// definition-declared with no upper bound, so the echo needs its own cap.
pub const AGENT_TASK_REJECTED_SUBMISSION_ECHO_CAPACITY: usize = 32;

/// Maximum number of evidence artifact references one result proposal may carry.
pub const AGENT_TASK_MAX_EVIDENCE_ARTIFACTS: usize = 8;

/// How many resolved operation ids the task entity remembers for deduplication.
///
/// The window is the fast path; every command transition is additionally fenced
/// by the task's own durable state, so a replay older than the window is still
/// refused rather than applied twice. A decision
/// ([`AgentTaskEntityCommand::records_decision`]) is answered past the window
/// from the task's decision ledger instead, with its original outcome.
pub const AGENT_TASK_OPERATION_LOG_CAPACITY: usize = 64;

/// How many history entries the task may owe its sink at once.
///
/// An owed entry is never dropped — that would silently lose audit history — so
/// this is a bound the entity enforces at its door: a task whose sink has been
/// unreachable long enough to fill the outbox refuses further transitions rather
/// than growing an unbounded durable record.
pub const AGENT_TASK_PENDING_HISTORY_CAPACITY: usize = 64;

/// The most history entries any one transition can record.
///
/// A creation is the worst case: one row for the task, one for each dependency
/// it declares, one for the goal contract it may institute active, and one for
/// the assignment its own eligibility may decide. The entity requires this much
/// headroom before it runs a transition, which is what lets recording an entry
/// be infallible — an owed entry is never dropped, and a backed-up sink is
/// refused at the entity's door instead.
pub const AGENT_TASK_MAX_HISTORY_PER_TRANSITION: usize = AGENT_TASK_MAX_DEPENDENCIES + 3;

/// Largest page one history cursor may request.
pub const AGENT_TASK_HISTORY_MAX_PAGE_SIZE: usize = 64;

/// Default page size of a history cursor.
pub const AGENT_TASK_HISTORY_DEFAULT_PAGE_SIZE: usize = 16;

/// Payload type of an [`AgentTaskCreation`] exchange command.
pub const AGENT_TASK_CREATION_PAYLOAD_TYPE: &str = "rakka.agent.TaskCreation";

/// Payload type of an [`AgentExchangeKind::EpochResult`] exchange.
pub const AGENT_EPOCH_RESULT_PAYLOAD_TYPE: &str = "rakka.agent.EpochResult";

/// Payload type of the controller's reply to an epoch result.
pub const AGENT_EPOCH_RESULT_OUTCOME_PAYLOAD_TYPE: &str = "rakka.agent.EpochResultOutcome";

/// Payload type of an [`AgentExchangeKind::DelegationResult`] exchange.
pub const AGENT_DELEGATION_RESULT_PAYLOAD_TYPE: &str = "rakka.agent.DelegationResult";

/// Payload type of the parent run's reply to a delegation result.
pub const AGENT_DELEGATION_RESULT_OUTCOME_PAYLOAD_TYPE: &str =
    "rakka.agent.DelegationResultOutcome";

/// Payload type of an [`AgentExchangeKind::GoalEvaluation`] exchange: the
/// full [`crate::evaluation::AgentGoalEvaluationRecord`].
pub const AGENT_GOAL_EVALUATION_PAYLOAD_TYPE: &str = "rakka.agent.GoalEvaluation";

/// Payload type of the coordinating task's reply to a goal evaluation.
pub const AGENT_GOAL_EVALUATION_OUTCOME_PAYLOAD_TYPE: &str = "rakka.agent.GoalEvaluationOutcome";

/// Payload type of an [`AgentExchangeKind::RunCancel`] exchange command.
pub const AGENT_RUN_CANCEL_PAYLOAD_TYPE: &str = "rakka.agent.RunCancel";

/// Payload type of the run's receipt replying to a [`AgentExchangeKind::RunCancel`].
pub const AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE: &str = "rakka.agent.RunCancelReceipt";

/// Payload type of an [`AgentExchangeKind::DelegationCancel`] exchange command.
pub const AGENT_DELEGATION_CANCEL_PAYLOAD_TYPE: &str = "rakka.agent.DelegationCancel";

/// Payload type of the child task's receipt replying to a
/// [`AgentExchangeKind::DelegationCancel`].
pub const AGENT_DELEGATION_CANCEL_RECEIPT_PAYLOAD_TYPE: &str =
    "rakka.agent.DelegationCancelReceipt";

/// Payload type of an [`AgentExchangeKind::HandoffResult`] exchange notice.
pub const AGENT_HANDOFF_RESULT_PAYLOAD_TYPE: &str = "rakka.agent.HandoffResult";

/// Payload type of the source run's receipt replying to an
/// [`AgentExchangeKind::HandoffResult`].
pub const AGENT_HANDOFF_RESULT_RECEIPT_PAYLOAD_TYPE: &str = "rakka.agent.HandoffResultReceipt";

/// Payload type of an [`AgentExchangeKind::DependencyRegistration`] exchange
/// command.
pub const AGENT_DEPENDENCY_REGISTRATION_PAYLOAD_TYPE: &str = "rakka.agent.DependencyRegistration";

/// Payload type of the upstream task's receipt replying to a
/// [`AgentExchangeKind::DependencyRegistration`].
pub const AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE: &str =
    "rakka.agent.DependencyRegistrationReceipt";

/// Payload type of an [`AgentExchangeKind::DependencyOutcome`] exchange
/// notice.
pub const AGENT_DEPENDENCY_OUTCOME_PAYLOAD_TYPE: &str = "rakka.agent.DependencyOutcome";

/// Payload type of the dependent task's receipt replying to a
/// [`AgentExchangeKind::DependencyOutcome`].
pub const AGENT_DEPENDENCY_OUTCOME_RECEIPT_PAYLOAD_TYPE: &str =
    "rakka.agent.DependencyOutcomeReceipt";

/// Payload type of the governing task's receipt replying to a
/// [`AgentExchangeKind::ConversationTerminalNotice`].
pub const AGENT_CONVERSATION_TERMINAL_RECEIPT_PAYLOAD_TYPE: &str =
    "rakka.agent.ConversationTerminalReceipt";

/// Payload type of an [`AgentRunAssignment`] exchange command.
pub const AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE: &str = "rakka.agent.RunAssignment";

/// Payload type of an [`AgentRunAcceptance`] exchange result.
pub const AGENT_RUN_ACCEPTANCE_PAYLOAD_TYPE: &str = "rakka.agent.RunAcceptance";

/// Payload type of an [`AgentTaskResultProposal`] exchange command.
pub const AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE: &str = "rakka.agent.TaskResultProposal";

/// Payload type of an [`AgentTaskDecision`] exchange result.
pub const AGENT_TASK_DECISION_PAYLOAD_TYPE: &str = "rakka.agent.TaskDecision";

/// Refusal code of an [`AgentTaskDecision::Refused`] fenced by a newer
/// assignment generation.
///
/// It is the one refusal the run maps to a distinct terminal status
/// ([`crate::run::AgentRunStatus::Superseded`]), so both sides name it through
/// this constant rather than each holding its own copy of the literal. The
/// string is wire and durable surface — it never changes.
pub const AGENT_TASK_REFUSAL_STALE_GENERATION: &str = "stale-assignment-generation";

/// Refusal code of a proposal the task would not validate because its
/// cancellation is propagating
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Like [`AGENT_TASK_REFUSAL_STALE_GENERATION`], it is the one refusal the run
/// maps to a distinct terminal disposition — here the cancellation wind-down,
/// not a failure — so both sides name it through this constant rather than
/// each holding its own copy of the literal. Under the deferred-terminal task
/// the refusal carries a *nonterminal* status, so the run cannot infer the
/// cancellation from the status alone; this code is what it reads. The string
/// is wire and durable surface — it never changes.
pub const AGENT_TASK_REFUSAL_CANCEL_REQUESTED: &str = "task-cancel-requested";

/// Resolution code of a handoff the terminal transition settled because the
/// task ended while the transfer was still unresolved
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)'s
/// single-attempt rule, terminal arm).
///
/// A pending transfer must not cross the terminal boundary unresolved — the
/// owed handoff result derives only from a settled provenance — so the
/// terminalization settles it. A result accepted from the transfer's own
/// minted generation settles `Accepted`; every other terminal flavor settles
/// `Refused` under this code, which reaches the source run through its
/// handoff-result notice. The string is wire and durable surface — it never
/// changes.
pub const AGENT_TASK_HANDOFF_TERMINAL_CODE: &str = "handoff-task-terminal";

/// Payload type of the [`AgentTaskOutcome`] an accepted
/// [`AgentExchangeKind::Creation`] reply carries.
///
/// A refused creation carries an [`AgentTaskDecision::Refused`] under
/// [`AGENT_TASK_DECISION_PAYLOAD_TYPE`] instead; an initiator settling a
/// creation branches on the reply's payload type, and each type names exactly
/// one wire shape.
pub const AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE: &str = "rakka.agent.TaskCreationOutcome";

/// The longest `-gen-{generation}` suffix a derived run id can carry: the
/// separator plus a full-width `u64` generation.
const AGENT_TASK_RUN_SUFFIX_MAX_LENGTH: usize = "-gen-".len() + 20;

/// Longest id an agent-owned task may use, in bytes.
///
/// The run serving one assignment generation derives its id as
/// `{task}-gen-{generation}` ([`run_id_for_assignment`]), and the derived id
/// must itself satisfy [`AGENT_IDENTITY_MAX_LENGTH`]. Creation reserves room
/// for the longest possible suffix, so a task admitted here can never become
/// unassignable when its assignment is decided.
pub const AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH: usize =
    AGENT_IDENTITY_MAX_LENGTH - AGENT_TASK_RUN_SUFFIX_MAX_LENGTH;

const DEFAULT_AGENT_TASK_PASSIVATION_BUFFER_DURATION: Duration = Duration::from_millis(25);

/// The source of the durable timestamps a task's transitions are stamped with.
///
/// It is injectable because a durable timestamp is part of the record a
/// transition writes: a test that drives recovery has to be able to control it,
/// exactly as the choreography tests control theirs.
pub type AgentTaskClock = Arc<dyn Fn() -> AgentTimestampMillis + Send + Sync>;

/// A clock reading the system's wall clock.
#[must_use]
pub fn system_task_clock() -> AgentTaskClock {
    Arc::new(|| {
        let millis = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| {
                u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
            });
        AgentTimestampMillis::new(millis)
    })
}

/// Result type for typed-task operations.
pub type AgentTaskResult<T> = Result<T, AgentTaskError>;

validated_id! {
    /// Stable identity of one schema a task's input or result is validated
    /// against ([specification 9.1](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The schema itself is application-owned. The task persists only the
    /// reference, so a durable result can always be interpreted against the
    /// exact schema revision that accepted it.
    pub AgentSchemaId, "agent_schema_id"
}

validated_id! {
    /// Stable identity of one deterministic result rule.
    ///
    /// It is persisted on every rejection, so an operator can always name the
    /// rule that refused a result
    /// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
    pub AgentTaskRuleId, "agent_task_rule_id"
}

/// A versioned reference to the schema a typed value must satisfy.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AgentSchemaRef {
    /// Stable schema identity.
    pub schema_id: AgentSchemaId,
    /// Monotonic schema revision.
    pub version: AgentRevisionNumber,
}

impl AgentSchemaRef {
    /// Creates a schema reference.
    #[must_use]
    pub const fn new(schema_id: AgentSchemaId, version: AgentRevisionNumber) -> Self {
        Self { schema_id, version }
    }
}

impl Display for AgentSchemaRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.schema_id, self.version)
    }
}

/// Monotonic assignment generation of one task
/// ([specification 9.3](../../../docs/plans/rakka-agent/spec.md)).
///
/// Every assignment decision advances it, and it fences the run it created: a
/// proposal or acceptance carrying a generation the task has passed is refused,
/// so a superseded run can neither schedule work nor complete the public task.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct AgentAssignmentGeneration(u64);

impl AgentAssignmentGeneration {
    /// The generation of a task that has never been assigned.
    pub const UNASSIGNED: Self = Self(0);

    /// Creates a generation.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Numeric value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The next generation.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl Display for AgentAssignmentGeneration {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.0, f)
    }
}

/// Monotonic sequence of one task history entry.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct AgentTaskHistorySequence(u64);

impl AgentTaskHistorySequence {
    /// The first sequence a task's history uses.
    pub const FIRST: Self = Self(1);

    /// Creates a sequence.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Numeric value.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The next sequence.
    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl Display for AgentTaskHistorySequence {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.0, f)
    }
}

/// Algorithm that produced an [`AgentContentDigest`].
///
/// The algorithm travels with the digest so it can be strengthened without
/// rewriting the records that already carry one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentDigestAlgorithm {
    /// FNV-1a over canonical JSON: a stable content fingerprint, and nothing
    /// more.
    Fnv1a128,
    /// SHA-256 over canonical JSON: a collision-resistant digest suitable for a
    /// security decision. This is the algorithm a digest-bound authorization
    /// grant binds ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)):
    /// only a second-preimage-resistant digest can decide whether an approval
    /// still binds the exact arguments a dispatch is about to send.
    Sha256,
}

impl AgentDigestAlgorithm {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Fnv1a128 => "fnv1a-128",
            Self::Sha256 => "sha2-256",
        }
    }

    /// Whether the algorithm is a cryptographic digest a security decision may
    /// rely on. FNV-1a is a fingerprint and must never gate authorization.
    #[must_use]
    pub const fn is_cryptographic(self) -> bool {
        match self {
            Self::Fnv1a128 => false,
            Self::Sha256 => true,
        }
    }
}

impl Display for AgentDigestAlgorithm {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// A stable fingerprint of bounded content.
///
/// It identifies *which* value a durable decision was made about — the proposal
/// a rejection refused, the input an assignment carried — so an operator reading
/// history can tell one proposal from another and detect a value that changed
/// under a stable identifier
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// The default [`AgentContentDigest::of_json`] fingerprint is deliberately
/// **not** a security boundary. The digest-bound authorization grants of
/// [specification 12.3](../../../docs/plans/rakka-agent/spec.md) need a
/// cryptographic digest, so [`AgentContentDigest::sha256_of_json`] produces a
/// [`AgentDigestAlgorithm::Sha256`] digest for exactly that use; the FNV
/// fingerprint must not be used to decide whether an approval still binds.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct AgentContentDigest {
    /// Algorithm that produced the value.
    pub algorithm: AgentDigestAlgorithm,
    /// Lowercase hexadecimal digest value.
    pub value: String,
}

impl AgentContentDigest {
    /// Whether the value is in its algorithm's own form: lowercase hexadecimal
    /// of the algorithm's exact width (32 digits for FNV-1a 128, 64 for
    /// SHA-256).
    ///
    /// This is the one rule the fan-in result table and
    /// `RecordWorkflowResult` share, so a digest either of them accepts is
    /// one the other can repeat.
    #[must_use]
    pub(crate) fn is_well_formed(&self) -> bool {
        let width = match self.algorithm {
            AgentDigestAlgorithm::Fnv1a128 => 32,
            AgentDigestAlgorithm::Sha256 => 64,
        };
        self.value.len() == width
            && self
                .value
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }

    /// Fingerprints a JSON value over its canonical encoding.
    ///
    /// Canonical means object keys in sorted order, so two structurally equal
    /// values always fingerprint alike regardless of how they were built or
    /// which binary serialized them.
    #[must_use]
    pub fn of_json(value: &Value) -> Self {
        let mut canonical = String::new();
        write_canonical_json(value, &mut canonical);
        Self::of_bytes(canonical.as_bytes())
    }

    /// Fingerprints raw bytes.
    #[must_use]
    pub fn of_bytes(bytes: &[u8]) -> Self {
        const OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
        const PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;

        let mut hash = OFFSET;
        for byte in bytes {
            hash ^= u128::from(*byte);
            hash = hash.wrapping_mul(PRIME);
        }
        Self {
            algorithm: AgentDigestAlgorithm::Fnv1a128,
            value: format!("{hash:032x}"),
        }
    }

    /// Computes the cryptographic [`AgentDigestAlgorithm::Sha256`] digest of a
    /// JSON value over its canonical encoding.
    ///
    /// This is the constructor a digest-bound authorization grant uses
    /// ([specification 12.3](../../../docs/plans/rakka-agent/spec.md)): the
    /// canonicalization matches [`Self::of_json`], so the same structural value
    /// always produces the same digest, and SHA-256 makes a changed argument
    /// computationally impossible to disguise under an unchanged digest.
    #[must_use]
    pub fn sha256_of_json(value: &Value) -> Self {
        let mut canonical = String::new();
        write_canonical_json(value, &mut canonical);
        Self::sha256_of_bytes(canonical.as_bytes())
    }

    /// Computes the cryptographic [`AgentDigestAlgorithm::Sha256`] digest of raw
    /// bytes.
    #[must_use]
    pub fn sha256_of_bytes(bytes: &[u8]) -> Self {
        Self {
            algorithm: AgentDigestAlgorithm::Sha256,
            value: sha256_hex(bytes),
        }
    }

    /// Computes the [`AgentDigestAlgorithm::Sha256`] digest of a segment
    /// sequence under the injective length-prefixed canonical encoding.
    ///
    /// This is the one encoding behind every derived durable identity — wake
    /// ids, delegation ids, workflow-invocation ids: each segment is written
    /// as `<decimal byte length>:<bytes>`, so no boundary can be forged by
    /// segment content. The format is a persisted compatibility surface (the
    /// golden vectors in `tests/wake_identity.rs` pin it); changing it
    /// requires a migration.
    #[must_use]
    pub fn sha256_of_segments<'a>(segments: impl IntoIterator<Item = &'a str>) -> Self {
        let mut canonical = Vec::new();
        for segment in segments {
            canonical.extend_from_slice(segment.len().to_string().as_bytes());
            canonical.push(b':');
            canonical.extend_from_slice(segment.as_bytes());
        }
        Self::sha256_of_bytes(&canonical)
    }
}

impl Display for AgentContentDigest {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.algorithm, self.value)
    }
}

/// Writes a JSON value in a canonical form: object keys sorted, no insignificant
/// whitespace.
///
/// `serde_json` already orders map keys, but only while its `preserve_order`
/// feature is off — a feature any crate in a build may turn on. The canonical
/// form is written explicitly so a durable fingerprint can never depend on which
/// features a binary happened to unify.
fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Object(map) => {
            let ordered: BTreeMap<&String, &Value> = map.iter().collect();
            out.push('{');
            for (index, (key, entry)) in ordered.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                write_canonical_json(entry, out);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

/// Computes the SHA-256 digest of `bytes` as a lowercase hexadecimal string.
///
/// SHA-256 is implemented inline in safe Rust — exactly as the FNV-1a
/// fingerprint above is — so a security-relevant digest depends on no external
/// crate and stays fully reviewable under this crate's `forbid(unsafe_code)`.
/// The algorithm is FIPS 180-4; the round constants and initial hash values are
/// the standard ones, and the unit tests pin the empty-string and `"abc"`
/// vectors.
#[must_use]
fn sha256_hex(bytes: &[u8]) -> String {
    // First 32 bits of the fractional parts of the square roots of the first
    // eight primes.
    let mut h: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];
    // First 32 bits of the fractional parts of the cube roots of the first
    // sixty-four primes.
    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];

    // Padding: 0x80, then zeros to 56 mod 64, then the 64-bit big-endian bit
    // length.
    let bit_len = (bytes.len() as u64).wrapping_mul(8);
    let mut message = bytes.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in message.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in w.iter_mut().enumerate().take(16) {
            let base = i * 4;
            *word = u32::from_be_bytes([
                chunk[base],
                chunk[base + 1],
                chunk[base + 2],
                chunk[base + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let mut a = h[0];
        let mut b = h[1];
        let mut c = h[2];
        let mut d = h[3];
        let mut e = h[4];
        let mut f = h[5];
        let mut g = h[6];
        let mut hh = h[7];

        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut hex = String::with_capacity(64);
    for word in h {
        hex.push_str(&format!("{word:08x}"));
    }
    hex
}

/// Bounded task content: an inline value, or a reference to one.
///
/// Attachments and results are immutable: an artifact reference carries its own
/// digest, media type, size, classification, and provenance, and content loading
/// happens through bounded adapters, never inside a task transition. A resolved
/// credential never appears in either variant
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskContent {
    /// A bounded inline value, at most [`AGENT_TASK_INLINE_CONTENT_MAX_BYTES`]
    /// serialized bytes.
    Inline(Value),
    /// An immutable reference to application-owned content.
    Artifact(Box<ArtifactRef>),
}

impl AgentTaskContent {
    /// Creates inline content, rejecting a value that exceeds the inline bound.
    pub fn inline(value: Value) -> AgentTaskResult<Self> {
        let content = Self::Inline(value);
        content.validate()?;
        Ok(content)
    }

    /// Creates content held behind an artifact reference.
    #[must_use]
    pub fn artifact(artifact: ArtifactRef) -> Self {
        Self::Artifact(Box::new(artifact))
    }

    /// The inline value, when the content is inline.
    #[must_use]
    pub const fn inline_value(&self) -> Option<&Value> {
        match self {
            Self::Inline(value) => Some(value),
            Self::Artifact(_) => None,
        }
    }

    /// The artifact reference, when the content is held behind one.
    #[must_use]
    pub fn artifact_ref(&self) -> Option<&ArtifactRef> {
        match self {
            Self::Inline(_) => None,
            Self::Artifact(artifact) => Some(artifact),
        }
    }

    /// Stable fingerprint of the content.
    ///
    /// Inline content is fingerprinted over its canonical encoding; artifact
    /// content is fingerprinted over its immutable reference, because the task
    /// never loads the bytes.
    #[must_use]
    pub fn digest(&self) -> AgentContentDigest {
        match self {
            Self::Inline(value) => AgentContentDigest::of_json(value),
            Self::Artifact(artifact) => {
                let identity = format!(
                    "{}|{}|{}",
                    artifact.artifact_id,
                    artifact.uri,
                    artifact.checksum.as_deref().unwrap_or_default()
                );
                AgentContentDigest::of_bytes(identity.as_bytes())
            }
        }
    }

    /// Serialized size of the content, in bytes.
    #[must_use]
    pub fn size_bytes(&self) -> usize {
        serde_json::to_vec(self)
            .map(|bytes| bytes.len())
            .unwrap_or(0)
    }

    /// Rejects inline content that exceeds the inline bound.
    pub fn validate(&self) -> AgentTaskResult<()> {
        let Self::Inline(value) = self else {
            return Ok(());
        };
        let bytes = serde_json::to_vec(value)
            .map_err(|error| AgentTaskError::Encoding {
                message: error.to_string(),
            })?
            .len();
        if bytes > AGENT_TASK_INLINE_CONTENT_MAX_BYTES {
            return Err(AgentTaskError::ContentTooLarge {
                bytes,
                maximum: AGENT_TASK_INLINE_CONTENT_MAX_BYTES,
            });
        }
        Ok(())
    }
}

/// One deterministic check a proposed result must pass
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// Every variant is a pure function of the proposed value. Nothing here can call
/// a model, load an artifact, or reach a service: a model-assisted or external
/// evaluator is a durable effect that returns evidence to the task, never I/O
/// inside the task's transition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskResultCheck {
    /// The value at the JSON pointer must be present and not null.
    Required {
        /// JSON pointer into the proposed result.
        pointer: String,
    },
    /// The value at the JSON pointer must be absent or null.
    Forbidden {
        /// JSON pointer into the proposed result.
        pointer: String,
    },
    /// The value at the JSON pointer must be a non-empty string.
    NonEmptyString {
        /// JSON pointer into the proposed result.
        pointer: String,
    },
    /// The value at the JSON pointer must be an integer within an inclusive
    /// range.
    IntegerRange {
        /// JSON pointer into the proposed result.
        pointer: String,
        /// Inclusive lower bound, when bounded.
        minimum: Option<i64>,
        /// Inclusive upper bound, when bounded.
        maximum: Option<i64>,
    },
    /// The string at the JSON pointer must be one of a bounded set.
    OneOf {
        /// JSON pointer into the proposed result.
        pointer: String,
        /// Permitted values.
        values: BTreeSet<String>,
    },
    /// The proposal must carry at least one evidence artifact.
    EvidenceRequired,
}

impl AgentTaskResultCheck {
    /// Rejects a check whose content cannot be bounded.
    ///
    /// A rule travels inside the definition, and the definition is part of the
    /// materialized record, so an unbounded pointer or value set would let a
    /// definition grow the record without limit.
    fn validate(&self) -> AgentTaskResult<()> {
        let pointer = match self {
            Self::Required { pointer }
            | Self::Forbidden { pointer }
            | Self::NonEmptyString { pointer }
            | Self::IntegerRange { pointer, .. }
            | Self::OneOf { pointer, .. } => Some(pointer),
            Self::EvidenceRequired => None,
        };
        if let Some(pointer) = pointer {
            if pointer.len() > AGENT_TASK_RULE_POINTER_MAX_LENGTH {
                return Err(AgentTaskError::InvalidDefinition {
                    detail: format!(
                        "a result rule's JSON pointer is {} bytes, which exceeds the \
                         {AGENT_TASK_RULE_POINTER_MAX_LENGTH} byte limit",
                        pointer.len()
                    ),
                });
            }
        }
        if let Self::OneOf { values, .. } = self {
            if values.len() > AGENT_TASK_RULE_ONE_OF_MAX_VALUES {
                return Err(AgentTaskError::InvalidDefinition {
                    detail: format!(
                        "a one-of result rule may permit at most \
                         {AGENT_TASK_RULE_ONE_OF_MAX_VALUES} values"
                    ),
                });
            }
            if let Some(value) = values
                .iter()
                .find(|value| value.len() > AGENT_TASK_RULE_VALUE_MAX_LENGTH)
            {
                return Err(AgentTaskError::InvalidDefinition {
                    detail: format!(
                        "a permitted one-of value is {} bytes, which exceeds the \
                         {AGENT_TASK_RULE_VALUE_MAX_LENGTH} byte limit",
                        value.len()
                    ),
                });
            }
        }
        Ok(())
    }

    /// Stable kebab-case label of the check, used as the rejection reason code.
    #[must_use]
    pub const fn as_label(&self) -> &'static str {
        match self {
            Self::Required { .. } => "required-field-missing",
            Self::Forbidden { .. } => "forbidden-field-present",
            Self::NonEmptyString { .. } => "empty-string-field",
            Self::IntegerRange { .. } => "integer-out-of-range",
            Self::OneOf { .. } => "value-not-permitted",
            Self::EvidenceRequired => "evidence-missing",
        }
    }
}

/// One versioned, deterministic result rule.
///
/// The rule's identity and version are persisted on every rejection, so a
/// rejection can always be traced to the exact rule revision that produced it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskResultRule {
    /// Stable rule identity.
    pub rule_id: AgentTaskRuleId,
    /// Monotonic rule revision.
    pub version: AgentRevisionNumber,
    /// The deterministic check.
    pub check: AgentTaskResultCheck,
}

impl AgentTaskResultRule {
    /// Creates a result rule at its initial revision.
    #[must_use]
    pub const fn new(rule_id: AgentTaskRuleId, check: AgentTaskResultCheck) -> Self {
        Self {
            rule_id,
            version: AgentRevisionNumber::INITIAL,
            check,
        }
    }

    /// Sets the rule revision.
    #[must_use]
    pub const fn with_version(mut self, version: AgentRevisionNumber) -> Self {
        self.version = version;
        self
    }

    /// Evaluates the rule against a proposed result.
    ///
    /// Artifact-backed content carries no inspectable value, so a rule that
    /// needs one fails closed: the task cannot claim a result satisfied a rule
    /// it was never able to evaluate.
    fn evaluate(&self, content: &AgentTaskContent, evidence: &[ArtifactRef]) -> Option<String> {
        if matches!(self.check, AgentTaskResultCheck::EvidenceRequired) {
            return evidence
                .is_empty()
                .then(|| "the proposal carries no evidence artifact".to_string());
        }

        let Some(value) = content.inline_value() else {
            return Some(
                "the rule needs an inspectable result, and the proposal is held behind an artifact \
                 reference"
                    .to_string(),
            );
        };

        match &self.check {
            AgentTaskResultCheck::EvidenceRequired => None,
            AgentTaskResultCheck::Required { pointer } => match value.pointer(pointer) {
                None | Some(Value::Null) => Some(format!("{pointer} is required")),
                Some(_) => None,
            },
            AgentTaskResultCheck::Forbidden { pointer } => match value.pointer(pointer) {
                None | Some(Value::Null) => None,
                Some(_) => Some(format!("{pointer} is forbidden")),
            },
            AgentTaskResultCheck::NonEmptyString { pointer } => match value.pointer(pointer) {
                Some(Value::String(text)) if !text.trim().is_empty() => None,
                _ => Some(format!("{pointer} must be a non-empty string")),
            },
            AgentTaskResultCheck::IntegerRange {
                pointer,
                minimum,
                maximum,
            } => match value.pointer(pointer).and_then(Value::as_i64) {
                None => Some(format!("{pointer} must be an integer")),
                Some(number) => {
                    if minimum.is_some_and(|minimum| number < minimum) {
                        Some(format!(
                            "{pointer} is {number}, below the minimum {}",
                            minimum.unwrap_or_default()
                        ))
                    } else if maximum.is_some_and(|maximum| number > maximum) {
                        Some(format!(
                            "{pointer} is {number}, above the maximum {}",
                            maximum.unwrap_or_default()
                        ))
                    } else {
                        None
                    }
                }
            },
            AgentTaskResultCheck::OneOf { pointer, values } => {
                match value.pointer(pointer).and_then(Value::as_str) {
                    Some(text) if values.contains(text) => None,
                    _ => Some(format!("{pointer} is not one of the permitted values")),
                }
            }
        }
    }
}

/// What happens to a task when one of its dependencies does not complete
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentDependencyFailurePolicy {
    /// The default: a failed or cancelled dependency cancels its dependents.
    #[default]
    CancelDependents,
    /// The dependent proceeds, and the dependency's outcome becomes evidence
    /// its run must account for. It must be chosen explicitly.
    ContinueWithEvidence,
}

impl AgentDependencyFailurePolicy {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::CancelDependents => "cancel-dependents",
            Self::ContinueWithEvidence => "continue-with-evidence",
        }
    }
}

impl Display for AgentDependencyFailurePolicy {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// Who may complete a task
/// ([specification 9.1](../../../docs/plans/rakka-agent/spec.md)).
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskOwnership {
    /// An agent run, created by the task's assignment decision.
    #[default]
    Agent,
    /// An authenticated human or service, through the same typed validation
    /// path. The task is deliberately never assigned to an agent
    /// ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)); it
    /// waits `WaitingForInput` for an authenticated
    /// [`AgentHumanResultSubmission`].
    ///
    /// A human-owned task is a work product with a typed result, never a
    /// substitute for an effect-bound checkpoint: a decision that approves,
    /// authorizes, or reconciles a *specific effect* must ride
    /// [`crate::checkpoints::AgentCheckpoint`], bound to the exact effect
    /// intent — a human task's result binds to nothing it could gate.
    Human,
}

impl AgentTaskOwnership {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Human => "human",
        }
    }
}

impl Display for AgentTaskOwnership {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// The bounds a task definition places on its own durable state
/// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)).
///
/// Each field may only tighten the crate-level maximum it corresponds to; a
/// definition cannot raise a bound that keeps durable state finite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskLimits {
    /// How many result rejections the task tolerates before it fails.
    pub max_result_rejections: u32,
    /// How many assignment generations the task may consume, counting the
    /// first: a run that refuses its assignment costs one.
    pub max_assignments: u32,
    /// How many dependencies the task may declare.
    pub max_dependencies: usize,
    /// How many handoffs the task may record over its lifetime
    /// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md):
    /// handoffs/reassignments are bounded; this is also what bounds an
    /// A→B→A oscillation deterministically). Definitions persisted before
    /// this field load with the default bound.
    #[serde(default = "default_max_handoffs")]
    pub max_handoffs: u32,
    /// How many team board claims the task may record over its lifetime
    /// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)): the
    /// deterministic bound on claim/refuse cycles, the handoff bound's
    /// precedent. Definitions persisted before this field load with the
    /// default bound.
    #[serde(default = "default_max_team_claims")]
    pub max_team_claims: u32,
    /// How long, in milliseconds, a board-governed task may wait unclaimed
    /// and unassigned before the settle pass expires it
    /// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)): the
    /// bounded replacement for the assignee fail-fast a team creation
    /// forgoes — a team id that never produces a claim surfaces as a
    /// cancelled task instead of parking silently, escrow locked, forever.
    /// `None` waits unbounded, explicitly. Definitions persisted before this
    /// field load with the default horizon.
    #[serde(default = "default_max_unclaimed_millis")]
    pub max_unclaimed_millis: Option<u64>,
    /// How many times the task may start another run after one fails (issue
    /// #254). Zero, the default, ends the task when its run fails. It is
    /// both the opt-in and the limit, and it is written only when it is not
    /// zero, so a definition that does not opt in keeps the bytes it had.
    /// Definitions persisted before this field load with zero.
    ///
    /// Only a run that failed on a call, and whose work may be done again with
    /// nobody asked, is replaced ([`AgentRunEndReport::repeatable`] says when).
    /// Each retry spends an assignment, so the limit must be lower than
    /// [`Self::max_assignments`].
    ///
    /// A host that sends memory promotions or claim appends to runs that have
    /// ended needs care here. One that reaches the run before it has answered
    /// its task counts as the run's work, so the run is not replaced. One that
    /// comes later stops nothing: the old run and the one that replaces it can
    /// then both record the same thing.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub max_run_retries: u32,
}

/// The default handoff bound of [`AgentTaskLimits`].
const fn default_max_handoffs() -> u32 {
    4
}

/// The default team-claim bound of [`AgentTaskLimits`].
const fn default_max_team_claims() -> u32 {
    4
}

/// The default unclaimed-wait horizon of [`AgentTaskLimits`].
const fn default_max_unclaimed_millis() -> Option<u64> {
    Some(AGENT_TASK_DEFAULT_MAX_UNCLAIMED_MILLIS)
}

impl AgentTaskLimits {
    /// The default bounds: three rejections, three assignments, four
    /// handoffs, and the crate-level dependency maximum.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_result_rejections: 3,
            max_assignments: 3,
            max_dependencies: AGENT_TASK_MAX_DEPENDENCIES,
            max_handoffs: default_max_handoffs(),
            max_team_claims: default_max_team_claims(),
            max_unclaimed_millis: default_max_unclaimed_millis(),
            max_run_retries: 0,
        }
    }

    /// Sets how many result rejections the task tolerates.
    #[must_use]
    pub const fn with_max_result_rejections(mut self, maximum: u32) -> Self {
        self.max_result_rejections = maximum;
        self
    }

    /// Sets how many assignment generations the task may consume.
    #[must_use]
    pub const fn with_max_assignments(mut self, maximum: u32) -> Self {
        self.max_assignments = maximum;
        self
    }

    /// Sets how many dependencies the task may declare.
    #[must_use]
    pub const fn with_max_dependencies(mut self, maximum: usize) -> Self {
        self.max_dependencies = maximum;
        self
    }

    /// Sets how many handoffs the task may record over its lifetime.
    #[must_use]
    pub const fn with_max_handoffs(mut self, maximum: u32) -> Self {
        self.max_handoffs = maximum;
        self
    }

    /// Sets how long the task may wait unclaimed on a team board, `None` for
    /// an explicitly unbounded wait.
    #[must_use]
    pub const fn with_max_unclaimed_millis(mut self, horizon: Option<u64>) -> Self {
        self.max_unclaimed_millis = horizon;
        self
    }

    /// Sets how many times the task may start another run after one fails
    /// ([`Self::max_run_retries`]). It must be lower than
    /// [`Self::max_assignments`].
    #[must_use]
    pub const fn with_max_run_retries(mut self, maximum: u32) -> Self {
        self.max_run_retries = maximum;
        self
    }

    fn validate(&self) -> AgentTaskResult<()> {
        if self.max_result_rejections == 0 {
            return Err(AgentTaskError::InvalidDefinition {
                detail: "a task must tolerate at least one result rejection".to_string(),
            });
        }
        if self.max_result_rejections as usize > AGENT_TASK_REJECTED_SUBMISSION_ECHO_CAPACITY {
            // The echo ring is what keeps a replayed rejection from spending
            // the budget a second time, and it remembers a bounded number of
            // submissions. A budget larger than the ring would let a replay
            // evicted from it re-spend — so the budget is refused where it is
            // declared, rather than the guard silently covering only part of
            // what it claims to.
            return Err(AgentTaskError::InvalidDefinition {
                detail: format!(
                    "a task may tolerate at most {AGENT_TASK_REJECTED_SUBMISSION_ECHO_CAPACITY} \
                     result rejections: that is how many rejected submissions the echo ring \
                     remembers, and a budget past it could be spent twice by one replay"
                ),
            });
        }
        if self.max_assignments == 0 {
            return Err(AgentTaskError::InvalidDefinition {
                detail: "a task must permit at least one assignment".to_string(),
            });
        }
        if self.max_run_retries >= self.max_assignments {
            // A retry is another assignment, and the first assignment is not
            // a retry, so the last retries could never be used (issue #254).
            return Err(AgentTaskError::InvalidDefinition {
                detail: "a task's run retries must be fewer than its assignments".to_string(),
            });
        }
        if self.max_dependencies > AGENT_TASK_MAX_DEPENDENCIES {
            return Err(AgentTaskError::InvalidDefinition {
                detail: format!(
                    "a task may not raise the dependency bound above {AGENT_TASK_MAX_DEPENDENCIES}"
                ),
            });
        }
        if self.max_unclaimed_millis == Some(0) {
            return Err(AgentTaskError::InvalidDefinition {
                detail: "a task's unclaimed horizon must be positive when set".to_string(),
            });
        }
        Ok(())
    }
}

impl Default for AgentTaskLimits {
    fn default() -> Self {
        Self::new()
    }
}

/// One versioned typed task definition
/// ([specification 9.1](../../../docs/plans/rakka-agent/spec.md)).
///
/// The record is deliberately not generic: durable state and the A2A projection
/// carry stable versioned schema references and bounded serialized values, never
/// a Rust type. [`TypedTask`] is where generics live, as compile-time ergonomics
/// over this same record.
///
/// The fields are public so a definition can be assembled directly, so
/// construction alone cannot guarantee the bounded invariants.
/// [`AgentTaskDefinition::validate`] therefore runs inside
/// [`AgentTaskDefinition::new`], on deserialization — an out-of-bounds definition
/// can neither cross the wire nor load from a durable record — and again at the
/// entity's creation path before anything is persisted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AgentTaskDefinition {
    schema_version: StateSchemaVersion,
    /// Stable definition identity.
    pub definition_id: AgentTaskDefinitionId,
    /// Monotonic definition revision. A result proposed under a different
    /// revision fails closed.
    pub version: AgentRevisionNumber,
    /// Bounded, outcome-oriented description.
    pub description: String,
    /// Schema the task input is expressed in.
    pub input_schema: AgentSchemaRef,
    /// Schema a proposed result must be expressed in.
    pub result_schema: AgentSchemaRef,
    /// The deterministic rules every proposed result must pass.
    pub result_rules: Vec<AgentTaskResultRule>,
    /// Bounds on the task's own durable state.
    pub limits: AgentTaskLimits,
    /// Per-task budget ceilings, which a run allocation may only narrow.
    ///
    /// This is the escrow the task holds: every run it assigns is debited from
    /// it, and a run's settlement and return are credited back to it
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    pub budgets: AgentBudgetCeilings,
    /// What each run is escrowed when the task assigns it, or `None` to escrow
    /// everything the task can still afford.
    ///
    /// Declaring a portion is what makes a top-up meaningful: a task that hands
    /// its whole escrow to one run has nothing left to grant when that run
    /// exhausts, so the run can only stop. Reserving the rest lets the task
    /// answer a top-up request under the same ceilings, which is exactly the
    /// parent-local allocation decision
    /// [specification 9.7](../../../docs/plans/rakka-agent/spec.md) describes.
    pub run_allocation: Option<AgentBudgetAllocation>,
    /// The definition's own delegation ceilings, which every delegation
    /// authority a task of this definition receives is min-narrowed to
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md): parent
    /// *and definition* ceilings enforce at allocation and admission time).
    ///
    /// This is the one cap a forged or inflated provenance cannot escape: a
    /// peer minting a "root child" under this definition still delegates only
    /// what the definition permits. `None` bounds nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegation: Option<AgentGoalDelegationBudget>,
    /// What happens to this task when a dependency does not complete.
    pub dependency_policy: AgentDependencyFailurePolicy,
    /// Who may complete the task.
    pub ownership: AgentTaskOwnership,
    /// The operating behavior the task's runs execute under
    /// ([specification 7.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// It is a property of the work, not of the agent: the same agent may serve
    /// an interactive task with a human in the loop and an unattended one that
    /// must be admitted first. The agent's envelope declares which classes it
    /// may be given, and its admission decision declares which it may currently
    /// run.
    pub operation_class: AgentOperationClass,
    /// Skills an assignee agent must declare. An empty set requires none.
    pub required_skills: BTreeSet<AgentCapabilityId>,
    /// Application-owned retention, audit, guardrail, and escalation policies.
    pub policies: AgentPolicyRefs,
}

impl AgentTaskDefinition {
    /// Creates a task definition at its initial revision, rejecting one that
    /// cannot be bounded.
    pub fn new(
        definition_id: AgentTaskDefinitionId,
        description: impl Into<String>,
        input_schema: AgentSchemaRef,
        result_schema: AgentSchemaRef,
    ) -> AgentTaskResult<Self> {
        let definition = Self {
            schema_version: CURRENT_AGENT_TASK_DEFINITION_SCHEMA_VERSION,
            definition_id,
            version: AgentRevisionNumber::INITIAL,
            description: description.into(),
            input_schema,
            result_schema,
            result_rules: Vec::new(),
            limits: AgentTaskLimits::new(),
            budgets: AgentBudgetCeilings::unbounded(),
            run_allocation: None,
            delegation: None,
            dependency_policy: AgentDependencyFailurePolicy::default(),
            ownership: AgentTaskOwnership::default(),
            // Attended is the safe default: an unattended class is the one that
            // must be admitted, so defaulting to it would make the fail-closed
            // check something a caller opts *out* of.
            operation_class: AgentOperationClass::Interactive,
            required_skills: BTreeSet::new(),
            policies: AgentPolicyRefs::default(),
        };
        definition.validate()?;
        Ok(definition)
    }

    /// Adds a deterministic result rule.
    #[must_use]
    pub fn with_result_rule(mut self, rule: AgentTaskResultRule) -> Self {
        self.result_rules.push(rule);
        self
    }

    /// Sets the task's durable-state bounds.
    #[must_use]
    pub const fn with_limits(mut self, limits: AgentTaskLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Sets the per-task budget ceilings.
    #[must_use]
    pub const fn with_budgets(mut self, budgets: AgentBudgetCeilings) -> Self {
        self.budgets = budgets;
        self
    }

    /// Sets what each run is escrowed when the task assigns it.
    #[must_use]
    pub const fn with_run_allocation(mut self, allocation: AgentBudgetAllocation) -> Self {
        self.run_allocation = Some(allocation);
        self
    }

    /// Sets the definition's own delegation ceilings.
    #[must_use]
    pub const fn with_delegation(mut self, delegation: AgentGoalDelegationBudget) -> Self {
        self.delegation = Some(delegation);
        self
    }

    /// What one run should be escrowed, before the task's own headroom narrows
    /// it.
    ///
    /// An undeclared per-run allocation asks for everything: the task then
    /// escrows whatever it can still afford, which is the right default for the
    /// one-run-at-a-time task of this phase and wastes nothing.
    #[must_use]
    pub fn run_allocation_request(&self) -> AgentBudgetAllocation {
        self.run_allocation
            .unwrap_or_else(AgentBudgetAllocation::unbounded)
    }

    /// Sets the failed-dependency policy.
    #[must_use]
    pub const fn with_dependency_policy(mut self, policy: AgentDependencyFailurePolicy) -> Self {
        self.dependency_policy = policy;
        self
    }

    /// Sets who may complete the task.
    #[must_use]
    pub const fn with_ownership(mut self, ownership: AgentTaskOwnership) -> Self {
        self.ownership = ownership;
        self
    }

    /// Sets the operating behavior the task's runs execute under.
    #[must_use]
    pub const fn with_operation_class(mut self, class: AgentOperationClass) -> Self {
        self.operation_class = class;
        self
    }

    /// Sets the definition revision.
    #[must_use]
    pub const fn with_version(mut self, version: AgentRevisionNumber) -> Self {
        self.version = version;
        self
    }

    /// Requires an assignee agent to declare one skill.
    #[must_use]
    pub fn with_required_skill(mut self, skill: AgentCapabilityId) -> Self {
        self.required_skills.insert(skill);
        self
    }

    /// Rejects a definition that cannot be bounded.
    pub fn validate(&self) -> AgentTaskResult<()> {
        if self.description.is_empty() {
            return Err(AgentTaskError::InvalidDefinition {
                detail: "a task definition must carry an outcome-oriented description".to_string(),
            });
        }
        if self.description.len() > AGENT_TASK_DESCRIPTION_MAX_LENGTH {
            return Err(AgentTaskError::InvalidDefinition {
                detail: format!(
                    "the description is {} bytes, which exceeds the {AGENT_TASK_DESCRIPTION_MAX_LENGTH} byte limit",
                    self.description.len()
                ),
            });
        }
        if self.result_rules.len() > AGENT_TASK_MAX_RESULT_RULES {
            return Err(AgentTaskError::InvalidDefinition {
                detail: format!(
                    "a task definition may declare at most {AGENT_TASK_MAX_RESULT_RULES} result rules"
                ),
            });
        }
        for rule in &self.result_rules {
            rule.check.validate()?;
        }
        if !self.is_agent_owned()
            && self
                .result_rules
                .iter()
                .any(|rule| matches!(rule.check, AgentTaskResultCheck::EvidenceRequired))
        {
            // A rule no submission can satisfy is worse than no rule: every
            // attempt is a *committed* rejection, so the task walks its
            // budget down to `ResultRejectionsExhausted` and takes its
            // dependents with it. The human submission door carries no
            // evidence — the A2A binding's evidence field is advisory and the
            // surface accepts no artifacts until the artifact strategy lands
            // — so the contradiction is refused where it is declared, at
            // definition time, rather than discovered when someone's approval
            // is silently spent. Lift this when evidence can travel to a
            // human.
            return Err(AgentTaskError::InvalidDefinition {
                detail: "a human-owned task may not require evidence: no submission surface \
                         carries evidence artifacts yet, so the rule could never be satisfied \
                         and every attempt would spend the rejection budget"
                    .to_string(),
            });
        }
        self.limits.validate()
    }

    /// Whether the task is completed by an agent run rather than a human.
    #[must_use]
    pub const fn is_agent_owned(&self) -> bool {
        matches!(self.ownership, AgentTaskOwnership::Agent)
    }

    /// Validates a claimed result against the definition's schema reference,
    /// revision, and every deterministic rule, returning the first rule that
    /// refused it.
    ///
    /// It is a pure function: the same claim always produces the same
    /// decision, on any node, after any restart — which is what lets a run's
    /// proposal and a human's submission share it verbatim
    /// ([specification 8.12](../../../docs/plans/rakka-agent/spec.md): the
    /// same typed validation path).
    fn validate_result(&self, claim: &AgentResultClaim<'_>) -> Result<(), AgentTaskRejectionCause> {
        if claim.definition_id != &self.definition_id || claim.definition_version != self.version {
            return Err(AgentTaskRejectionCause::definition_mismatch(format!(
                "the result was proposed under task definition {}@{} but the task runs {}@{}",
                claim.definition_id, claim.definition_version, self.definition_id, self.version
            )));
        }
        if claim.result_schema != &self.result_schema {
            return Err(AgentTaskRejectionCause::schema_mismatch(format!(
                "the result was proposed under schema {} but the task requires {}",
                claim.result_schema, self.result_schema
            )));
        }
        if let Err(error) = claim.content.validate() {
            return Err(AgentTaskRejectionCause::malformed(error.to_string()));
        }
        if claim.evidence.len() > AGENT_TASK_MAX_EVIDENCE_ARTIFACTS {
            return Err(AgentTaskRejectionCause::malformed(format!(
                "a proposal may carry at most {AGENT_TASK_MAX_EVIDENCE_ARTIFACTS} evidence artifacts"
            )));
        }

        for rule in &self.result_rules {
            if let Some(detail) = rule.evaluate(claim.content, claim.evidence) {
                return Err(AgentTaskRejectionCause::rule(rule, detail));
            }
        }
        Ok(())
    }
}

/// The origin-neutral borrow of one claimed result, shared by the run's
/// proposal and the human's submission so both travel the identical
/// deterministic validation.
struct AgentResultClaim<'a> {
    definition_id: &'a AgentTaskDefinitionId,
    definition_version: AgentRevisionNumber,
    result_schema: &'a AgentSchemaRef,
    content: &'a AgentTaskContent,
    evidence: &'a [ArtifactRef],
}

impl<'a> AgentResultClaim<'a> {
    fn from_proposal(proposal: &'a AgentTaskResultProposal) -> Self {
        Self {
            definition_id: &proposal.definition_id,
            definition_version: proposal.definition_version,
            result_schema: &proposal.result_schema,
            content: &proposal.content,
            evidence: &proposal.evidence,
        }
    }

    fn from_submission(submission: &'a AgentHumanResultSubmission) -> Self {
        Self {
            definition_id: &submission.definition_id,
            definition_version: submission.definition_version,
            result_schema: &submission.result_schema,
            content: &submission.content,
            evidence: &submission.evidence,
        }
    }
}

impl<'de> Deserialize<'de> for AgentTaskDefinition {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Wire {
            schema_version: StateSchemaVersion,
            definition_id: AgentTaskDefinitionId,
            version: AgentRevisionNumber,
            description: String,
            input_schema: AgentSchemaRef,
            result_schema: AgentSchemaRef,
            result_rules: Vec<AgentTaskResultRule>,
            limits: AgentTaskLimits,
            budgets: AgentBudgetCeilings,
            run_allocation: Option<AgentBudgetAllocation>,
            #[serde(default)]
            delegation: Option<AgentGoalDelegationBudget>,
            dependency_policy: AgentDependencyFailurePolicy,
            ownership: AgentTaskOwnership,
            operation_class: AgentOperationClass,
            required_skills: BTreeSet<AgentCapabilityId>,
            policies: AgentPolicyRefs,
        }

        let wire = Wire::deserialize(deserializer)?;
        let definition = Self {
            schema_version: wire.schema_version,
            definition_id: wire.definition_id,
            version: wire.version,
            description: wire.description,
            input_schema: wire.input_schema,
            result_schema: wire.result_schema,
            result_rules: wire.result_rules,
            limits: wire.limits,
            budgets: wire.budgets,
            run_allocation: wire.run_allocation,
            delegation: wire.delegation,
            dependency_policy: wire.dependency_policy,
            ownership: wire.ownership,
            operation_class: wire.operation_class,
            required_skills: wire.required_skills,
            policies: wire.policies,
        };
        definition.validate().map_err(serde::de::Error::custom)?;
        Ok(definition)
    }
}

impl VersionedAgentRecord for AgentTaskDefinition {
    const RECORD_KIND: AgentRecordKind = AgentRecordKind::TaskDefinition;

    fn schema_version(&self) -> StateSchemaVersion {
        self.schema_version
    }
}

/// A task definition bound to the Rust types of its input and result.
///
/// This is the whole of the "generics as compile-time ergonomics" clause of
/// [specification 9.1](../../../docs/plans/rakka-agent/spec.md): the handle
/// encodes and decodes application types against the definition's schema
/// references, and everything it produces is the same bounded, versioned,
/// non-generic record the durable state already holds. A result decoded under a
/// mismatched definition or schema revision fails closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedTask<I, R> {
    definition: AgentTaskDefinition,
    marker: std::marker::PhantomData<fn(I) -> R>,
}

impl<I, R> TypedTask<I, R>
where
    I: Serialize,
    R: Serialize + serde::de::DeserializeOwned,
{
    /// Binds Rust input and result types to a task definition.
    #[must_use]
    pub const fn new(definition: AgentTaskDefinition) -> Self {
        Self {
            definition,
            marker: std::marker::PhantomData,
        }
    }

    /// The bounded, versioned definition this handle wraps.
    #[must_use]
    pub const fn definition(&self) -> &AgentTaskDefinition {
        &self.definition
    }

    /// Encodes a typed input as bounded task content.
    pub fn input(&self, input: &I) -> AgentTaskResult<AgentTaskContent> {
        let value = serde_json::to_value(input).map_err(|error| AgentTaskError::Encoding {
            message: error.to_string(),
        })?;
        AgentTaskContent::inline(value)
    }

    /// Encodes a typed result as bounded task content.
    pub fn result(&self, result: &R) -> AgentTaskResult<AgentTaskContent> {
        let value = serde_json::to_value(result).map_err(|error| AgentTaskError::Encoding {
            message: error.to_string(),
        })?;
        AgentTaskContent::inline(value)
    }

    /// Decodes the task's accepted result, failing closed when it was accepted
    /// under a different definition or schema revision than this handle's.
    pub fn decode_accepted(&self, accepted: &AgentAcceptedResult) -> AgentTaskResult<R> {
        if accepted.definition_id != self.definition.definition_id
            || accepted.definition_version != self.definition.version
        {
            return Err(AgentTaskError::DefinitionMismatch {
                expected: format!(
                    "{}@{}",
                    self.definition.definition_id, self.definition.version
                ),
                actual: format!("{}@{}", accepted.definition_id, accepted.definition_version),
            });
        }
        if accepted.result_schema != self.definition.result_schema {
            return Err(AgentTaskError::SchemaMismatch {
                expected: self.definition.result_schema.to_string(),
                actual: accepted.result_schema.to_string(),
            });
        }
        let Some(value) = accepted.content.inline_value() else {
            return Err(AgentTaskError::ResultBehindArtifact);
        };
        serde_json::from_value(value.clone()).map_err(|error| AgentTaskError::Decoding {
            message: error.to_string(),
        })
    }
}

/// Public lifecycle of one typed task
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// The status is independent of whether any actor or run is resident: a task may
/// be `Blocked`, `Assigned`, or `WaitingForInput` with no live execution
/// resource anywhere in the cluster
/// ([specification 6.11](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskStatus {
    /// Created, eligible, and not yet assigned.
    Created,
    /// Waiting on a dependency.
    Blocked,
    /// Assigned to an agent; its run has not yet durably accepted.
    Assigned,
    /// The assigned run has durably accepted and owns the work.
    InProgress,
    /// Deliberately unassigned to an agent, waiting for an authenticated human
    /// or service ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
    WaitingForInput,
    /// Terminal: a proposed result passed every deterministic rule.
    Completed,
    /// Terminal: the task cannot produce an accepted result.
    Failed,
    /// Terminal: the task was cancelled.
    Cancelled,
}

impl AgentTaskStatus {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Blocked => "blocked",
            Self::Assigned => "assigned",
            Self::InProgress => "in-progress",
            Self::WaitingForInput => "waiting-for-input",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether the status is terminal.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    /// Whether the task is waiting to be assigned to an agent.
    #[must_use]
    pub const fn is_assignable(self) -> bool {
        matches!(self, Self::Created)
    }
}

impl Display for AgentTaskStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// Why a task reached a terminal status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskTerminalReason {
    /// A proposed result passed every deterministic rule.
    ResultAccepted,
    /// Every tolerated result rejection was consumed without an accepted result.
    ResultRejectionsExhausted {
        /// How many rejections the task recorded.
        rejections: u32,
    },
    /// Every tolerated assignment generation was consumed.
    AssignmentsExhausted {
        /// How many assignment generations the task consumed.
        assignments: u32,
    },
    /// A dependency did not complete, and the task's policy cancels dependents.
    DependencyNotSatisfied {
        /// The dependency that did not complete.
        dependency: AgentTaskId,
        /// Its outcome.
        outcome: AgentTaskDependencyOutcome,
    },
    /// The task was cancelled, by an authorized command or by the task itself:
    /// its agent was terminated, say, or its run was cancelled without it
    /// ([`AGENT_RUN_CANCELLED_REASON`]).
    CancellationRequested {
        /// Bounded, stable reason.
        reason: String,
    },
    /// The goal this task coordinates exhausted its budget under a
    /// `Terminate` exhaustion policy
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    GoalBudgetExhausted {
        /// The ceiling that was reached.
        exhaustion: AgentBudgetExhaustion,
    },
    /// The goal this task coordinates tripped a stagnation threshold under a
    /// `Terminate` stagnation action
    /// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
    GoalStagnant {
        /// The condition that tripped.
        trigger: crate::evaluation::AgentStagnationTrigger,
        /// The streak length at the trip.
        epochs: u32,
    },
    /// The task's run ended without a result and was not cancelled, and the
    /// task did not start another (issue #254).
    ///
    /// A build from before this variant cannot decode it, so a task holding it
    /// is stored at schema version 2.
    RunFailed {
        /// The agent whose run failed.
        agent: AgentId,
        /// The run that failed last.
        run: AgentRunId,
        /// Bounded, stable code of how the run ended. It is
        /// [`AGENT_RUN_END_UNREPORTED_CODE`] when the run's answer did not
        /// say, and the refusal's own code when the run refused the ask.
        code: String,
        /// The bounded cause the run recorded, when it recorded one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<String>,
        /// Which decision failed the run, when the run kept one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<crate::failure::AgentFailureReason>,
    },
}

impl AgentTaskTerminalReason {
    /// Stable machine-readable code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::ResultAccepted => "result-accepted",
            Self::ResultRejectionsExhausted { .. } => "result-rejections-exhausted",
            Self::AssignmentsExhausted { .. } => "assignments-exhausted",
            Self::DependencyNotSatisfied { .. } => "dependency-not-satisfied",
            Self::CancellationRequested { .. } => "cancellation-requested",
            Self::GoalBudgetExhausted { .. } => "goal-budget-exhausted",
            Self::GoalStagnant { .. } => "goal-stagnant",
            Self::RunFailed { .. } => "run-failed",
        }
    }

    /// The task status this reason terminates the task in.
    ///
    /// A dependency that did not complete *cancels* its dependents rather than
    /// failing them: the dependent never got to try
    /// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
    #[must_use]
    pub const fn status(&self) -> AgentTaskStatus {
        match self {
            Self::ResultAccepted => AgentTaskStatus::Completed,
            Self::ResultRejectionsExhausted { .. }
            | Self::AssignmentsExhausted { .. }
            | Self::GoalBudgetExhausted { .. }
            | Self::GoalStagnant { .. }
            | Self::RunFailed { .. } => AgentTaskStatus::Failed,
            Self::DependencyNotSatisfied { .. } | Self::CancellationRequested { .. } => {
                AgentTaskStatus::Cancelled
            }
        }
    }
}

/// How one dependency resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskDependencyOutcome {
    /// The dependency produced an accepted result.
    Completed,
    /// The dependency failed.
    Failed,
    /// The dependency was cancelled.
    Cancelled,
}

impl AgentTaskDependencyOutcome {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether the outcome satisfies a dependency rule.
    #[must_use]
    pub const fn is_satisfied(self) -> bool {
        matches!(self, Self::Completed)
    }

    /// The outcome a terminal task status reports to its dependents, `None`
    /// for a nonterminal status.
    ///
    /// Mapping from *status* — not from the terminal reason — keeps
    /// transitive propagation exact: a mid-chain dependent cancelled by its
    /// own policy reports `Cancelled` onward, and each downstream edge
    /// applies its own declared [`AgentDependencyFailurePolicy`].
    #[must_use]
    pub const fn from_terminal_status(status: AgentTaskStatus) -> Option<Self> {
        match status {
            AgentTaskStatus::Completed => Some(Self::Completed),
            AgentTaskStatus::Failed => Some(Self::Failed),
            AgentTaskStatus::Cancelled => Some(Self::Cancelled),
            _ => None,
        }
    }
}

impl Display for AgentTaskDependencyOutcome {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// A declared dependency of one task on another.
///
/// The declared ancestors are what keep the graph acyclic without a global read:
/// a task refuses a dependency whose ancestry already contains the task itself.
/// The chain is bounded by [`AGENT_TASK_MAX_DEPENDENCY_DEPTH`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskDependencyDeclaration {
    /// The task that must resolve first.
    pub dependency: AgentTaskId,
    /// The dependency's own declared ancestry, nearest first.
    pub ancestors: Vec<AgentTaskId>,
    /// What happens to the dependent when this dependency does not complete.
    pub policy: AgentDependencyFailurePolicy,
}

impl AgentTaskDependencyDeclaration {
    /// Declares a dependency under the default failed-dependency policy.
    #[must_use]
    pub fn new(dependency: AgentTaskId) -> Self {
        Self {
            dependency,
            ancestors: Vec::new(),
            policy: AgentDependencyFailurePolicy::default(),
        }
    }

    /// Records the dependency's declared ancestry.
    #[must_use]
    pub fn with_ancestors(mut self, ancestors: Vec<AgentTaskId>) -> Self {
        self.ancestors = ancestors;
        self
    }

    /// Sets the failed-dependency policy for this edge.
    #[must_use]
    pub const fn with_policy(mut self, policy: AgentDependencyFailurePolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Rejects a declaration that would create a cycle or exceed the bounds.
    fn validate(&self, task: &AgentTaskId) -> AgentTaskResult<()> {
        if &self.dependency == task {
            return Err(AgentTaskError::DependencyCycle {
                dependency: self.dependency.clone(),
            });
        }
        if self.ancestors.contains(task) {
            return Err(AgentTaskError::DependencyCycle {
                dependency: self.dependency.clone(),
            });
        }
        if self.ancestors.len() > AGENT_TASK_MAX_DEPENDENCY_DEPTH {
            return Err(AgentTaskError::DependencyDepthExceeded {
                depth: self.ancestors.len(),
                maximum: AGENT_TASK_MAX_DEPENDENCY_DEPTH,
            });
        }
        Ok(())
    }
}

/// The bounded durable summary of one dependency edge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskDependency {
    /// The task that must resolve first.
    pub dependency: AgentTaskId,
    /// What happens to this task when the dependency does not complete.
    pub policy: AgentDependencyFailurePolicy,
    /// How the dependency resolved, once it has.
    pub outcome: Option<AgentTaskDependencyOutcome>,
    /// The operation that declared the edge.
    pub declared_by: AgentOperationId,
    /// When the edge was declared.
    pub declared_at: AgentTimestampMillis,
    /// Whether the registration exchange toward the upstream has settled:
    /// the durable once-guard past the exchange journal's bounded window.
    /// Edges persisted before the dependents registry load unsettled, so an
    /// unresolved pre-registry edge registers itself on the next settle pass
    /// — and an already-terminal upstream answers the late registration with
    /// its outcome directly.
    #[serde(default, skip_serializing_if = "is_false")]
    pub registration_settled: bool,
}

impl AgentTaskDependency {
    /// Whether the edge permits the dependent to become eligible.
    ///
    /// A `ContinueWithEvidence` edge is satisfied by any resolution: the
    /// dependency's outcome becomes evidence the dependent's run must account
    /// for, rather than a block.
    #[must_use]
    pub fn is_satisfied(&self) -> bool {
        match self.outcome {
            None => false,
            Some(outcome) => {
                outcome.is_satisfied()
                    || matches!(
                        self.policy,
                        AgentDependencyFailurePolicy::ContinueWithEvidence
                    )
            }
        }
    }

    /// Whether the edge cancels its dependent.
    #[must_use]
    pub fn cancels_dependent(&self) -> bool {
        matches!(self.policy, AgentDependencyFailurePolicy::CancelDependents)
            && self.outcome.is_some_and(|outcome| !outcome.is_satisfied())
    }
}

/// One registered reverse dependency edge: a task that depends on this one
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// The registry is what the upstream's terminal transition walks to owe each
/// dependent its [`AgentExchangeKind::DependencyOutcome`] notification. It is
/// bounded by [`AGENT_TASK_MAX_DEPENDENTS`] and populated only by the
/// dependent's own [`AgentExchangeKind::DependencyRegistration`] — the
/// upstream never guesses who depends on it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskDependentRecord {
    /// The dependent task.
    pub dependent: AgentTaskId,
    /// The registration that recorded it.
    pub registered_by: AgentOperationId,
    /// When it was recorded.
    pub registered_at: AgentTimestampMillis,
    /// Whether the outcome notification toward this dependent has settled:
    /// the durable once-guard past the exchange journal's bounded window.
    #[serde(default, skip_serializing_if = "is_false")]
    pub outcome_settled: bool,
}

/// Whether the run an assignment created has durably accepted it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentAssignmentStatus {
    /// The run-creation exchange is owed or in flight; the run has not replied.
    Offered,
    /// The run durably accepted its assignment.
    Accepted,
}

impl AgentAssignmentStatus {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Offered => "offered",
            Self::Accepted => "accepted",
        }
    }
}

impl Display for AgentAssignmentStatus {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// One task's durable, nonterminal cancellation request
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Set by a direct cancel command, a parent run's delegation-cancel exchange,
/// or the task itself: when its goal's terminal decision ends the root, for
/// example, or its run was cancelled without it (issue #254).
/// Absorbing: the first request fixes the reason finalization terminates
/// under, and every later request answers from it. The marker — never a
/// terminal status — is what keeps the task nonterminal while its assigned run
/// and delegated children quiesce, so terminal `Cancelled` is never projected
/// while a started consequential effect's outcome is unknown.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentTaskCancellation {
    /// The terminal reason finalization will record.
    pub reason: AgentTaskTerminalReason,
    /// When the request was durably recorded.
    pub requested_at: AgentTimestampMillis,
}

impl AgentTaskCancellation {
    /// The bounded human-readable detail the request carried, for the records
    /// propagation writes downstream.
    #[must_use]
    pub fn detail(&self) -> String {
        match &self.reason {
            AgentTaskTerminalReason::CancellationRequested { reason } => reason.clone(),
            other => other.code().to_string(),
        }
    }
}

/// The task's *current* assignment.
///
/// Only the current one is materialized. A superseded assignment leaves the
/// record and becomes a history entry
/// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskAssignment {
    /// The generation this assignment owns. It fences every earlier run.
    pub generation: AgentAssignmentGeneration,
    /// The assigned agent.
    pub agent: AgentId,
    /// The run created to serve this generation.
    pub run: AgentRunId,
    /// Whether the run has durably accepted.
    pub status: AgentAssignmentStatus,
    /// The agent definition revision the decision was made against.
    pub agent_definition_revision: AgentRevisionNumber,
    /// The agent settings revision the decision was made against.
    pub agent_settings_revision: AgentRevisionNumber,
    /// The run-creation operation this assignment owes or owed.
    pub operation_id: AgentOperationId,
    /// When the decision was recorded.
    pub assigned_at: AgentTimestampMillis,
}

/// The task's *latest* handoff: the bounded materialized provenance of one
/// same-task transfer ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
///
/// Only the latest hop is materialized — the chain is history, exactly as
/// superseded assignments are ([specification 9.6](../../../docs/plans/rakka-agent/spec.md))
/// — and this record is load-bearing three ways:
///
/// - it is the deduplication **echo past the journal's bounded window**: a
///   replayed handoff command matching [`Self::handoff`] answers with the
///   recorded target rather than minting a second transfer;
/// - it is the **source address** every owed derivation reads — the current
///   assignment names the target after the transfer, so without this record
///   nothing could reach the source run again; and
/// - it is the goal view's **source-run join**, the one thing that keeps a
///   handed-off generation out of the earlier-generations gap.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskHandoff {
    /// The handoff identity, derived by the source run.
    pub handoff: crate::identity::AgentHandoffId,
    /// The source assignment, stashed whole at the transfer so a refused
    /// handoff restores it exactly — the source never stopped being its
    /// generation's accepted owner, and its escrow child was never touched.
    pub source_assignment: Box<AgentTaskAssignment>,
    /// The agent the transfer targets.
    pub target: AgentId,
    /// The assignment generation minted toward the target, once the decision
    /// ran.
    #[serde(default)]
    pub target_generation: Option<AgentAssignmentGeneration>,
    /// The bounded reason the source's model supplied.
    pub reason: String,
    /// The handoff policy revision that authorized the transfer.
    pub policy_revision: AgentRevisionNumber,
    /// Explicit context/artifact references projected to the target — never
    /// content, never memory.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context: Vec<String>,
    /// The communal knowledge spaces the catalog explicitly delegates to the
    /// target ([specification 8.5](../../../docs/plans/rakka-agent/spec.md)).
    /// The envelope derivation intersects the task's own grant with this
    /// statement, and takes the statement as it stands for a task that has
    /// no grant of its own, so a handoff can never widen communal access.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub knowledge_spaces: BTreeSet<crate::identity::KnowledgeSpaceId>,
    /// The capabilities for reading communal claims the catalog explicitly
    /// delegates to the target. This statement is the target's grant for
    /// every task, as [`Self::knowledge_spaces`] is: intersected with the
    /// task's own statement where the task has one, and taken as it stands
    /// where it has none. A task with no delegation envelope of its own (no
    /// goal it instituted, no delegation, no delegation ceilings on its
    /// definition) used to be left unnarrowed; since issue #142 its target
    /// holds this statement too. The target's own agent's definition and
    /// setup still bound what it reads, so a handoff never widens.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub read_capabilities: BTreeSet<crate::AgentCapabilityId>,
    /// Where the transfer stands.
    pub status: AgentTaskHandoffStatus,
    /// Whether the handoff-result exchange to the source has settled: the
    /// durable once-guard past the journal's bounded deduplication window,
    /// the delegation cell's `cancel` precedent.
    #[serde(default)]
    pub result_settled: bool,
    /// When the transfer was recorded.
    pub recorded_at: AgentTimestampMillis,
    /// When the transfer settled, when it has.
    #[serde(default)]
    pub settled_at: Option<AgentTimestampMillis>,
}

impl AgentTaskHandoff {
    /// Whether the transfer has resolved, accepted or refused.
    #[must_use]
    pub const fn is_settled(&self) -> bool {
        !matches!(self.status, AgentTaskHandoffStatus::Initiated)
    }
}

/// Where one recorded handoff stands on the task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskHandoffStatus {
    /// Recorded: the source assignment is stashed and the target's
    /// generation is offered or about to be.
    Initiated,
    /// The target's assignment was durably accepted: responsibility has
    /// transferred.
    Accepted,
    /// The transfer resolved without an accepted target; the source
    /// assignment was restored.
    Refused {
        /// Stable machine-readable refusal code.
        code: String,
    },
}

impl AgentTaskHandoffStatus {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(&self) -> &'static str {
        match self {
            Self::Initiated => "initiated",
            Self::Accepted => "accepted",
            Self::Refused { .. } => "refused",
        }
    }
}

/// The request an [`AgentTaskEntityCommand::RecordHandoff`] command carries
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
///
/// Built by the A2A ingress from the collaboration metadata's handoff
/// cluster. Every field is a *claim* the transition re-validates against the
/// task's durable state — the source must be the current accepted
/// assignment, the target contract must match — so forged metadata fails
/// closed at the transition, never by trusting the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskHandoffRequest {
    /// The handoff identity the source run derived.
    pub handoff: crate::identity::AgentHandoffId,
    /// The agent the source run claims to be.
    pub source_agent: AgentId,
    /// The source run claiming the transfer.
    pub source_run: AgentRunId,
    /// The assignment generation the source claims to serve.
    pub source_generation: AgentAssignmentGeneration,
    /// The agent the transfer targets.
    pub target: AgentId,
    /// The task definition the resolved target serves — the contract half of
    /// specification 8.9's target-acceptance validation.
    pub target_task_definition: crate::definition::AgentTaskDefinitionId,
    /// The result schema the resolved target expects, when its catalog entry
    /// declares one.
    #[serde(default)]
    pub result_schema: Option<AgentSchemaRef>,
    /// The bounded reason the source's model supplied.
    pub reason: String,
    /// The handoff policy revision that authorized the transfer.
    pub policy_revision: AgentRevisionNumber,
    /// Explicit context/artifact references projected to the target.
    #[serde(default)]
    pub context: Vec<String>,
    /// The communal knowledge spaces the catalog explicitly delegates to the
    /// target.
    #[serde(default)]
    pub knowledge_spaces: BTreeSet<crate::identity::KnowledgeSpaceId>,
    /// The capabilities for reading communal claims the catalog explicitly
    /// delegates to the target. Omitted when empty, so a request that
    /// delegates none has the bytes it had before the field existed.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub read_capabilities: BTreeSet<crate::AgentCapabilityId>,
}

/// The task's *latest* team board claim: the bounded materialized provenance
/// of one board-driven assignment
/// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// Only the latest claim is materialized — the chain is history, exactly as
/// superseded assignments and handoffs are — and this record is load-bearing
/// the same three ways [`AgentTaskHandoff`] is: it is the deduplication echo
/// past the journal's bounded window, the address the owed claim-result
/// derivation reads, and the durable claim fence's provenance. The board
/// never holds ownership: the assignment-generation fence stays the
/// one-normal-owner guarantee, and this record only mirrors the claim that
/// drove it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskTeamClaim {
    /// The claim identity the team's board decision derived.
    pub claim: crate::identity::AgentTeamClaimId,
    /// The team whose board drove it.
    pub team: crate::identity::AgentTeamScope,
    /// The claiming member.
    pub member: AgentId,
    /// The board entry's claim epoch at the decision — the value the task's
    /// claim fence records.
    pub epoch: u64,
    /// The assignment generation minted toward the claimant, once the
    /// decision ran.
    #[serde(default)]
    pub target_generation: Option<AgentAssignmentGeneration>,
    /// Where the claim stands.
    pub status: AgentTaskTeamClaimStatus,
    /// Whether the claim-result exchange to the team has settled: the
    /// durable once-guard past the journal's bounded deduplication window.
    #[serde(default)]
    pub result_settled: bool,
    /// When the claim was recorded.
    pub recorded_at: AgentTimestampMillis,
    /// When the claim settled, when it has.
    #[serde(default)]
    pub settled_at: Option<AgentTimestampMillis>,
}

impl AgentTaskTeamClaim {
    /// Whether the claim has resolved, accepted or refused.
    #[must_use]
    pub const fn is_settled(&self) -> bool {
        !matches!(self.status, AgentTaskTeamClaimStatus::Initiated)
    }
}

/// Where one recorded team claim stands on the task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskTeamClaimStatus {
    /// Recorded: the claimant is the assignee and its generation is offered
    /// or about to be.
    Initiated,
    /// The claimant's assignment was durably accepted.
    Accepted,
    /// The claim resolved without an accepted assignment; the assignee was
    /// cleared back to the board-pending posture.
    Refused {
        /// Stable machine-readable refusal code.
        code: String,
    },
}

impl AgentTaskTeamClaimStatus {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(&self) -> &'static str {
        match self {
            Self::Initiated => "initiated",
            Self::Accepted => "accepted",
            Self::Refused { .. } => "refused",
        }
    }
}

/// The task's *latest* terminated conversation: the bounded materialized
/// provenance one conversation-terminal notice records
/// ([specification 8.11](../../../docs/plans/rakka-agent/spec.md)).
///
/// Only the latest conversation is materialized — the chain is history,
/// exactly as superseded handoffs and team claims are — and the cell is the
/// deduplication echo past the journal's bounded window for a redelivered
/// notice about the *same* conversation. Identity and coordinates only,
/// never transcript content.
///
/// [`Self::ended_at`] is strictly monotonic on this cell: a notice from a
/// different conversation takes it only by being newer, so a replay that
/// aged out of the applied window cannot regress the projected latest or
/// re-count itself after another conversation has recorded. What the
/// latest-only shape still costs is the other direction, accepted with the
/// same eyes-open posture as [`AgentTaskHandoff`]: an older conversation
/// whose *first* delivery arrives after a newer one is accepted without
/// being materialized, so it appears in neither the cell nor the count —
/// bounded, observational-only, and still fully readable through its own
/// conversation entity and the coordination replay surface. A bounded
/// per-conversation map is the alternative if a future slice needs every
/// exact echo.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskConversation {
    /// The terminated conversation.
    pub conversation: crate::identity::AgentConversationId,
    /// Its terminal status.
    pub status: crate::conversation::AgentConversationStatus,
    /// Why it terminated.
    pub terminal_reason: crate::conversation::AgentConversationTerminalReason,
    /// How many rounds *completed* before it ended — what the public
    /// `conversation-rounds` echo carries, and a count rather than the
    /// round index it was once documented as. See
    /// [`crate::coordination::AgentConversationTerminalNotice::rounds_completed`].
    pub rounds_completed: u64,
    /// How many turns it recorded over its life.
    pub turns: u64,
    /// When its terminal flip committed, by the conversation's owner clock.
    pub ended_at: AgentTimestampMillis,
    /// When this task recorded the notice.
    pub recorded_at: AgentTimestampMillis,
}

/// Why an assignment decision refused an agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentAssignmentRefusalReason {
    /// The agent has no durable state: it was never instantiated.
    AgentNotInstantiated,
    /// The agent is suspended or terminated, so it may not dispatch.
    AgentNotActive,
    /// The agent's definition envelope does not declare this task definition.
    TaskDefinitionNotPermitted,
    /// The agent's definition envelope does not declare the unattended
    /// operation class the task runs under
    /// ([specification 7.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// It is a distinct reason from [`Self::TaskDefinitionNotPermitted`]
    /// because the remedies differ: the task definition may be fully declared
    /// while the *class* of autonomy it asks for is not.
    OperationClassNotDeclared,
    /// The agent's definition envelope does not declare a skill the task
    /// requires.
    SkillNotDeclared,
    /// The agent has no autonomy admission decision that admits this work, or
    /// the one it has no longer admits it
    /// ([specification 7.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// This is the fail-closed default for an unattended class: an agent is
    /// unadmitted until something says otherwise, and a widening update makes it
    /// unadmitted again.
    NotAdmitted,
    /// The task cannot escrow a run from what its own ledger still holds
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    BudgetUnavailable,
    /// The run refused the assignment.
    RunRefusedAssignment,
    /// The deployment's work gate held the work (issue #305). The refusal's
    /// detail is the gate's own hold code.
    ///
    /// The gate is asked only once the agent's own facts admit the work and
    /// an assignment is still possible, so a hold never stands in for one of
    /// the agent's own refusals. It is checked before the task's budget, so a
    /// held task escrows nothing. Like the others it is not terminal: the
    /// next decision asks the gate again, and an answer to start assigns the
    /// task.
    WorkHeld,
}

impl AgentAssignmentRefusalReason {
    /// Stable machine-readable code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::AgentNotInstantiated => "agent-not-instantiated",
            Self::AgentNotActive => "agent-not-active",
            Self::TaskDefinitionNotPermitted => "task-definition-not-permitted",
            Self::OperationClassNotDeclared => "operation-class-not-declared",
            Self::SkillNotDeclared => "skill-not-declared",
            Self::NotAdmitted => "agent-not-admitted",
            Self::BudgetUnavailable => "task-budget-unavailable",
            Self::RunRefusedAssignment => "run-refused-assignment",
            Self::WorkHeld => AGENT_WORK_HELD_CODE,
        }
    }
}

impl Display for AgentAssignmentRefusalReason {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

/// The bounded record of the most recent refused assignment.
///
/// A refusal is not terminal: the task stays logically available and assignable,
/// so resuming a suspended agent or widening its envelope lets the next
/// assignment attempt succeed without re-creating the task. A terminated agent
/// is the exception: no attempt can succeed, and the task is cancelled instead
/// (issue #231).
///
/// A hold by the deployment's work gate is recorded here too, under
/// [`AgentAssignmentRefusalReason::WorkHeld`] with the gate's hold code as
/// the detail (issue #305): the gate opening lets the next decision succeed
/// the same way.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentAssignmentRefusal {
    /// The agent that was refused.
    pub agent: AgentId,
    /// Why it was refused.
    pub reason: AgentAssignmentRefusalReason,
    /// Bounded detail.
    pub detail: String,
    /// When the refusal was recorded.
    pub refused_at: AgentTimestampMillis,
}

/// The stable cause of one result rejection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskRejectionCause {
    /// Stable machine-readable reason code.
    pub reason: String,
    /// The rule that refused the result, when a rule did.
    pub rule_id: Option<AgentTaskRuleId>,
    /// The revision of that rule.
    pub rule_version: Option<AgentRevisionNumber>,
    /// Bounded detail.
    pub detail: String,
}

impl AgentTaskRejectionCause {
    fn rule(rule: &AgentTaskResultRule, detail: String) -> Self {
        Self {
            reason: rule.check.as_label().to_string(),
            rule_id: Some(rule.rule_id.clone()),
            rule_version: Some(rule.version),
            detail: bounded_detail(detail),
        }
    }

    fn definition_mismatch(detail: String) -> Self {
        Self::without_rule("definition-version-mismatch", detail)
    }

    fn schema_mismatch(detail: String) -> Self {
        Self::without_rule("result-schema-mismatch", detail)
    }

    fn malformed(detail: String) -> Self {
        Self::without_rule("malformed-result", detail)
    }

    fn without_rule(reason: &str, detail: String) -> Self {
        Self {
            reason: reason.to_string(),
            rule_id: None,
            rule_version: None,
            detail: bounded_detail(detail),
        }
    }
}

/// One durable rejection decision
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// Only the most recent rejection stays materialized. Every rejection is also a
/// history entry, so the full sequence is readable through the bounded cursor
/// without the task's state growing with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskRejection {
    /// The proposal that was refused.
    pub proposal_id: AgentOperationId,
    /// The fingerprint of the refused content.
    pub digest: AgentContentDigest,
    /// Why it was refused.
    pub cause: AgentTaskRejectionCause,
    /// How many rejections the task had recorded once this one was persisted.
    pub rejection_count: u32,
    /// What caused the proposal.
    pub causation_id: AgentCausationId,
    /// When the decision was recorded.
    pub rejected_at: AgentTimestampMillis,
}

/// The task's accepted typed result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentAcceptedResult {
    /// The proposal that produced it.
    pub proposal_id: AgentOperationId,
    /// The run that proposed it, when a run did. A human-owned task's
    /// accepted result carries a principal instead; every record persisted
    /// before human submissions existed carries the run.
    ///
    /// Absent rather than `null` when there is no run, like every other
    /// optional cell on this record: a serialized `null` for a field that
    /// used to be a required `AgentRunId` is the shape an older binary
    /// cannot decode, and one that is simply missing is at least the shape a
    /// `serde(default)` could absorb. Nothing is deployed on the older shape,
    /// so [`CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION`] is deliberately not
    /// bumped for it; a post-release change of this kind would need one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<AgentRunId>,
    /// The authenticated principal that submitted it, when a human or
    /// external service did ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
    /// Records persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    /// The task definition it was validated under.
    pub definition_id: AgentTaskDefinitionId,
    /// The revision of that definition.
    pub definition_version: AgentRevisionNumber,
    /// The schema it is expressed in.
    pub result_schema: AgentSchemaRef,
    /// The bounded content, inline or behind an artifact reference.
    pub content: AgentTaskContent,
    /// Its fingerprint.
    pub digest: AgentContentDigest,
    /// Evidence artifacts the proposal carried.
    pub evidence: Vec<ArtifactRef>,
    /// When the task accepted it.
    pub accepted_at: AgentTimestampMillis,
}

fn bounded_detail(detail: impl Into<String>) -> String {
    let mut detail = detail.into();
    if detail.len() > AGENT_TASK_DETAIL_MAX_LENGTH {
        detail.truncate(
            (0..=AGENT_TASK_DETAIL_MAX_LENGTH)
                .rev()
                .find(|index| detail.is_char_boundary(*index))
                .unwrap_or(0),
        );
    }
    detail
}

/// What one history entry records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskHistoryKind {
    /// The task was created.
    Created,
    /// A dependency edge was declared.
    DependencyDeclared,
    /// A dependency resolved.
    DependencyResolved,
    /// A dependent task registered itself for outcome notification
    /// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)); the
    /// detail carries the dependent's id.
    DependentRegistered,
    /// This task's registration toward an upstream it depends on was
    /// definitively refused; the detail carries the refusal code, and the
    /// edge stays resolvable only through the application relay.
    DependentRegistrationRefused,
    /// An assignment generation was decided.
    AssignmentDecided,
    /// An assignment was refused, and no generation was consumed.
    AssignmentRefused,
    /// The assigned run durably accepted.
    AssignmentAccepted,
    /// The task let its assigned run go and stayed open, retiring the
    /// generation: the run refused the assignment, or it ended and the task
    /// either waits with its goal for budget or starts another run in its
    /// place (issue #254). The detail carries the code.
    AssignmentReleased,
    /// A handoff was recorded: the source assignment was stashed and a
    /// generation offered toward the target
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)). The
    /// entry carries the source assignment; the detail carries the handoff
    /// id and target agent — this is where handoff lineage lands in
    /// authorized task history ([specification 14.2](../../../docs/plans/rakka-agent/spec.md)).
    HandoffInitiated,
    /// The handoff's target assignment was durably accepted: responsibility
    /// transferred.
    HandoffAccepted,
    /// The handoff resolved without an accepted target; the source
    /// assignment was restored. The detail carries the refusal code.
    HandoffRefused,
    /// A team board claim was recorded: the claimant became the assignee and
    /// a generation is about to be offered
    /// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)). The
    /// detail carries the claim id and member.
    TeamClaimRecorded,
    /// The claim's assignment was durably accepted: the claimant owns the
    /// task under the assignment fence.
    TeamClaimAccepted,
    /// The claim resolved without an accepted assignment; the detail carries
    /// the refusal code and the assignee cleared back to the board-pending
    /// posture.
    TeamClaimRefused,
    /// A governed conversation reported its terminal flip; the detail
    /// carries the conversation id and its terminal-reason code
    /// ([specification 8.11](../../../docs/plans/rakka-agent/spec.md)). The
    /// materialized cell holds only the latest conversation — this chain is
    /// the full record.
    ConversationTerminalRecorded,
    /// A run proposed a typed result.
    ResultProposed,
    /// A proposal passed every deterministic rule.
    ResultAccepted,
    /// A proposal was refused by a deterministic rule.
    ResultRejected,
    /// A durable cancellation request was recorded, leaving the task
    /// nonterminal while its wind-down propagates
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)); the
    /// detail carries the terminal-reason code finalization will record.
    CancellationRequested,
    /// The task reached a terminal status.
    Terminated,
    /// A delivered wake occurrence was dispositioned by the controller.
    WakeDispositioned,
    /// An epoch was admitted — directly, coalesced, or by promotion.
    EpochAdmitted,
    /// An admitted epoch's terminal result settled on the controller.
    EpochSettled,
    /// The continuous goal was suspended, by an operator or by failure
    /// escalation.
    GoalSuspended,
    /// The continuous goal was resumed.
    GoalResumed,
    /// The continuous goal's expiry was renewed.
    GoalRenewed,
    /// The continuous goal expired, observed by a recorded transition.
    GoalExpired,
    /// The continuous goal was retired, by an operator or by reaching its
    /// retirement policy.
    GoalRetired,
    /// A schedule update took force.
    ScheduleUpdated,
    /// The goal contract was activated: `Proposed` became `Active`, in the
    /// creating transition or by command. The `Goal*` kinds above are the
    /// continuous admission gate's; these four are the goal-contract status
    /// of [specification 8.1](../../../docs/plans/rakka-agent/spec.md).
    GoalActivated,
    /// The goal contract was parked `Waiting` under a persisted policy
    /// decision; the detail carries the structured reason code.
    GoalParked,
    /// The goal contract was reactivated from `Waiting`.
    GoalReactivated,
    /// The goal contract reached a terminal decision; the detail carries the
    /// terminal status and reason code.
    GoalDecided,
    /// The stagnation detector tripped a threshold; the detail carries the
    /// trigger, the streak, and the action taken, and the digest carries the
    /// repeated result fingerprint for a repetition trip.
    GoalStagnationDetected,
    /// The goal's success criteria were revised; the detail carries the
    /// criteria revision now in force.
    GoalCriteriaRevised,
}

impl AgentTaskHistoryKind {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::DependencyDeclared => "dependency-declared",
            Self::DependencyResolved => "dependency-resolved",
            Self::DependentRegistered => "dependent-registered",
            Self::DependentRegistrationRefused => "dependent-registration-refused",
            Self::AssignmentDecided => "assignment-decided",
            Self::AssignmentRefused => "assignment-refused",
            Self::AssignmentAccepted => "assignment-accepted",
            Self::AssignmentReleased => "assignment-released",
            Self::HandoffInitiated => "handoff-initiated",
            Self::HandoffAccepted => "handoff-accepted",
            Self::HandoffRefused => "handoff-refused",
            Self::TeamClaimRecorded => "team-claim-recorded",
            Self::TeamClaimAccepted => "team-claim-accepted",
            Self::TeamClaimRefused => "team-claim-refused",
            Self::ConversationTerminalRecorded => "conversation-terminal-recorded",
            Self::ResultProposed => "result-proposed",
            Self::ResultAccepted => "result-accepted",
            Self::ResultRejected => "result-rejected",
            Self::CancellationRequested => "cancellation-requested",
            Self::Terminated => "terminated",
            Self::WakeDispositioned => "wake-dispositioned",
            Self::EpochAdmitted => "epoch-admitted",
            Self::EpochSettled => "epoch-settled",
            Self::GoalSuspended => "goal-suspended",
            Self::GoalResumed => "goal-resumed",
            Self::GoalRenewed => "goal-renewed",
            Self::GoalExpired => "goal-expired",
            Self::GoalRetired => "goal-retired",
            Self::ScheduleUpdated => "schedule-updated",
            Self::GoalActivated => "goal-activated",
            Self::GoalParked => "goal-parked",
            Self::GoalReactivated => "goal-reactivated",
            Self::GoalDecided => "goal-decided",
            Self::GoalStagnationDetected => "goal-stagnation-detected",
            Self::GoalCriteriaRevised => "goal-criteria-revised",
        }
    }
}

impl Display for AgentTaskHistoryKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// One append-only entry in a task's durable domain history
/// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)).
///
/// It is a bounded record of *what happened*: identities, digests, and artifact
/// references. It never carries messages, observations, tool payloads, prompts,
/// memory records, or resolved credentials — those live behind the artifact
/// references it points at, under the application's own retention policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskHistoryEntry {
    schema_version: StateSchemaVersion,
    /// Monotonic sequence within the task, and the append's idempotency key.
    pub sequence: AgentTaskHistorySequence,
    /// What the entry records.
    pub kind: AgentTaskHistoryKind,
    /// The operation that produced it.
    pub operation_id: AgentOperationId,
    /// The task's status once the transition committed.
    pub status: AgentTaskStatus,
    /// The assignment generation in force, when one was.
    pub generation: Option<AgentAssignmentGeneration>,
    /// The agent involved, when one was.
    pub agent: Option<AgentId>,
    /// The run involved, when one was.
    pub run: Option<AgentRunId>,
    /// The fingerprint of the content involved, when there was any.
    pub digest: Option<AgentContentDigest>,
    /// The authenticated principal involved, when one was: a human-owned
    /// task's submission rows carry the submitter
    /// ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
    /// Entries persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    /// Bounded detail: the rejection reason, the refusal code, the terminal
    /// reason.
    pub detail: String,
    /// When the transition committed.
    pub at: AgentTimestampMillis,
}

impl AgentTaskHistoryEntry {
    pub(crate) fn new(
        sequence: AgentTaskHistorySequence,
        kind: AgentTaskHistoryKind,
        operation_id: AgentOperationId,
        status: AgentTaskStatus,
        at: AgentTimestampMillis,
    ) -> Self {
        Self {
            schema_version: CURRENT_AGENT_TASK_HISTORY_SCHEMA_VERSION,
            sequence,
            kind,
            operation_id,
            status,
            generation: None,
            agent: None,
            run: None,
            digest: None,
            principal: None,
            detail: String::new(),
            at,
        }
    }

    fn with_assignment(mut self, assignment: &AgentTaskAssignment) -> Self {
        self.generation = Some(assignment.generation);
        self.agent = Some(assignment.agent.clone());
        self.run = Some(assignment.run.clone());
        self
    }

    fn with_digest(mut self, digest: AgentContentDigest) -> Self {
        self.digest = Some(digest);
        self
    }

    fn with_principal(mut self, principal: impl Into<String>) -> Self {
        self.principal = Some(principal.into());
        self
    }

    fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = bounded_detail(detail);
        self
    }
}

impl VersionedAgentRecord for AgentTaskHistoryEntry {
    const RECORD_KIND: AgentRecordKind = AgentRecordKind::TaskHistoryEntry;

    fn schema_version(&self) -> StateSchemaVersion {
        self.schema_version
    }
}

/// A bounded, authorized read over a task's history.
///
/// The cursor is the only way to reach history a task's materialized state no
/// longer holds. Its page size is clamped to
/// [`AGENT_TASK_HISTORY_MAX_PAGE_SIZE`], so no reader can ask a store for an
/// unbounded page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentTaskHistoryCursor {
    after: Option<AgentTaskHistorySequence>,
    limit: usize,
}

impl AgentTaskHistoryCursor {
    /// A cursor over the whole history, from the beginning.
    #[must_use]
    pub const fn start() -> Self {
        Self {
            after: None,
            limit: AGENT_TASK_HISTORY_DEFAULT_PAGE_SIZE,
        }
    }

    /// A cursor resuming after one sequence.
    #[must_use]
    pub const fn after(sequence: AgentTaskHistorySequence) -> Self {
        Self {
            after: Some(sequence),
            limit: AGENT_TASK_HISTORY_DEFAULT_PAGE_SIZE,
        }
    }

    /// Repositions this cursor so `sequence` is the next entry it expects.
    ///
    /// The companion of [`AgentTaskError::HistoryWindowExpired`]: a reader
    /// handed a retained floor resumes *at* it, keeping its page size. Sequences
    /// start at [`AgentTaskHistorySequence::FIRST`], so a zero resumes from the
    /// beginning.
    #[must_use]
    pub const fn resuming_at(mut self, sequence: AgentTaskHistorySequence) -> Self {
        self.after = match sequence.get() {
            0 => None,
            value => Some(AgentTaskHistorySequence::new(value - 1)),
        };
        self
    }

    /// Sets the page size, clamped to [`AGENT_TASK_HISTORY_MAX_PAGE_SIZE`].
    #[must_use]
    pub const fn with_limit(mut self, limit: usize) -> Self {
        self.limit = if limit == 0 {
            1
        } else if limit > AGENT_TASK_HISTORY_MAX_PAGE_SIZE {
            AGENT_TASK_HISTORY_MAX_PAGE_SIZE
        } else {
            limit
        };
        self
    }

    /// The sequence this page resumes after.
    #[must_use]
    pub const fn position(&self) -> Option<AgentTaskHistorySequence> {
        self.after
    }

    /// The clamped page size.
    #[must_use]
    pub const fn limit(&self) -> usize {
        self.limit
    }
}

impl Default for AgentTaskHistoryCursor {
    fn default() -> Self {
        Self::start()
    }
}

/// One bounded page of task history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentTaskHistoryPage {
    /// The entries, oldest first.
    pub entries: Vec<AgentTaskHistoryEntry>,
    /// The cursor that resumes after this page, when more history exists.
    pub next: Option<AgentTaskHistoryCursor>,
}

impl AgentTaskHistoryPage {
    /// Whether more history follows this page.
    #[must_use]
    pub const fn has_more(&self) -> bool {
        self.next.is_some()
    }
}

/// Boxed future returned by an [`AgentTaskHistoryStore`].
pub type AgentTaskHistoryFuture<'a, T> =
    Pin<Box<dyn Future<Output = AgentTaskResult<T>> + Send + 'a>>;

/// The append-only durable history of every task, separate from the bounded
/// materialized state that drives transitions
/// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)).
///
/// An append is idempotent on `(scope, sequence)`: the entity assigns the
/// sequence inside the transition that produced the entry, so re-driving an
/// interrupted flush writes the same entry to the same slot rather than
/// duplicating it. A store that finds a different entry already at a sequence
/// must fail closed rather than overwrite it — that would mean two different
/// transitions claimed one slot.
///
/// Reads are tenant-scoped by the [`AgentTaskScope`] they address, so a caller
/// cannot learn whether another tenant's task exists.
pub trait AgentTaskHistoryStore: Clone + Send + Sync + 'static {
    /// Stable backend name, used in telemetry.
    fn backend_name(&self) -> &'static str;

    /// Appends one entry, idempotently.
    fn append<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        entry: &'a AgentTaskHistoryEntry,
    ) -> AgentTaskHistoryFuture<'a, ()>;

    /// Reads one bounded page, contiguous from the cursor.
    ///
    /// A backend MUST fail a read with
    /// [`AgentTaskError::HistoryWindowExpired`] — naming the oldest entry the
    /// reader can actually resume from — whenever answering would otherwise
    /// vouch for entries the reader has not seen, so it resynchronizes from
    /// authoritative state instead of silently skipping them
    /// ([specification 17.13](../../../docs/plans/rakka-agent/spec.md)):
    ///
    /// - a cursor preceding the retained window (bounded retention evicted
    ///   entries past it);
    /// - a discontinuity at the read head (the entry the cursor expects next
    ///   is not retained, however it was lost); and
    /// - a cursor past the newest retained entry, which this log never
    ///   issued — an empty page would read as "you are current" and turn into
    ///   a permanent silent skip once the log grows past it.
    ///
    /// A discontinuity *inside* the page truncates it before the hole with a
    /// `next` cursor instead: the retained prefix is delivered whole — its
    /// depth must never depend on the reader's page size — and the next read
    /// starts at the hole and gets the refusal above.
    /// [`crate::testkit::assert_task_history_store_contract`] is the harness
    /// that proves all of it.
    fn read<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        cursor: AgentTaskHistoryCursor,
    ) -> AgentTaskHistoryFuture<'a, AgentTaskHistoryPage>;
}

/// An in-memory task history, for tests and single-process deployments.
#[derive(Debug, Clone, Default)]
pub struct InMemoryAgentTaskHistoryStore {
    inner: Arc<Mutex<InMemoryTaskHistoryInner>>,
}

/// The shared state behind every clone of one in-memory task history.
///
/// Retention lives *inside* the shared state, beside the log it bounds: the
/// store is `Clone` by contract, and a bound that lived per-handle would let a
/// clone taken before `with_retention` keep appending to the same shared log
/// unbounded — the retention contract silently failing to hold.
#[derive(Debug, Default)]
struct InMemoryTaskHistoryInner {
    entries: BTreeMap<String, BTreeMap<u64, AgentTaskHistoryEntry>>,
    retention: Option<usize>,
}

impl InMemoryAgentTaskHistoryStore {
    /// Creates an empty history that retains everything appended to it.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Bounds the history retained per task, evicting the oldest entries.
    ///
    /// Retention is off by default because this log is also the audit record
    /// [specification 17.13](../../../docs/plans/rakka-agent/spec.md) requires,
    /// and the entity refuses a transition rather than lose an entry. Enabling
    /// it forfeits that audit obligation for whatever the window drops, in
    /// exchange for a bounded log and the explicit expired-window answer a
    /// replay cursor needs. A limit of zero is treated as one. The bound is
    /// shared state: clones share the log, so they share its retention,
    /// whichever handle set it.
    #[must_use]
    pub fn with_retention(self, entries: usize) -> Self {
        self.inner
            .lock()
            .expect("the task history should not be poisoned")
            .retention = Some(entries.max(1));
        self
    }

    /// How many entries one task has.
    #[must_use]
    pub fn len(&self, scope: &AgentTaskScope) -> usize {
        self.inner
            .lock()
            .expect("the task history should not be poisoned")
            .entries
            .get(&scope.key())
            .map_or(0, BTreeMap::len)
    }

    /// Whether one task has no history.
    #[must_use]
    pub fn is_empty(&self, scope: &AgentTaskScope) -> bool {
        self.len(scope) == 0
    }
}

impl AgentTaskHistoryStore for InMemoryAgentTaskHistoryStore {
    fn backend_name(&self) -> &'static str {
        "in-memory"
    }

    fn append<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        entry: &'a AgentTaskHistoryEntry,
    ) -> AgentTaskHistoryFuture<'a, ()> {
        Box::pin(async move {
            let mut inner = self
                .inner
                .lock()
                .expect("the task history should not be poisoned");
            let retention = inner.retention;
            let task = inner.entries.entry(scope.key()).or_default();
            match task.get(&entry.sequence.get()) {
                // A re-driven flush writes the same entry to the same slot.
                Some(existing) if existing == entry => Ok(()),
                Some(_) => Err(AgentTaskError::HistoryConflict {
                    sequence: entry.sequence,
                }),
                None => {
                    task.insert(entry.sequence.get(), entry.clone());
                    if let Some(retention) = retention {
                        while task.len() > retention {
                            let oldest = *task
                                .keys()
                                .next()
                                .expect("a history longer than its retention holds an entry");
                            task.remove(&oldest);
                        }
                    }
                    Ok(())
                }
            }
        })
    }

    fn read<'a>(
        &'a self,
        scope: &'a AgentTaskScope,
        cursor: AgentTaskHistoryCursor,
    ) -> AgentTaskHistoryFuture<'a, AgentTaskHistoryPage> {
        Box::pin(async move {
            let inner = self
                .inner
                .lock()
                .expect("the task history should not be poisoned");
            let Some(task) = inner.entries.get(&scope.key()) else {
                // A positioned cursor into a scope with no log at all is a
                // cursor this store never issued; an empty page would vouch
                // for entries the reader believes it has seen. Only the
                // start-of-log read is honestly empty here.
                if cursor.position().is_some_and(|after| after.get() > 0) {
                    return Err(AgentTaskError::HistoryWindowExpired {
                        oldest_retained: None,
                    });
                }
                return Ok(AgentTaskHistoryPage {
                    entries: Vec::new(),
                    next: None,
                });
            };

            // The sequence the reader expects next: one past its cursor, or the
            // very first entry when it is starting from the beginning.
            let start = cursor
                .position()
                .map_or(AgentTaskHistorySequence::FIRST.get(), |after| {
                    after.get().saturating_add(1)
                });
            // A cursor past the newest retained entry was never issued by this
            // log: an empty page would stamp "you are current" over sequences
            // the reader has not seen, and once the log grows past the cursor
            // the reader would resume across them silently.
            let newest = task.keys().next_back().copied().unwrap_or_default();
            if start > newest.saturating_add(1) {
                return Err(AgentTaskError::HistoryWindowExpired {
                    oldest_retained: task
                        .keys()
                        .next()
                        .copied()
                        .map(AgentTaskHistorySequence::new),
                });
            }
            // History sequences are dense — the transition that consumes one
            // pushes its entry in the same step — so a missing entry means the
            // window moved (or a durable backend lost it). A hole at the read
            // head is refused with the floor past it; a hole further in
            // truncates the page instead, so the retained prefix is delivered
            // whole whatever the reader's page size, and the *next* read
            // starts at the hole and gets the refusal.
            if let Some((&first, _)) = task.range(start..).next() {
                if first != start {
                    return Err(AgentTaskError::HistoryWindowExpired {
                        oldest_retained: Some(AgentTaskHistorySequence::new(first)),
                    });
                }
            }
            let mut page: Vec<AgentTaskHistoryEntry> = Vec::new();
            let mut expected = start;
            for (&sequence, entry) in task.range(start..) {
                if sequence != expected || page.len() == cursor.limit() {
                    break;
                }
                page.push(entry.clone());
                expected = sequence.saturating_add(1);
            }
            let next = task
                .range(expected..)
                .next()
                .is_some()
                .then(|| {
                    page.last().map(|entry| {
                        AgentTaskHistoryCursor::after(entry.sequence).with_limit(cursor.limit())
                    })
                })
                .flatten();

            Ok(AgentTaskHistoryPage {
                entries: page,
                next,
            })
        })
    }
}

/// The command an [`AgentExchangeKind::Creation`] exchange carries.
///
/// This is the delegating-run path of
/// [specification 9.8](../../../docs/plans/rakka-agent/spec.md): a parent run
/// creates a child task through the durable substrate. An ingress creates a task
/// through the equivalent [`AgentTaskEntityCommand::Create`], and both reach the
/// same bounded transition, so the two paths cannot diverge.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentTaskCreation {
    /// The typed contract of the created task.
    pub definition: AgentTaskDefinition,
    /// Its bounded input.
    pub input: AgentTaskContent,
    /// The agent the task should be assigned to, when it is agent-owned.
    pub assignee: Option<AgentId>,
    /// The team whose shared board will govern the assignment
    /// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)). An
    /// agent-owned creation carrying a team may omit the assignee: the task
    /// waits on the board until a claim names one. Records persisted before
    /// this field load without one.
    #[serde(default)]
    pub team: Option<crate::identity::AgentTeamId>,
    /// The collaborative goal it contributes to.
    pub goal: Option<AgentGoalId>,
    /// Whether the task coordinates a finite or continuous goal
    /// ([specification 8.1](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Continuous mode makes this the root control task the wake controller of
    /// slice 3.2 drives, and it requires a goal binding. Records persisted
    /// before this field load as finite.
    #[serde(default)]
    pub goal_mode: AgentGoalMode,
    /// The goal contract this creation institutes, making the created task the
    /// goal's root coordinator
    /// ([specification 8.1](../../../docs/plans/rakka-agent/spec.md)). Absent,
    /// the task is a child contributor — or, before slice 4.1, a root without
    /// a goal record — and carries only the `goal` binding. When present
    /// without an explicit `goal` binding, the goal id defaults to the created
    /// task's own id. Records persisted before this field load without one.
    #[serde(default)]
    pub goal_spec: Option<Box<AgentGoalSpecDraft>>,
    /// The task that created it.
    pub parent: Option<AgentTaskId>,
    /// Dependencies declared with the creation.
    pub dependencies: Vec<AgentTaskDependencyDeclaration>,
    /// The escrow grant the creating parent debited from its own ledger for
    /// this task, carried on the creation command exactly as
    /// [specification 9.7](../../../docs/plans/rakka-agent/spec.md) requires.
    /// Absent — every root creation — the task's ledger is built from its
    /// definition ceilings. Records persisted before this field load without
    /// one.
    #[serde(default)]
    pub escrow: Option<AgentBudgetGrant>,
    /// The continuous-goal wake this task executes as an epoch of
    /// ([specification 8.2](../../../docs/plans/rakka-agent/spec.md)), when it
    /// is one. An epoch task completing owes its result back to the parent
    /// controller under this wake. Records persisted before this field load
    /// without one.
    #[serde(default)]
    pub wake: Option<AgentWakeId>,
    /// The delegation provenance the collaboration metadata carried, when a
    /// parent run's delegation created this task
    /// ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)). Records
    /// persisted before this field load without one.
    #[serde(default)]
    pub delegation: Option<Box<crate::delegation::AgentTaskDelegationProvenance>>,
    /// Trace context of the ingress that created the task — what the A2A
    /// surface extracted before durable acceptance
    /// ([specification 17.5](../../../docs/plans/rakka-agent/spec.md)).
    /// Context flows with commands: the creating transition records it, and
    /// the assignment the task later owes carries it onward. Observability
    /// only, never correctness; a creation without one starts a root.
    #[serde(default)]
    pub telemetry: AgentTelemetryContext,
}

/// The command an [`AgentExchangeKind::Assignment`] exchange carries to the run
/// entity: create the run that serves one assignment generation.
///
/// The run entity of slice 1.5 is its receiver. It is deduplicated by the task
/// and the generation, so replaying it resolves to the same run rather than a
/// second one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentRunAssignment {
    /// The task the run will serve for its entire lifetime.
    pub task: AgentTaskScope,
    /// The run to create.
    pub run: AgentRunScope,
    /// The generation this run owns.
    pub generation: AgentAssignmentGeneration,
    /// The typed contract the run must satisfy.
    pub definition: AgentTaskDefinition,
    /// The task's bounded input.
    pub input: AgentTaskContent,
    /// The collaborative goal the run contributes to.
    pub goal: Option<AgentGoalId>,
    /// The escrow the task debited from its own ledger for this run, carried on
    /// the creation command exactly as
    /// [specification 9.7](../../../docs/plans/rakka-agent/spec.md) requires.
    ///
    /// The grant travels *with* the command rather than being fetched by the
    /// run, because the debit and the command commit in one transition: a run
    /// that exists holding this grant is a run whose parent has already paid
    /// for it.
    pub budget: AgentBudgetGrant,
    /// The agent definition revision the assignment was decided against.
    pub agent_definition_revision: AgentRevisionNumber,
    /// The agent settings revision the assignment was decided against.
    pub agent_settings_revision: AgentRevisionNumber,
    /// The delegation authority the run enforces
    /// ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)): the
    /// goal's skill and tool narrowing, its advisory ceilings, and the
    /// lineage/depth of the task this run serves. Copied from the task's own
    /// durable state by the assignment decision, because the run never reads
    /// the goal spec. Commands persisted before this field load without one,
    /// which means no goal narrowing.
    #[serde(default)]
    pub delegation: Option<Box<crate::delegation::AgentRunDelegationEnvelope>>,
    /// When the decision was recorded.
    pub assigned_at: AgentTimestampMillis,
}

/// The run's durable acceptance, returned as the assignment exchange's reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunAcceptance {
    /// The run that accepted.
    pub run: AgentRunScope,
    /// The generation it accepted.
    pub generation: AgentAssignmentGeneration,
    /// When it durably accepted.
    pub accepted_at: AgentTimestampMillis,
}

/// The command an [`AgentExchangeKind::RunCancel`] exchange carries to the run
/// entity: wind down the run serving one assignment generation
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)). A run that
/// has already ended changes nothing and answers how it ended.
///
/// A task sends it in two cases:
///
/// - its nonterminal cancellation marker is set, and its run must wind down;
/// - the marker is not set and its run has ended without a result, and the
///   task asks how it ended (issue #254). The task sends this only once its
///   own record proves that the run is over, because it would cancel a live
///   one.
///
/// Either goes only to a generation whose run durably accepted, so it can
/// never outrun an in-flight assignment and be refused definitively by a run
/// that does not exist yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunCancelRequest {
    /// The task requesting the wind-down.
    pub task: AgentTaskScope,
    /// The assignment generation the request fences against: a run serving a
    /// different generation refuses rather than winding down on a stale push.
    pub generation: AgentAssignmentGeneration,
    /// The bounded reason a live run records on its terminal record. A run
    /// that has ended records nothing.
    pub reason: String,
}

/// The run's durable receipt replying to an [`AgentExchangeKind::RunCancel`].
///
/// The receipt reports the status the wind-down reached — an accepted receipt
/// is the observable outcome of the propagation request, never proof that a
/// started effect stopped ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunCancelReceipt {
    /// The run that recorded the request.
    pub run: AgentRunScope,
    /// The status the run held after recording it: `Cancelling` while work
    /// quiesces, `WaitingForReconciliation` while an ambiguous effect blocks
    /// terminalization, or a terminal status when the request found the run
    /// already settled.
    pub status: crate::run::AgentRunStatus,
    /// How the run ended, when it had (issue #254). Omitted while the run is
    /// live, and by a replica that predates it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<AgentRunEndReport>,
}

/// How an ended run ended, as its [`AgentRunCancelReceipt`] reports it
/// (issue #254). Only bounded codes: no message, no id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunEndReport {
    /// The run's terminal reason code.
    pub code: String,
    /// The stable code behind the end, when the reason carries one: the failed
    /// effect's, the task's refusal, or the decoding error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    /// Which decision failed the effect, when one party decided.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<crate::failure::AgentFailureReason>,
    /// The budget dimension that was spent, when the run ended on one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exhausted: Option<crate::budget::AgentBudgetDimension>,
    /// Whether a new run may do this one's work again with nobody asked. Set
    /// only for a run that ended on a failed effect, and only if none of these
    /// happened: a call other than a model call, a goal evaluation or a
    /// read-only tool; a definitive failure that failed the run; a checkpoint
    /// that was denied or expired; an abandoned reconciliation; a cancel; a
    /// record too full for the run's next call.
    #[serde(default)]
    pub repeatable: bool,
}

/// The notice an [`AgentExchangeKind::HandoffResult`] exchange carries to the
/// source run: how its handoff resolved
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
///
/// Owed by the task whose handoff provenance settled — accepted when the
/// target's assignment was durably accepted, refused when the transfer
/// resolved without one — and re-derived by every settle pass until the
/// exchange settles, so a lost notice is re-owed rather than gone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentHandoffResultNotice {
    /// The task reporting the resolution.
    pub task: AgentTaskScope,
    /// The handoff this notice resolves. The source run's arm matches it
    /// against its own cell's record: a mismatch is a forgery, whatever the
    /// sender claims.
    pub handoff: crate::identity::AgentHandoffId,
    /// How the handoff resolved.
    pub resolution: AgentHandoffResolutionNotice,
}

/// How a handoff resolved, as its result notice reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentHandoffResolutionNotice {
    /// The target's assignment was durably accepted: responsibility has
    /// transferred, and the source terminalizes `HandedOff`.
    Accepted {
        /// The target run now serving the task.
        target_run: AgentRunId,
        /// The accepted assignment generation.
        generation: AgentAssignmentGeneration,
    },
    /// The transfer resolved without an accepted target: the source
    /// assignment was restored and the source resumes with the failed tool
    /// result this code reaches the model as.
    Refused {
        /// Stable machine-readable refusal code.
        code: String,
    },
}

/// The command an [`AgentExchangeKind::DependencyRegistration`] exchange
/// carries to the upstream task: record the sender as a dependent so the
/// upstream's terminal transition can notify it
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// Owed by the dependent in the same compare-and-set that records the
/// forward edge. The policy travels for the record only: the *dependent*
/// applies its own declared policy when the outcome arrives — an upstream
/// enforcing another task's policy would be deciding with facts it does not
/// own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDependencyRegistration {
    /// The dependent registering itself. The upstream's arm matches it
    /// against the envelope's initiator: a mismatch is a forgery, whatever
    /// the sender claims.
    pub dependent: AgentTaskScope,
    /// The upstream task the sender depends on.
    pub upstream: AgentTaskId,
    /// The failure policy the dependent declared for this edge.
    pub policy: AgentDependencyFailurePolicy,
}

/// The upstream task's durable receipt replying to an
/// [`AgentExchangeKind::DependencyRegistration`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDependencyRegistrationReceipt {
    /// The upstream that answered.
    pub upstream: AgentTaskScope,
    /// The upstream's terminal outcome, when it was already terminal at
    /// registration: the dependent applies it from the receipt, because the
    /// upstream owes no notification for an edge it never recorded.
    pub outcome: Option<AgentTaskDependencyOutcome>,
    /// The terminal-reason code behind that outcome, when one was recorded.
    pub terminal_reason: Option<String>,
    /// The accepted result's fingerprint, when the upstream completed.
    pub result_digest: Option<AgentContentDigest>,
}

/// The notice an [`AgentExchangeKind::DependencyOutcome`] exchange carries to
/// one registered dependent: how the upstream terminalized
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// Owed immediately by the terminal transition — status, terminal reason,
/// and result digest are all absorbing the moment the terminal commits, so
/// unlike a delegation result nothing here waits for the escrow ledger to
/// close.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDependencyOutcomeNotice {
    /// The upstream reporting its terminal outcome. The dependent's arm
    /// matches it against its own forward edge: an unknown or mismatched
    /// upstream is refused, whatever the sender claims.
    pub upstream: AgentTaskScope,
    /// How the upstream resolved.
    pub outcome: AgentTaskDependencyOutcome,
    /// The terminal-reason code, for the dependent's records.
    pub terminal_reason: Option<String>,
    /// The accepted result's fingerprint, when the upstream completed.
    pub result_digest: Option<AgentContentDigest>,
}

/// The dependent task's durable receipt replying to an
/// [`AgentExchangeKind::DependencyOutcome`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDependencyOutcomeReceipt {
    /// The dependent that applied the outcome.
    pub dependent: AgentTaskScope,
    /// The dependent's status after applying it: unblocked, cancelling under
    /// its declared policy, or unchanged for an echoed replay.
    pub status: AgentTaskStatus,
}

/// A run's report of what it finally consumed, carried by an
/// [`AgentExchangeKind::BudgetSettlement`] exchange
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// It travels only after a known terminal run outcome, and it is what makes the
/// parent's own consumption — and, in a deeper hierarchy, its parent's — the
/// truth about what the work cost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetSettlement {
    /// The run that settled.
    pub run: AgentRunScope,
    /// The generation it served.
    pub generation: AgentAssignmentGeneration,
    /// What it consumed, per conserved dimension.
    pub consumed: AgentBudgetConsumption,
}

/// A run's release of the escrow it held and will not use, carried by an
/// [`AgentExchangeKind::BudgetReturn`] exchange
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// It carries no amount. The parent recorded what it escrowed and has already
/// applied the settlement, so it — not the child — computes the remainder. A
/// child that named its own refund would be asking the parent to trust the
/// child's arithmetic about the parent's ledger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetReturn {
    /// The run releasing its escrow.
    pub run: AgentRunScope,
    /// The generation it served.
    pub generation: AgentAssignmentGeneration,
}

/// A run's request for more escrow, carried by an
/// [`AgentExchangeKind::BudgetAllocation`] exchange
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// The run *asks*; the grant is an ordinary parent-local allocation decision
/// under the same ceilings, and a grant of nothing is a legitimate answer. This
/// is the one allocation that is its own exchange: a run's first allocation
/// rides its assignment, because the debit and the command that carries it
/// commit in the parent's one transition, and only a later top-up needs a
/// command of its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetTopUpRequest {
    /// The run asking.
    pub run: AgentRunScope,
    /// The generation it serves.
    pub generation: AgentAssignmentGeneration,
    /// Which request this is, counting from one.
    ///
    /// It fences the replay window the exchange journal's bounded ring cannot:
    /// the parent's escrow records the sequence it last granted, so a re-driven
    /// request returns the original grant and an older one is refused.
    pub sequence: u64,
    /// The ceiling the run reached, so the parent decides on facts.
    pub exhaustion: AgentBudgetExhaustion,
}

/// What a ledger exchange returns to the run that initiated it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetLedgerOutcome {
    /// The escrow the parent granted, for a top-up request. It is
    /// [`AgentBudgetAllocation::nothing`] when the parent has nothing left, and
    /// absent for a settlement or a return, which grant nothing.
    pub granted: Option<AgentBudgetAllocation>,
}

/// Payload type of an [`AgentBudgetSettlement`] exchange command.
pub const AGENT_BUDGET_SETTLEMENT_PAYLOAD_TYPE: &str = "rakka.agent.BudgetSettlement";

/// Payload type of an [`AgentBudgetReturn`] exchange command.
pub const AGENT_BUDGET_RETURN_PAYLOAD_TYPE: &str = "rakka.agent.BudgetReturn";

/// Payload type of an [`AgentBudgetTopUpRequest`] exchange command.
pub const AGENT_BUDGET_TOP_UP_PAYLOAD_TYPE: &str = "rakka.agent.BudgetTopUpRequest";

/// Payload type of an [`AgentBudgetLedgerOutcome`] exchange result.
pub const AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE: &str = "rakka.agent.BudgetLedgerOutcome";

/// A run's proposal of a typed task result
/// ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)).
///
/// The run persists the proposal before it sends, and the task's decision — not
/// the run's state — is what makes the public task terminal.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentTaskResultProposal {
    /// The stable proposal identity. Replaying it returns the original decision.
    pub proposal_id: AgentOperationId,
    /// The agent that proposed it.
    pub agent: AgentId,
    /// The run that proposed it.
    pub run: AgentRunId,
    /// The generation the run owns. A proposal from a superseded generation is
    /// fenced.
    pub generation: AgentAssignmentGeneration,
    /// The task definition the run validated against.
    pub definition_id: AgentTaskDefinitionId,
    /// The revision of that definition. A mismatch fails closed.
    pub definition_version: AgentRevisionNumber,
    /// The schema the result is expressed in.
    pub result_schema: AgentSchemaRef,
    /// The bounded proposed content.
    pub content: AgentTaskContent,
    /// Evidence artifacts supporting the result.
    pub evidence: Vec<ArtifactRef>,
    /// What caused the proposal. At most [`AGENT_IDENTITY_MAX_LENGTH`] bytes:
    /// a rejection persists it, and a longer id is refused without a
    /// validation decision.
    pub causation_id: AgentCausationId,
    /// When the run proposed it.
    pub proposed_at: AgentTimestampMillis,
}

/// An authenticated human or external service's typed-result submission to a
/// human-owned task ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
///
/// It travels the same deterministic validation path as a run's
/// [`AgentTaskResultProposal`] — definition binding, schema binding, content
/// bounds, and every applicable result rule — differing only in provenance: a
/// principal instead of an assignment. A human task is a work product with a
/// typed result, never a substitute for an effect-bound checkpoint: a
/// decision that approves, authorizes, or reconciles a *specific effect*
/// stays bound to the exact effect intent through
/// [`crate::checkpoints::AgentCheckpoint`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentHumanResultSubmission {
    /// The authenticated principal submitting the result, as the
    /// deployment's stable `type:id` reference. Attribution, never
    /// authorization: the caller authenticated at the public boundary before
    /// the command was built. At most [`AGENT_IDENTITY_MAX_LENGTH`] bytes.
    pub principal: String,
    /// The task definition the submission claims to fulfill. A mismatch
    /// fails closed.
    pub definition_id: AgentTaskDefinitionId,
    /// The claimed revision of that definition.
    pub definition_version: AgentRevisionNumber,
    /// The schema the result is expressed in.
    pub result_schema: AgentSchemaRef,
    /// The bounded submitted content.
    pub content: AgentTaskContent,
    /// Evidence artifacts supporting the result.
    pub evidence: Vec<ArtifactRef>,
    /// What caused the submission. At most [`AGENT_IDENTITY_MAX_LENGTH`]
    /// bytes: a rejection persists it, and a longer id is refused without a
    /// validation decision.
    pub causation_id: AgentCausationId,
    /// When the submission entered the accepting boundary, by that
    /// boundary's clock.
    pub submitted_at: AgentTimestampMillis,
}

/// The task's durable decision on one result proposal, returned as the
/// proposal exchange's reply.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskDecision {
    /// The proposal passed every deterministic rule; the task is `Completed`.
    Accepted {
        /// The accepted typed result.
        result: Box<AgentAcceptedResult>,
    },
    /// A deterministic rule refused the proposal.
    Rejected {
        /// The durable rejection decision.
        rejection: Box<AgentTaskRejection>,
        /// Sanitized feedback the run may use for another bounded iteration.
        feedback: String,
        /// How many further proposals the task will still consider. Zero means
        /// the rejection budget is spent and the task has failed.
        remaining_iterations: u32,
        /// The task's status after the decision.
        status: AgentTaskStatus,
    },
    /// The proposal was refused without a validation decision: it was fenced by
    /// a newer assignment generation, or the task is already terminal. It costs
    /// the live run nothing, and it consumes none of the rejection budget.
    Refused {
        /// Stable machine-readable code.
        code: String,
        /// The task's current status.
        status: AgentTaskStatus,
    },
}

/// The agent facts one assignment decision is made against.
///
/// It is read from the agent's *durable state* — never a command round trip
/// through [`crate::agent::AgentEntity`], which would serialize every run of a
/// popular agent through one mailbox
/// ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)). It is bounded
/// and carries no credential material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentAssignmentReadiness {
    /// The agent the decision is about.
    pub agent: AgentId,
    /// Its durable lifecycle status, when it is instantiated.
    pub status: Option<AgentLifecycleStatus>,
    /// The definition revision in force.
    pub definition_revision: Option<AgentRevisionNumber>,
    /// The settings revision in force.
    pub settings_revision: Option<AgentRevisionNumber>,
    /// Whether the agent's definition envelope declares this task definition.
    pub permits_task_definition: bool,
    /// Whether the agent's definition envelope declares the operation class the
    /// task runs under.
    pub permits_operation_class: bool,
    /// Whether the agent's definition envelope declares every skill the task
    /// requires.
    pub declares_required_skills: bool,
    /// Whether the agent's definition envelope grants
    /// [`AgentCoordinationCapabilityKind::Team`] — the authority a board claim
    /// spends ([specification 8.8](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// It is carried rather than folded into [`Self::refusal`] because it
    /// bounds exactly one path: a claim-driven assignment. A member may be
    /// perfectly authorized for a task it is assigned directly and still not be
    /// authorized to *claim* it off a shared board, so the generic decision must
    /// not consult this.
    pub permits_team_coordination: bool,
    /// Why the agent's autonomy admission does not admit this work, when it
    /// does not ([specification 7.4](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// It is `Some` for an agent with no admission at all, which is what makes
    /// the check fail closed: unattended work needs a decision that says it may
    /// run, and the absence of one is not permission.
    pub admission_refusal: Option<AgentAdmissionRefusal>,
    /// The budget ceilings of the agent definition's envelope, at
    /// [`Self::definition_revision`] (issue #257). Not the admission's copy:
    /// an attended agent has no admission, and admission is re-derived
    /// against the definition in any case.
    ///
    /// They bind each run the decision assigns: its request is narrowed to
    /// them, its limits are narrowed to them, and its escrow records them as
    /// a cap where they can bind. Defaulted on decode to ceilings that bound
    /// nothing, which narrow nothing.
    #[serde(default)]
    pub budgets: AgentBudgetCeilings,
}

impl AgentAssignmentReadiness {
    /// Reads the decision-relevant facts out of an agent's durable state.
    ///
    /// An agent whose envelope declares no task definitions is authorized for
    /// none: the check fails closed rather than treating an empty declaration as
    /// permission for everything.
    ///
    /// The admission answer is *derived* here rather than read from a flag: the
    /// decision on record is asked whether it admits this task's operation class
    /// under the agent's definition envelope as it stands now
    /// ([specification 7.4](../../../docs/plans/rakka-agent/spec.md)). A
    /// definition published since the admission that widened anything therefore
    /// stops assignment without anything having had to notice the update.
    #[must_use]
    pub fn from_agent_state(
        state: &AgentEntityState,
        definition: &AgentTaskDefinition,
        now: AgentTimestampMillis,
    ) -> Self {
        let envelope = state.definition().envelope();
        Self {
            agent: state.scope().agent().clone(),
            status: Some(state.status()),
            definition_revision: Some(state.definition().revision()),
            settings_revision: Some(state.settings().revision()),
            permits_task_definition: envelope
                .task_definitions
                .contains(&definition.definition_id),
            permits_operation_class: !definition.operation_class.is_unattended()
                || envelope
                    .operation_classes
                    .contains(&definition.operation_class),
            declares_required_skills: definition.required_skills.iter().all(|skill| {
                envelope
                    .tools
                    .values()
                    .any(|tool| tool.capabilities.contains(skill))
            }),
            permits_team_coordination: envelope
                .coordination_capabilities
                .contains(&AgentCoordinationCapabilityKind::Team),
            admission_refusal: definition
                .operation_class
                .is_unattended()
                .then(|| {
                    state
                        .admission()
                        .map_or(Some(AgentAdmissionRefusal::Missing), |decision| {
                            // The full enforcement point: the decision is
                            // re-derived against the agent definition now in
                            // force, so a republish that dropped a verified
                            // requirement (a policy is not in the envelope) stops
                            // assignment even when the envelope did not widen.
                            decision
                                .admits_definition(
                                    definition.operation_class,
                                    state.definition().definition(),
                                    now,
                                )
                                .err()
                        })
                })
                .flatten(),
            budgets: envelope.budgets,
        }
    }

    /// The facts of an agent that has no durable state at all.
    ///
    /// It is refused for having no state before any of the rest is consulted,
    /// so every other fact is the fail-closed one. Its budgets are never read.
    #[must_use]
    pub fn not_instantiated(agent: AgentId) -> Self {
        Self {
            agent,
            status: None,
            definition_revision: None,
            settings_revision: None,
            permits_task_definition: false,
            permits_operation_class: false,
            declares_required_skills: false,
            permits_team_coordination: false,
            admission_refusal: Some(AgentAdmissionRefusal::Missing),
            budgets: AgentBudgetCeilings::default(),
        }
    }

    /// Whether the agent is terminated (issue #231): no decision about it can
    /// ever succeed. An agent that was never instantiated is not.
    fn agent_terminated(&self) -> bool {
        self.status == Some(AgentLifecycleStatus::Terminated)
    }

    /// Why the decision must refuse this agent, when it must.
    ///
    /// A terminated agent is reported `AgentNotActive`. That is the code a
    /// handoff to it, or a board claim by it, resolves refused under; a task
    /// whose own agent it is is cancelled instead (issue #231).
    #[must_use]
    pub fn refusal(&self) -> Option<(AgentAssignmentRefusalReason, String)> {
        let Some(status) = self.status else {
            return Some((
                AgentAssignmentRefusalReason::AgentNotInstantiated,
                format!("agent {} has no durable state", self.agent),
            ));
        };
        if !status.permits_dispatch() {
            return Some((
                AgentAssignmentRefusalReason::AgentNotActive,
                format!("agent {} is {status}", self.agent),
            ));
        }
        if !self.permits_task_definition {
            return Some((
                AgentAssignmentRefusalReason::TaskDefinitionNotPermitted,
                format!(
                    "agent {} does not declare this task definition in its authority envelope",
                    self.agent
                ),
            ));
        }
        if !self.permits_operation_class {
            return Some((
                AgentAssignmentRefusalReason::OperationClassNotDeclared,
                format!(
                    "agent {} does not declare this task's operation class in its authority envelope",
                    self.agent
                ),
            ));
        }
        if !self.declares_required_skills {
            return Some((
                AgentAssignmentRefusalReason::SkillNotDeclared,
                format!(
                    "agent {} does not declare every skill this task requires",
                    self.agent
                ),
            ));
        }
        if let Some(refusal) = &self.admission_refusal {
            // The fail-closed rule of specification 7.4. It is checked last of
            // the envelope facts and first of nothing: an agent may be
            // instantiated, active, and fully declared, and still not admitted
            // to run unattended.
            return Some((
                AgentAssignmentRefusalReason::NotAdmitted,
                refusal.to_string(),
            ));
        }
        None
    }
}

/// The bounded materialized record of one created task
/// ([specification 9.6](../../../docs/plans/rakka-agent/spec.md)).
///
/// It holds what the next legal transition needs and nothing else: no messages,
/// no observations, no tool payloads, no superseded assignments, no result
/// proposals, no audit events, no memory records. Those are history entries and
/// artifact references.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentTask {
    /// The typed contract.
    pub definition: AgentTaskDefinition,
    /// The bounded input.
    pub input: AgentTaskContent,
    /// The public lifecycle status.
    pub status: AgentTaskStatus,
    /// The collaborative goal this task contributes to.
    pub goal: Option<AgentGoalId>,
    /// Whether it coordinates a finite or continuous goal. Records persisted
    /// before this field load as finite.
    #[serde(default)]
    pub goal_mode: AgentGoalMode,
    /// The goal contract this task coordinates as the goal's root
    /// ([specification 8.1](../../../docs/plans/rakka-agent/spec.md),
    /// [6.3](../../../docs/plans/rakka-agent/spec.md)): the versioned spec and
    /// its status lifecycle, held as a component of the root task's own record
    /// so every goal transition commits in the task's compare-and-set. A child
    /// task carries only the `goal` binding; records persisted before this
    /// field load without a goal record.
    #[serde(default)]
    pub goal_state: Option<Box<AgentGoalState>>,
    /// The wake controller's durable state, once the task coordinates a
    /// continuous goal. Records persisted before this field load with no
    /// controller activity, and a finite task never carries one.
    #[serde(default)]
    pub wake_controller: Option<AgentWakeControllerState>,
    /// The continuous-goal wake this task executes as an epoch of, when it is
    /// one. Its terminal transition owes the epoch result back to the parent
    /// controller under this wake. Records persisted before this field load
    /// without one.
    #[serde(default)]
    pub wake: Option<AgentWakeId>,
    /// The goal evaluation this epoch's run reported, when it reported one
    /// while the epoch was open (issue #293). A later report from the same
    /// open epoch replaces it. The epoch's result carries it to the root,
    /// which decides the goal from it. Only an epoch keeps one, and it is
    /// left out of the record when there is none, so records persisted before
    /// this field load without one and keep their bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch_verdict: Option<Box<crate::evaluation::AgentGoalEvaluationRecord>>,
    /// The task that created it.
    pub parent: Option<AgentTaskId>,
    /// The delegation provenance recorded at creation, when a parent run's
    /// delegation created this task
    /// ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)). Records
    /// persisted before this field load without one.
    #[serde(default)]
    pub delegation: Option<Box<crate::delegation::AgentTaskDelegationProvenance>>,
    /// The agent the task is meant for, when it is agent-owned.
    pub assignee: Option<AgentId>,
    /// The bounded dependency summary.
    pub dependencies: BTreeMap<AgentTaskId, AgentTaskDependency>,
    /// The bounded dependents registry: tasks that registered a dependency
    /// on this one, walked at terminalization to owe each its outcome
    /// notification ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
    /// Records persisted before this field load with none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub dependents: BTreeMap<AgentTaskId, AgentTaskDependentRecord>,
    /// The escrow this task holds and debits every run it assigns from
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// It is a component of the task's own record, so an allocation is debited
    /// in the same compare-and-set as the assignment that carries it. There is
    /// no window in which a run exists holding budget its parent did not debit,
    /// and no second writer that could debit it twice.
    pub escrow: AgentEscrowLedger,
    /// The current assignment, if any.
    pub assignment: Option<AgentTaskAssignment>,
    /// The highest assignment generation the task has decided.
    pub assignment_generation: AgentAssignmentGeneration,
    /// How many assignment generations the task has consumed.
    pub assignments: u32,
    /// How many times the task has started another run after one failed
    /// (issue #254). Records persisted before this field load with zero.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub run_retries: u32,
    /// The generation whose run a top-up refused at its per-run cap while
    /// the task's own ledger still had more, when one was (issue #257). The
    /// run's report says only that its budget ran out, and its escrow, which
    /// held the cap, is gone by the time the task acts on how it ended; this
    /// is what tells the task the run stopped on a per-run limit and not on
    /// the goal's budget, so the goal's policy is never asked and the run is
    /// not let go to wait for a top-up.
    ///
    /// The cap is the smaller of the agent's figure and the one the
    /// deployment's work gate started the run under (issue #305), and
    /// [`Self::cap_stop_bound_by`] says whose it was. Topping the goal up
    /// gives runs no more. Widening the agent helps only where the agent's
    /// figure was the cap: when that says the agent, or both with the
    /// deployment's figure widened too.
    ///
    /// It is tied to the generation, so a later generation never matches it.
    /// It is only ever set where the run's escrow held a cap, and a ledger a
    /// cap has been in is stamped version 3 for good, so a build that does
    /// not know this field refuses the record rather than dropping it.
    /// Records persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_cap_stop: Option<AgentAssignmentGeneration>,
    /// Whose figure the cap that stopped [`Self::agent_cap_stop`]'s run was,
    /// when it was not the agent's alone (issue #305):
    /// [`AgentRunCapBinder::Deployment`] or [`AgentRunCapBinder::Both`], read
    /// from the run's escrow in the dimension it ran out of. A stop at the
    /// agent's own figure stores none, exactly as every stop recorded before
    /// this field, and reads as the agent's
    /// ([`AgentTaskSnapshot::cap_stop_bound_by`]).
    ///
    /// It does not stamp the record. A build that predates it ignores it and
    /// drops it on its next rewrite, and the stop then reads as the agent's.
    /// Records persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap_stop_bound_by: Option<AgentRunCapBinder>,
    /// The latest handoff, when one was recorded
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)); the
    /// chain is history. Records persisted before this field load without
    /// one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<Box<AgentTaskHandoff>>,
    /// How many handoffs the task has recorded over its lifetime.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub handoffs: u32,
    /// The team whose shared board governs this task's assignment, when one
    /// does ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
    /// Creation-time provenance: a task created for a board waits unassigned
    /// until a claim names its assignee. Records persisted before this field
    /// load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<crate::identity::AgentTeamId>,
    /// The latest board claim, when a team drove one; the chain is history.
    /// Records persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_claim: Option<Box<AgentTaskTeamClaim>>,
    /// How many board claims the task has recorded over its lifetime.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub team_claims: u32,
    /// The claim-epoch fence: a team-claim exchange whose epoch is not above
    /// this refuses, so a courier-reordered stale board decision can never
    /// revive a superseded claim. Records persisted before this field load
    /// with the fence at zero.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub team_claim_fence: u64,
    /// Whether the terminal notice to the governing team's board has
    /// settled: the durable once-guard past the journal's bounded
    /// deduplication window. Records persisted before this field load with
    /// it unset — so a pre-slice task that is already terminal owes the
    /// notice once on its next settle pass, deliberately: that is what
    /// closes a board entry left stale from before the exchange existed.
    #[serde(default, skip_serializing_if = "is_false")]
    pub team_terminal_notice_settled: bool,
    /// The latest terminated conversation governed by this task, when one
    /// has reported itself; the chain is history
    /// ([specification 8.11](../../../docs/plans/rakka-agent/spec.md)).
    /// Records persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<Box<AgentTaskConversation>>,
    /// How many conversation-terminal notices the task has *recorded* over
    /// its lifetime — one per notice that took the cell. A redelivery, and a
    /// notice older than the cell already standing, are both accepted
    /// without recording, so neither counts.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub conversations: u32,
    /// The most recent assignment refusal.
    pub last_refusal: Option<AgentAssignmentRefusal>,
    /// The accepted typed result.
    pub accepted_result: Option<Box<AgentAcceptedResult>>,
    /// How many result proposals deterministic rules have refused.
    pub rejection_count: u32,
    /// The most recent rejection decision. Earlier ones are history.
    pub last_rejection: Option<Box<AgentTaskRejection>>,
    /// Fingerprints ([`AgentContentDigest::of_bytes`] values) of rejected
    /// human-submission operation ids, oldest first, bounded by
    /// [`AGENT_TASK_REJECTED_SUBMISSION_ECHO_CAPACITY`]: the durable echo
    /// past the operation log's window, so a replayed rejected submission is
    /// refused without spending the rejection budget twice. Fingerprints —
    /// not full operation ids — because the ring lives inside the bounded
    /// materialized record; a collision merely refuses a fresh submission,
    /// which retries under a new deduplication key. Records persisted before
    /// this field load with none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejected_submissions: Vec<String>,
    /// Why the task reached its terminal status.
    pub terminal_reason: Option<AgentTaskTerminalReason>,
    /// The nonterminal cancellation request the task carries while its
    /// wind-down propagates ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    /// Records persisted before this field load without one.
    #[serde(default)]
    pub cancellation: Option<Box<AgentTaskCancellation>>,
    /// When the creation committed, stamped by the owner that wrote it — never
    /// by the initiator's clock, exactly as
    /// [`crate::choreography::AgentExchangeParticipant::apply`] requires of
    /// every durable timestamp.
    pub created_at: AgentTimestampMillis,
    /// Trace context of the ingress that created the task, held so the
    /// assignment decided in a *later* transition can carry the causal chain
    /// onward ([specification 17.5](../../../docs/plans/rakka-agent/spec.md)).
    /// Observability only, never correctness: a task persisted before this
    /// field decodes to the empty context, and no transition reads it to
    /// decide anything.
    #[serde(default)]
    pub telemetry: AgentTelemetryContext,
}

impl AgentTask {
    /// Whether every dependency permits the task to be worked on.
    #[must_use]
    pub fn dependencies_satisfied(&self) -> bool {
        self.dependencies
            .values()
            .all(AgentTaskDependency::is_satisfied)
    }

    /// Whose cap stopped [`Self::agent_cap_stop`]'s run, as the read surfaces
    /// show it (issue #305): the stored binder, or the agent's where none is
    /// stored, and nothing when no cap stopped a run.
    pub(crate) fn resolved_cap_stop_bound_by(&self) -> Option<AgentRunCapBinder> {
        self.agent_cap_stop
            .map(|_| self.cap_stop_bound_by.unwrap_or(AgentRunCapBinder::Agent))
    }

    /// The dependency that cancels this task, when one does.
    #[must_use]
    pub fn cancelling_dependency(&self) -> Option<&AgentTaskDependency> {
        self.dependencies
            .values()
            .find(|dependency| dependency.cancels_dependent())
    }

    /// Whether the task is waiting for an agent assignment decision.
    ///
    /// A goal-bearing root only assigns while its goal permits work: a
    /// `Proposed` goal spends nothing until activated, and a parked goal
    /// spends nothing until resumed
    /// ([specification 8.1](../../../docs/plans/rakka-agent/spec.md)).
    /// A requested cancellation fences the next generation the same way
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)):
    /// acceptance of the request immediately stops new dispatch.
    #[must_use]
    pub fn awaits_assignment(&self) -> bool {
        self.definition.is_agent_owned()
            && self.status.is_assignable()
            && self.assignment.is_none()
            && self.cancellation.is_none()
            && self.dependencies_satisfied()
            && self
                .goal_state
                .as_ref()
                .is_none_or(|goal| goal.status().permits_work())
    }

    /// Serialized size of the materialized record, in bytes.
    ///
    /// This is what [`AGENT_TASK_MATERIALIZED_MAX_BYTES`] bounds, and what
    /// scenario 55 asserts stays inside its limit however long the task runs.
    #[must_use]
    pub fn materialized_size_bytes(&self) -> usize {
        serde_json::to_vec(self)
            .map(|bytes| bytes.len())
            .unwrap_or(0)
    }

    /// Rejects a record that exceeds its bounds, keeping `reserve` bytes below
    /// the materialized maximum.
    ///
    /// Admission-time transitions — creation and dependency declaration — pass
    /// [`AGENT_TASK_STATE_GROWTH_RESERVE_BYTES`], so every record they admit
    /// still has room for the assignment, refusal, rejection, and terminal
    /// reason its lifecycle may add; the transitions that add exactly that
    /// reserved growth pass zero.
    fn check_bounds(&self, reserve: usize) -> AgentTaskResult<()> {
        if self.dependencies.len() > self.definition.limits.max_dependencies {
            return Err(AgentTaskError::DependencyLimitExceeded {
                maximum: self.definition.limits.max_dependencies,
            });
        }
        let bytes = self.materialized_size_bytes();
        let maximum = AGENT_TASK_MATERIALIZED_MAX_BYTES.saturating_sub(reserve);
        if bytes > maximum {
            return Err(AgentTaskError::MaterializedStateTooLarge { bytes, maximum });
        }
        Ok(())
    }
}

/// The `skip_serializing_if` predicate of the task's handoff counter: a task
/// that never handed off serializes byte-identically to one persisted before
/// the field existed.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

/// The `skip_serializing_if` predicate of the task's claim fence: a task no
/// board ever touched serializes byte-identically to one persisted before
/// the field existed.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// The `skip_serializing_if` predicate of the dependency settled markers: an
/// unsettled record serializes byte-identically to one persisted before the
/// field existed.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn is_false(value: &bool) -> bool {
    !*value
}

/// How a human submission's validation decided
/// ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskSubmissionDisposition {
    /// The submission passed every deterministic rule; the task completed.
    Accepted,
    /// A deterministic rule refused the submission; the rejection is a
    /// durable decision.
    Rejected,
}

impl AgentTaskSubmissionDisposition {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
        }
    }
}

/// The bounded summary of one human submission's validation decision,
/// carried on the [`AgentTaskOutcome`] of the transition that decided it.
///
/// A summary, never the content: the outcome rides the operation log inside
/// the bounded materialized record, so it carries codes, counts, and the
/// digest — the accepted content itself lives on the task's accepted-result
/// cell, and rejected content is never retained at all.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskSubmissionDecision {
    /// Whether the submission was accepted or rejected.
    pub disposition: AgentTaskSubmissionDisposition,
    /// The rejection cause code, when rejected.
    pub code: Option<String>,
    /// Bounded sanitized feedback, when rejected.
    pub feedback: String,
    /// How many further submissions the task will still consider. On a
    /// rejected decision, zero means this rejection exhausted the budget and
    /// the task failed.
    pub remaining_attempts: u32,
    /// The fingerprint of the decided content.
    pub digest: AgentContentDigest,
}

/// What a command transition attaches to its recorded [`AgentTaskOutcome`]
/// beyond the state-derived fields.
///
/// The attachment rides the outcome into the operation log, so a duplicate
/// reply inside the window answers with the very decision the original
/// transition carried.
struct AgentTaskOutcomeExtras {
    wake: Option<AgentWakeOutcome>,
    submission: Option<Box<AgentTaskSubmissionDecision>>,
}

impl AgentTaskOutcomeExtras {
    const NONE: Self = Self {
        wake: None,
        submission: None,
    };

    fn wake(wake: AgentWakeOutcome) -> Self {
        Self {
            wake: Some(wake),
            submission: None,
        }
    }

    fn submission(decision: AgentTaskSubmissionDecision) -> Self {
        Self {
            wake: None,
            submission: Some(Box::new(decision)),
        }
    }
}

/// The compact result of one accepted task transition.
///
/// A replayed operation returns this again rather than transitioning twice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskOutcome {
    /// The task's status after the transition.
    pub status: AgentTaskStatus,
    /// The assignment generation in force.
    pub assignment_generation: AgentAssignmentGeneration,
    /// The assigned agent, when the task has one.
    pub agent: Option<AgentId>,
    /// The run serving the current assignment, when the task has one.
    pub run: Option<AgentRunId>,
    /// How many result rejections the task has recorded.
    pub rejection_count: u32,
    /// Whether every dependency permits the task to be worked on.
    pub dependencies_satisfied: bool,
    /// What a wake transition recorded, when this outcome answers one.
    /// Outcomes persisted before this field load with no wake record.
    #[serde(default)]
    pub wake: Option<AgentWakeOutcome>,
    /// The goal contract's status, when this task coordinates one. Outcomes
    /// persisted before this field load without it.
    #[serde(default)]
    pub goal: Option<AgentGoalOutcome>,
    /// The human submission decision this outcome answers, when it answers
    /// one ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
    /// Outcomes persisted before this field load without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<Box<AgentTaskSubmissionDecision>>,
}

/// Bounded log of resolved operation ids and the outcome each produced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AgentTaskOperationLog {
    entries: VecDeque<AgentTaskOperationLogEntry>,
}

impl AgentTaskOperationLog {
    /// The outcome a previously applied operation produced, if it is still in
    /// the window.
    #[must_use]
    pub fn outcome(&self, operation_id: &AgentOperationId) -> Option<&AgentTaskOutcome> {
        self.entries
            .iter()
            .find(|entry| &entry.operation_id == operation_id)
            .map(|entry| &entry.outcome)
    }

    /// How many operations are remembered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no operation is remembered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn record(&mut self, operation_id: AgentOperationId, outcome: AgentTaskOutcome) {
        self.entries.push_back(AgentTaskOperationLogEntry {
            operation_id,
            outcome,
        });
        while self.entries.len() > AGENT_TASK_OPERATION_LOG_CAPACITY {
            self.entries.pop_front();
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct AgentTaskOperationLogEntry {
    operation_id: AgentOperationId,
    outcome: AgentTaskOutcome,
}

/// The durable state of one typed-task entity.
///
/// It is the task's materialized record, the history it owes its sink, the
/// operations it has resolved, and the exchange journal the choreography
/// substrate writes — all in one compare-and-set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentTaskState {
    schema_version: StateSchemaVersion,
    scope: AgentTaskScope,
    task: Option<AgentTask>,
    applied_operations: AgentTaskOperationLog,
    /// The decisions the task committed, kept past the operation window. A
    /// record written before the ledger existed decodes with an empty one, and
    /// an empty one is omitted, so a task that never decided encodes as before.
    #[serde(default, skip_serializing_if = "AgentDecisionLedger::is_empty")]
    decision_ledger: AgentDecisionLedger<AgentTaskOutcome>,
    pending_history: Vec<AgentTaskHistoryEntry>,
    next_history_sequence: AgentTaskHistorySequence,
    journal: AgentExchangeJournal,
    updated_at: AgentTimestampMillis,
}

impl AgentTaskState {
    /// The state of a task that has never been created.
    #[must_use]
    pub fn uncreated(scope: AgentTaskScope, now: AgentTimestampMillis) -> Self {
        Self {
            schema_version: INITIAL_AGENT_TASK_STATE_SCHEMA_VERSION,
            scope,
            task: None,
            applied_operations: AgentTaskOperationLog::default(),
            decision_ledger: AgentDecisionLedger::default(),
            pending_history: Vec::new(),
            next_history_sequence: AgentTaskHistorySequence::FIRST,
            journal: AgentExchangeJournal::new(),
            updated_at: now,
        }
    }

    /// The scope this state belongs to.
    #[must_use]
    pub const fn scope(&self) -> &AgentTaskScope {
        &self.scope
    }

    /// The tenant boundary of this task.
    #[must_use]
    pub const fn tenant(&self) -> &TenantId {
        self.scope.tenant()
    }

    /// The materialized task, once it has been created.
    #[must_use]
    pub const fn task(&self) -> Option<&AgentTask> {
        self.task.as_ref()
    }

    /// Whether the task has been created.
    #[must_use]
    pub const fn is_created(&self) -> bool {
        self.task.is_some()
    }

    /// The task's public status, once it has been created.
    #[must_use]
    pub fn status(&self) -> Option<AgentTaskStatus> {
        self.task.as_ref().map(|task| task.status)
    }

    /// The bounded log of resolved operations.
    #[must_use]
    pub const fn applied_operations(&self) -> &AgentTaskOperationLog {
        &self.applied_operations
    }

    /// The decisions the task committed, which answer a replay `Duplicate`
    /// after the operation window has moved past it.
    #[must_use]
    pub const fn decision_ledger(&self) -> &AgentDecisionLedger<AgentTaskOutcome> {
        &self.decision_ledger
    }

    /// The history entries the task owes its sink.
    #[must_use]
    pub fn pending_history(&self) -> &[AgentTaskHistoryEntry] {
        &self.pending_history
    }

    /// The time of the last accepted transition.
    ///
    /// A transition of *this task* — its status, assignment, result, goal,
    /// or ledger. A record it keeps about another entity, such as the
    /// conversation provenance cell, changes the record without advancing
    /// this clock, because the unclaimed-expiry horizon runs on it and must
    /// measure how long the task has waited rather than how recently
    /// anything touched it.
    #[must_use]
    pub const fn updated_at(&self) -> AgentTimestampMillis {
        self.updated_at
    }

    /// The outcome an already-applied operation produced: from the window,
    /// or, once the window has moved past a decision, from the decision
    /// ledger.
    fn replayed_outcome(&self, operation_id: &AgentOperationId) -> Option<&AgentTaskOutcome> {
        self.applied_operations
            .outcome(operation_id)
            .or_else(|| self.decision_ledger.outcome(operation_id))
    }

    /// The compact outcome describing the current state.
    #[must_use]
    pub fn outcome(&self) -> AgentTaskOutcome {
        let Some(task) = &self.task else {
            return AgentTaskOutcome {
                status: AgentTaskStatus::Created,
                assignment_generation: AgentAssignmentGeneration::UNASSIGNED,
                agent: None,
                run: None,
                rejection_count: 0,
                dependencies_satisfied: true,
                wake: None,
                goal: None,
                submission: None,
            };
        };
        AgentTaskOutcome {
            status: task.status,
            assignment_generation: task.assignment_generation,
            agent: task
                .assignment
                .as_ref()
                .map(|assignment| assignment.agent.clone()),
            run: task
                .assignment
                .as_ref()
                .map(|assignment| assignment.run.clone()),
            rejection_count: task.rejection_count,
            dependencies_satisfied: task.dependencies_satisfied(),
            wake: None,
            goal: task.goal_state.as_deref().map(|goal| AgentGoalOutcome {
                status: goal.status(),
                status_revision: goal.status_revision(),
            }),
            submission: None,
        }
    }

    /// A bounded, credential-free projection of this state.
    #[must_use]
    pub fn snapshot(&self) -> Option<AgentTaskSnapshot> {
        let task = self.task.as_ref()?;
        Some(AgentTaskSnapshot {
            scope: self.scope.clone(),
            definition_id: task.definition.definition_id.clone(),
            definition_version: task.definition.version,
            status: task.status,
            goal: task.goal.clone(),
            parent: task.parent.clone(),
            delegation: task.delegation.clone(),
            handoff: task.handoff.clone(),
            handoffs: task.handoffs,
            team: task.team.clone(),
            team_claim: task.team_claim.clone(),
            team_claims: task.team_claims,
            team_terminal_notice_settled: task.team_terminal_notice_settled,
            conversation: task.conversation.clone(),
            conversations: task.conversations,
            assignment: task.assignment.clone(),
            assignment_generation: task.assignment_generation,
            dependencies: task.dependencies.values().cloned().collect(),
            dependencies_satisfied: task.dependencies_satisfied(),
            rejection_count: task.rejection_count,
            last_rejection: task.last_rejection.clone(),
            last_refusal: task.last_refusal.clone(),
            accepted_result: task.accepted_result.clone(),
            terminal_reason: task.terminal_reason.clone(),
            agent_cap_stop: task.agent_cap_stop,
            cap_stop_bound_by: task.resolved_cap_stop_bound_by(),
            cancellation: task.cancellation.clone(),
            outstanding_escrow: task.escrow.outstanding().count(),
            history_entries: self.next_history_sequence.get().saturating_sub(1),
            updated_at: self.updated_at,
            wake: task.goal_mode.continuous().map(|spec| {
                let controller = task.wake_controller.as_ref();
                AgentWakeStatusView {
                    schedule_revision: spec.schedule_revision,
                    policy_revision: spec.wake_policy.revision(),
                    active: controller
                        .map(|state| {
                            state
                                .active()
                                .iter()
                                .map(|active| active.binding().wake_id().clone())
                                .collect()
                        })
                        .unwrap_or_default(),
                    pending: controller
                        .map(|state| {
                            state
                                .pending()
                                .iter()
                                .map(|binding| binding.wake_id().clone())
                                .collect()
                        })
                        .unwrap_or_default(),
                    last_admitted: controller.and_then(|state| state.last_admitted().cloned()),
                    last_admitted_at: controller
                        .and_then(AgentWakeControllerState::last_admitted_at),
                    counters: controller
                        .map(|state| *state.counters())
                        .unwrap_or_default(),
                    window: controller.and_then(|state| state.window().copied()),
                    lifecycle: controller.map(|state| state.lifecycle().clone()),
                    epochs: controller
                        .map(|state| {
                            state
                                .active()
                                .iter()
                                .filter_map(|active| active.epoch().cloned())
                                .collect()
                        })
                        .unwrap_or_default(),
                }
            }),
            goal_state: task.goal_state.as_ref().map(|goal| AgentGoalStatusView {
                status: goal.status(),
                status_revision: goal.status_revision(),
                spec_revision: goal.spec().revision(),
                criteria_revision: goal.spec().spec().criteria.revision,
                evaluator: goal.spec().spec().evaluator.clone(),
                wait: goal.wait().cloned(),
                terminal: goal.terminal().map(|decision| decision.reason.clone()),
                coordinator: task
                    .assignment
                    .as_ref()
                    .map(|assignment| assignment.run.clone()),
                activated_at: goal.activated_at(),
                decided_at: goal.decided_at(),
            }),
        })
    }

    /// How many further history entries the task may record before its outbox is
    /// full.
    #[must_use]
    pub fn history_headroom(&self) -> usize {
        AGENT_TASK_PENDING_HISTORY_CAPACITY.saturating_sub(self.pending_history.len())
    }

    /// Records one history entry the task now owes its sink.
    ///
    /// It cannot drop an entry, because dropping one would silently lose audit
    /// history. It cannot fail either, and it does not have to: the entity
    /// guarantees [`AGENT_TASK_MAX_HISTORY_PER_TRANSITION`] entries of headroom
    /// before it runs any transition, and no transition records more than that.
    /// A backlog is refused at the entity's door — where the exchange can still be
    /// re-driven — rather than in here, where the only ways out would be losing an
    /// entry or turning a transient sink failure into a durable decision.
    fn record_history(
        &mut self,
        build: impl FnOnce(AgentTaskHistorySequence) -> AgentTaskHistoryEntry,
    ) {
        let sequence = self.next_history_sequence;
        self.next_history_sequence = sequence.next();
        self.pending_history.push(build(sequence));
    }

    /// Drops the entries a flush has durably appended.
    fn clear_flushed_history(&mut self, flushed: &[AgentTaskHistorySequence]) {
        self.pending_history
            .retain(|entry| !flushed.contains(&entry.sequence));
    }

    fn task_mut(&mut self) -> AgentTaskResult<&mut AgentTask> {
        self.task
            .as_mut()
            .ok_or_else(|| AgentTaskError::NotCreated {
                scope: self.scope.clone(),
            })
    }
}

impl AgentExchangeState for AgentTaskState {
    fn exchange_journal(&self) -> &AgentExchangeJournal {
        &self.journal
    }

    fn exchange_journal_mut(&mut self) -> &mut AgentExchangeJournal {
        &mut self.journal
    }

    fn check_schema(&self, policy: &AgentSchemaPolicy) -> Result<(), AgentSchemaError> {
        policy.check_record(self)?;
        if let Some(task) = &self.task {
            policy.check_record(&task.definition)?;
            // The ledger is rewritten by every assignment, settlement, and
            // return; a version this binary cannot see is a field the next
            // compare-and-set would erase.
            policy.check_record(&task.escrow)?;
            if let Some(spec) = task.goal_mode.continuous() {
                policy.check_record(&spec.wake_policy)?;
            }
            if let Some(goal) = &task.goal_state {
                policy.check_record(goal.spec())?;
            }
        }
        for entry in &self.pending_history {
            policy.check_record(entry)?;
        }
        Ok(())
    }
}

impl VersionedAgentRecord for AgentTaskState {
    const RECORD_KIND: AgentRecordKind = AgentRecordKind::TaskState;

    fn schema_version(&self) -> StateSchemaVersion {
        self.schema_version
    }
}

/// A bounded, credential-free projection of one task's durable state.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentTaskSnapshot {
    /// The task's scope.
    pub scope: AgentTaskScope,
    /// Its definition identity.
    pub definition_id: AgentTaskDefinitionId,
    /// The revision of that definition.
    pub definition_version: AgentRevisionNumber,
    /// Its public lifecycle status.
    pub status: AgentTaskStatus,
    /// The goal it contributes to.
    pub goal: Option<AgentGoalId>,
    /// The task that created it.
    pub parent: Option<AgentTaskId>,
    /// The delegation provenance recorded at creation, when a delegation
    /// created it. Snapshots persisted before this field load without one.
    #[serde(default)]
    pub delegation: Option<Box<crate::delegation::AgentTaskDelegationProvenance>>,
    /// The latest handoff, when one was recorded
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    /// Snapshots persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<Box<AgentTaskHandoff>>,
    /// How many handoffs the task has recorded over its lifetime.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub handoffs: u32,
    /// The team whose shared board governs the assignment, when one does
    /// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
    /// Snapshots persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<crate::identity::AgentTeamId>,
    /// The latest board claim, when a team drove one. Snapshots persisted
    /// before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_claim: Option<Box<AgentTaskTeamClaim>>,
    /// How many board claims the task has recorded over its lifetime.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub team_claims: u32,
    /// Whether the terminal notice to the governing team's board has
    /// settled. Snapshots persisted before this field load with it unset.
    #[serde(default, skip_serializing_if = "is_false")]
    pub team_terminal_notice_settled: bool,
    /// The latest terminated conversation governed by this task, when one
    /// has reported itself ([specification 8.11](../../../docs/plans/rakka-agent/spec.md)).
    /// Snapshots persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation: Option<Box<AgentTaskConversation>>,
    /// How many conversation-terminal notices the task has *recorded* over
    /// its lifetime — one per notice that took the cell. A redelivery, and a
    /// notice older than the cell already standing, are both accepted
    /// without recording, so neither counts.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub conversations: u32,
    /// Its current assignment.
    pub assignment: Option<AgentTaskAssignment>,
    /// The highest assignment generation it has decided.
    pub assignment_generation: AgentAssignmentGeneration,
    /// Its bounded dependency summary.
    pub dependencies: Vec<AgentTaskDependency>,
    /// Whether every dependency permits the task to be worked on.
    pub dependencies_satisfied: bool,
    /// How many result proposals its rules have refused.
    pub rejection_count: u32,
    /// The most recent rejection decision.
    pub last_rejection: Option<Box<AgentTaskRejection>>,
    /// The most recent assignment refusal.
    pub last_refusal: Option<AgentAssignmentRefusal>,
    /// Its accepted typed result.
    pub accepted_result: Option<Box<AgentAcceptedResult>>,
    /// Why it reached its terminal status.
    pub terminal_reason: Option<AgentTaskTerminalReason>,
    /// The generation whose run a per-run budget cap stopped while the
    /// task's own ledger still had more ([`AgentTask::agent_cap_stop`], issue
    /// #257).
    ///
    /// A run stopped here ran out of what one run is allowed, not of the
    /// goal's budget, so topping the goal up gives runs no more.
    /// [`Self::cap_stop_bound_by`] says whose cap it was, and widening the
    /// agent helps only when that says the agent, or both with the
    /// deployment's figure widened too. The run of that generation carries the
    /// dimension and the limit in its own terminal reason, unless something
    /// else, such as a time limit or a cancellation, ended it first. Snapshots
    /// persisted before this field load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_cap_stop: Option<AgentAssignmentGeneration>,
    /// Whose figure the cap that stopped [`Self::agent_cap_stop`]'s run was
    /// (issue #305): the agent's, the deployment's work gate's, or both,
    /// when they were equal. A build with issue #305 sets it whenever it sets
    /// `agent_cap_stop`. `None` beside a set `agent_cap_stop` reads as the
    /// agent's: a stop recorded before issue #305, or a reply from a replica
    /// that predates it, carries none. Snapshots persisted before this field
    /// load without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cap_stop_bound_by: Option<AgentRunCapBinder>,
    /// The nonterminal cancellation request it carries while its wind-down
    /// propagates ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
    /// Snapshots persisted before this field load without one.
    #[serde(default)]
    pub cancellation: Option<Box<AgentTaskCancellation>>,
    /// How many escrow children the task still holds open: every live
    /// generation and admitted epoch opens one at the transition that decided
    /// it, and it closes only when that child's run settles and returns.
    ///
    /// This is the finalization gate a requested cancellation waits on
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)) — and it
    /// is the reason the count is projected rather than inferred from
    /// [`Self::assignment`]: a continuous root between epoch assignments holds
    /// no assignment while its admitted epochs are still executing.
    /// Snapshots persisted before this field load as zero.
    #[serde(default)]
    pub outstanding_escrow: usize,
    /// How many history entries it has produced. The entries themselves are
    /// read through [`AgentTaskHistoryStore::read`].
    pub history_entries: u64,
    /// The time of its last accepted transition.
    pub updated_at: AgentTimestampMillis,
    /// The continuous goal's wake state, when the task coordinates one.
    /// Snapshots persisted before this field load without it.
    #[serde(default)]
    pub wake: Option<AgentWakeStatusView>,
    /// The goal contract's status, when this task is the goal's root
    /// coordinator. Snapshots persisted before this field load without it.
    #[serde(default)]
    pub goal_state: Option<AgentGoalStatusView>,
}

/// Loads one task's durable state without waking its entity.
///
/// This is the authoritative point read of
/// [specification 17.18](../../../docs/plans/rakka-agent/spec.md): it is correct
/// while the task is passivated and while telemetry is unavailable, because it
/// reads the same record the entity transitions. The schema check applies here
/// too, so a stale reader fails closed rather than projecting a record it cannot
/// interpret.
pub async fn load_agent_task_state<Store>(
    store: &Store,
    scope: &AgentTaskScope,
    policy: &AgentSchemaPolicy,
) -> AgentTaskResult<Option<AgentTaskState>>
where
    Store: DurableStateStore<AgentTaskState>,
{
    let Some(record) = store.load(&scope.persistence_id()).await? else {
        return Ok(None);
    };
    record.state.check_schema(policy)?;
    Ok(Some(record.state))
}

/// Derives the run that serves one assignment generation.
///
/// The identity is *derived*, not generated, so replaying an assignment resolves
/// to the same run rather than creating a second one — which is what
/// "deduplicated by task id + assignment generation"
/// ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)) requires of
/// the run-creation command. The derivation cannot exceed the identity bound
/// for a task the entity admitted: creation caps an agent-owned task's id at
/// [`AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH`], which reserves room for the
/// longest possible suffix.
pub fn run_id_for_assignment(
    task: &AgentTaskId,
    generation: AgentAssignmentGeneration,
) -> Result<AgentRunId, AgentIdentityError> {
    AgentRunId::new(format!("{task}-gen-{generation}"))
}

/// Derives the stable operation id of one assignment's run-creation command.
pub fn assignment_operation_id(
    scope: &AgentTaskScope,
    generation: AgentAssignmentGeneration,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::RunCreation,
        [
            scope.tenant().as_str(),
            scope.task().as_str(),
            &generation.to_string(),
        ],
    )
}

/// Derives the stable operation id of the one run-cancel exchange a task ever
/// owes one assignment generation to wind its run down. Asking an ended run
/// how it ended has its own id, [`run_outcome_operation_id`].
///
/// Pure over `(scope, generation)`: the cancellation marker is absorbing and
/// a generation is assigned at most one run, so one logical request exists
/// per generation, ever, and every re-drive after any loss owes the identical
/// operation ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
pub fn run_cancel_operation_id(
    scope: &AgentTaskScope,
    generation: AgentAssignmentGeneration,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::Cancellation,
        [
            scope.tenant().as_str(),
            scope.task().as_str(),
            "run-cancel",
            &generation.to_string(),
        ],
    )
}

/// Derives the stable operation id of the one exchange a task sends its ended
/// run to ask how it ended (issue #254).
///
/// Pure over `(scope, generation)`, and distinct from
/// [`run_cancel_operation_id`]: the two asks are different logical requests.
pub fn run_outcome_operation_id(
    scope: &AgentTaskScope,
    generation: AgentAssignmentGeneration,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::Cancellation,
        [
            scope.tenant().as_str(),
            scope.task().as_str(),
            "run-outcome",
            &generation.to_string(),
        ],
    )
}

/// Derives the stable operation id of one authenticated human-result
/// submission ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
///
/// Pure over `(tenant, task, discriminator)`: a retried submission re-derives
/// the identical operation and converges on the original decision — a
/// recorded rejection included — while a corrected resubmission after a
/// rejection carries a new discriminator and is a new logical operation.
pub fn human_result_operation_id(
    tenant: &TenantId,
    task: &AgentTaskId,
    discriminator: &str,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::ResultSubmission,
        [tenant.as_str(), task.as_str(), discriminator],
    )
}

/// Derives the stable operation id of the one dependency registration a
/// dependent ever owes one upstream.
///
/// Pure over `(tenant, upstream, dependent)`: an edge's policy is immutable
/// once declared — a conflicting redeclaration fails closed — so one logical
/// registration exists per edge, ever, and every re-drive after any loss
/// owes the identical operation.
pub fn dependency_registration_operation_id(
    tenant: &TenantId,
    upstream: &AgentTaskId,
    dependent: &AgentTaskId,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::DependencyRegistration,
        [tenant.as_str(), upstream.as_str(), dependent.as_str()],
    )
}

/// Derives the stable operation id of the one dependency-outcome
/// notification an upstream ever owes one registered dependent.
///
/// Pure over `(tenant, upstream, dependent)`: a dependency resolves exactly
/// once — a conflicting second outcome fails closed as a conflict, never a
/// correction — so one logical notification exists per edge, ever.
pub fn dependency_outcome_operation_id(
    tenant: &TenantId,
    upstream: &AgentTaskId,
    dependent: &AgentTaskId,
) -> Result<AgentOperationId, AgentIdentityError> {
    AgentOperationId::new(
        AgentOperationKind::DependencyOutcome,
        [tenant.as_str(), upstream.as_str(), dependent.as_str()],
    )
}

/// The granted delegation ceilings min-narrowed to the definition's own
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md): parent and
/// definition ceilings enforce at allocation and admission time). `None` on
/// either side is the unbounded identity.
fn narrowed_delegation_budget(
    granted: Option<AgentGoalDelegationBudget>,
    definition: Option<AgentGoalDelegationBudget>,
) -> Option<AgentGoalDelegationBudget> {
    match (granted, definition) {
        (Some(granted), Some(definition)) => Some(granted.narrowed_to(&definition)),
        (granted, definition) => granted.or(definition),
    }
}

/// The delegation authority one assignment carries to its run.
///
/// A goal-bearing root projects its spec's skill and tool narrowing, its
/// delegation ceilings, and its deadline; a delegated child projects its own
/// creation provenance — the full ancestor chain including the delegation
/// that created it, at the depth the parent recorded, with the ancestor-agent
/// chain extended by the delegating parent's own agent so the run's cycle
/// check sees the whole chain. Either way the ceilings are min-narrowed to
/// the task definition's own, which is the cap no provenance can escape. A
/// task that is neither — an epoch task, or a plain agent-owned task —
/// carries no goal narrowing and no chain, but still carries its
/// definition's own ceilings when the definition declares any: without an
/// envelope the delegation door would enforce nothing for these runs.
///
/// A handoff that was not refused then narrows the communal grant to what
/// the catalog states for the target, for every one of those shapes. A task
/// that had no envelope gets a root one for that purpose, which carries the
/// two grants and narrows nothing else.
fn delegation_envelope_for(
    task: &AgentTask,
) -> Option<Box<crate::delegation::AgentRunDelegationEnvelope>> {
    let mut envelope = delegation_envelope_base(task);
    // The handoff post-step ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)):
    // a transfer preserves the task's own lineage, depth, and narrowing —
    // the same task is the same node in the tree, so no fourth branch — but
    // the target's communal grant is the task's own statement intersected
    // with what the catalog explicitly delegates to that target, so a
    // handoff can never widen communal access. Ancestors deliberately do not
    // gain the source agent: the chains stay parallel to the lineage, and
    // returning a task to a previous agent is bounded by the handoff limit,
    // not refused structurally.
    if let Some(handoff) = task
        .handoff
        .as_deref()
        .filter(|handoff| !matches!(handoff.status, AgentTaskHandoffStatus::Refused { .. }))
    {
        // A task with no base envelope is a plain or epoch task: a root with
        // no statement of its own. It is given the default envelope here, so
        // that the catalog's statement becomes the target's grant for it as
        // for every other task. Without that the step had nothing to narrow,
        // and the target read and appended under its own agent's whole
        // grant, whatever the catalog stated (issue #142). The default
        // envelope narrows nothing else: no skill, tool, workflow or
        // environment set, no ceiling, no lineage, depth zero, no deadline.
        // A refused transfer never reaches here, so the restored source
        // keeps no envelope.
        let env = envelope.get_or_insert_with(Default::default);
        // The delegation door's own rule, shared with it: a statement the
        // task holds is intersected; a chain without one cannot prove what
        // it may pass on and grants nothing; at the root the definition
        // envelope still bounds everything, and the catalog's explicit
        // statement becomes the grant. Read capabilities ride the same rule
        // as knowledge spaces.
        let has_lineage = !env.lineage.is_empty();
        env.knowledge_spaces = Some(crate::delegation::delegated_grant(
            &handoff.knowledge_spaces,
            env.knowledge_spaces.as_ref(),
            has_lineage,
        ));
        env.read_capabilities = Some(crate::delegation::delegated_grant(
            &handoff.read_capabilities,
            env.read_capabilities.as_ref(),
            has_lineage,
        ));
    }
    envelope
}

/// The base envelope of [`delegation_envelope_for`]: the three creation-shape
/// arms, before the handoff post-step.
fn delegation_envelope_base(
    task: &AgentTask,
) -> Option<Box<crate::delegation::AgentRunDelegationEnvelope>> {
    if let Some(goal_state) = task.goal_state.as_deref() {
        let spec = goal_state.spec().spec();
        return Some(Box::new(crate::delegation::AgentRunDelegationEnvelope {
            allowed_skills: spec.allowed_skills.clone(),
            allowed_tools: spec.allowed_tools.clone(),
            allowed_workflows: spec.allowed_workflows.clone(),
            budget: narrowed_delegation_budget(spec.delegation, task.definition.delegation),
            lineage: Vec::new(),
            ancestors: Vec::new(),
            depth: 0,
            deadline: spec.deadline,
            fan_in: spec.fan_in,
            environments: spec.environments.clone(),
            // The goal spec's set has no declaredness of its own — empty
            // means no goal narrowing, so the root's grant statement is the
            // set when one exists and no statement otherwise.
            knowledge_spaces: (!spec.knowledge_spaces.is_empty())
                .then(|| spec.knowledge_spaces.clone()),
            // A goal specification states no read capability: no statement,
            // and the definition and setup envelopes govern the root's reads.
            read_capabilities: None,
        }));
    }
    if let Some(provenance) = task.delegation.as_deref() {
        let mut lineage = provenance.lineage.clone();
        lineage.push(provenance.delegation.clone());
        // The ancestry stays parallel to the lineage: the delegating parent
        // committed `provenance.delegation`, so its agent closes the chain.
        // A provenance whose own ancestry predates the field carries lineage
        // without agents; the envelope then carries the same gap, and the
        // run's cycle check refuses to extend it rather than trusting it.
        let mut ancestors = provenance.ancestors.clone();
        if !ancestors.is_empty() || provenance.lineage.is_empty() {
            ancestors.push(provenance.parent_run.agent().clone());
        }
        return Some(Box::new(crate::delegation::AgentRunDelegationEnvelope {
            allowed_skills: BTreeSet::new(),
            allowed_tools: BTreeSet::new(),
            allowed_workflows: BTreeSet::new(),
            budget: narrowed_delegation_budget(provenance.budget, task.definition.delegation),
            lineage,
            ancestors,
            depth: provenance.depth,
            deadline: provenance.deadline,
            // A delegated child's own fan-out groups open under its wiring's
            // default: the parent's policy governs the parent's group, not
            // the child's.
            fan_in: None,
            environments: provenance.environments.clone(),
            // A delegated child's grant statement is always explicit: the
            // provenance's set, which decodes empty — no communal access —
            // for a chain recorded before the field existed.
            knowledge_spaces: Some(provenance.knowledge_spaces.clone()),
            // The same explicit statement for reads: the provenance's set,
            // empty for a chain recorded before the field existed.
            read_capabilities: Some(provenance.read_capabilities.clone()),
        }));
    }
    // The definition is the cap no creation shape escapes: a run with no
    // envelope at all would enforce no depth, fan-out, or concurrency
    // ceiling at its delegation door. Root position — no chain, no
    // narrowing, no deadline — and its fan-out groups open under the
    // wiring's default.
    task.definition.delegation.map(|ceilings| {
        Box::new(crate::delegation::AgentRunDelegationEnvelope {
            allowed_skills: BTreeSet::new(),
            allowed_tools: BTreeSet::new(),
            allowed_workflows: BTreeSet::new(),
            budget: Some(ceilings),
            lineage: Vec::new(),
            ancestors: Vec::new(),
            depth: 0,
            deadline: None,
            fan_in: None,
            environments: BTreeSet::new(),
            // A plain or epoch task carries no goal scope and no chain: no
            // grant statement, and the definition envelope governs.
            knowledge_spaces: None,
            read_capabilities: None,
        })
    })
}

/// Creates the task, or fails closed.
///
/// It is the one transition both creation paths reach: the ingress
/// [`AgentTaskEntityCommand::Create`] and the delegating run's
/// [`AgentExchangeKind::Creation`] exchange.
fn create_task(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    creation: AgentTaskCreation,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentTaskOutcome> {
    if state.task.is_some() {
        // The domain fence. A replay inside the deduplication window never
        // reaches here, and one that has aged out of it is still refused.
        return Err(AgentTaskError::AlreadyCreated {
            scope: state.scope.clone(),
        });
    }

    // The definition's fields are public, so its bounded invariants cannot be
    // assumed from construction; they are re-checked before anything is
    // persisted.
    creation.definition.validate()?;
    creation.input.validate()?;
    if let Some(provenance) = creation.delegation.as_deref() {
        provenance
            .validate()
            .map_err(|error| AgentTaskError::DelegationProvenanceInvalid {
                message: error.to_string(),
            })?;
        // A delegated child lives in its parent's tenant: the delegating
        // executor always creates the child under the parent run's tenant,
        // so a provenance naming a foreign one is a forgery or a
        // misrouting — refused, never recorded for the enforcement slices
        // to trust.
        if provenance.parent_run.tenant() != state.scope.tenant() {
            return Err(AgentTaskError::DelegationProvenanceInvalid {
                message: format!(
                    "the provenance names a parent run in tenant {}, but the task is created in \
                     tenant {}",
                    provenance.parent_run.tenant(),
                    state.scope.tenant()
                ),
            });
        }
        // A delegated child cannot institute a goal of its own: a goal record
        // would win the run's delegation envelope and re-root the chain —
        // empty lineage, empty ancestors, depth zero — so the ceilings and
        // the cycle set the parent committed would vanish from every door
        // check. One creation shape carries one authority chain.
        if creation.goal_spec.is_some() {
            return Err(AgentTaskError::DelegationProvenanceInvalid {
                message: "a creation carrying delegation provenance cannot also carry a goal \
                          spec: a delegated child contributes to its parent's goal and may not \
                          re-root the delegation chain"
                    .to_string(),
            });
        }
    }

    let mut dependencies = BTreeMap::new();
    for declaration in &creation.dependencies {
        declaration.validate(state.scope.task())?;
        if let Some(existing) = dependencies.insert(
            declaration.dependency.clone(),
            AgentTaskDependency {
                dependency: declaration.dependency.clone(),
                policy: declaration.policy,
                outcome: None,
                declared_by: operation_id.clone(),
                declared_at: now,
                registration_settled: false,
            },
        ) {
            // The same rule as a post-creation redeclaration: repeating an edge
            // is idempotent, and it may not silently change the failure policy
            // the dependent committed to.
            if existing.policy != declaration.policy {
                return Err(AgentTaskError::DependencyConflict {
                    dependency: declaration.dependency.clone(),
                });
            }
        }
    }

    // The limit counts declared edges, not declarations, exactly as
    // `declare_dependency` does after creation.
    if dependencies.len() > creation.definition.limits.max_dependencies {
        return Err(AgentTaskError::DependencyLimitExceeded {
            maximum: creation.definition.limits.max_dependencies,
        });
    }

    // A creation carrying a goal spec institutes the goal on this task, and
    // the binding defaults to the task's own id — open decision 14's resolved
    // default ([specification 6.3](../../../docs/plans/rakka-agent/spec.md)).
    // An explicit binding simply names the goal; the types stay distinct.
    let goal = creation.goal.or_else(|| {
        creation
            .goal_spec
            .is_some()
            .then(|| AgentGoalId::for_root_task(state.scope.task()))
    });

    if creation.goal_mode.is_continuous() && goal.is_none() {
        // A continuous root control task exists to admit epochs for a goal;
        // without the goal binding there is nothing for the wake controller
        // to fence, budget, or retire against.
        return Err(AgentTaskError::ContinuousWithoutGoal);
    }
    // An epoch is a finite child task and run, which only an agent-owned
    // definition has: a human-owned one would name an agent never assigned
    // the work (issue #238). A goal with no epoch spec is still created; its
    // admission answers `EpochUndefined`.
    if let Some(epoch) = creation
        .goal_mode
        .continuous()
        .and_then(|spec| spec.epoch.as_deref())
        .filter(|epoch| !epoch.definition.is_agent_owned())
    {
        return Err(AgentTaskError::EpochNotAgentOwned {
            definition: epoch.definition.definition_id.clone(),
        });
    }
    // Under a configured evaluator, only the evaluator's verdict decides the
    // goal on its criteria, and only a run sends one: the root's own, or an
    // epoch's (issue #293). A human-owned root never has a run, so one with
    // no epochs either could never be decided on its criteria.
    if let Some(evaluator) = creation
        .goal_spec
        .as_deref()
        .and_then(|draft| draft.spec.evaluator.as_ref())
        .filter(|_| !creation.definition.is_agent_owned())
        .filter(|_| {
            creation
                .goal_mode
                .continuous()
                .and_then(|spec| spec.epoch.as_deref())
                .is_none()
        })
    {
        return Err(AgentTaskError::GoalEvaluatorWithoutRun {
            evaluator: evaluator.clone(),
        });
    }
    // The epoch definition lives inside the root's record, and decoding a
    // record validates it: one that fails here could be written but never
    // read back (issue #254).
    if let Some(epoch) = creation
        .goal_mode
        .continuous()
        .and_then(|spec| spec.epoch.as_deref())
    {
        epoch.definition.validate()?;
    }

    let agent_owned = creation.definition.is_agent_owned();
    // A board-governed creation may defer its assignee: the task waits
    // unassigned — no generation ever mints without an assignee — until a
    // team claim names one ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
    // The wait is bounded by the definition's unclaimed horizon, observed by
    // the settle pass: a team that never claims expires the task instead of
    // parking it silently forever.
    if agent_owned && creation.assignee.is_none() && creation.team.is_none() {
        return Err(AgentTaskError::MissingAssignee);
    }
    if !agent_owned && creation.team.is_some() {
        // The board exists to decide which *agent* serves a task: a claim
        // records an assignee and mints toward an assignment generation,
        // neither of which a human-owned task has. Admitting the pairing
        // would strand every claim `Initiated` forever — the assignment
        // decision requires agent ownership, so no claim ever resolves, no
        // claim result is ever owed back to the board, and the unclaimed
        // horizon requires `Created`, so the wait never expires either.
        // Refused at the door, where the caller can still drop the binding;
        // `record_team_claim` guards the same invariant for a record
        // persisted before this door existed.
        return Err(AgentTaskError::TeamNotAgentOwned);
    }
    if agent_owned && state.scope.task().as_str().len() > AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH {
        // Every assignment derives a run id from this id plus a generation
        // suffix; an id the suffix would push past the identity bound is
        // refused here, where the caller can still choose another, rather than
        // at decision time, where the task would be created and unassignable.
        return Err(AgentTaskError::TaskIdTooLong {
            length: state.scope.task().as_str().len(),
            maximum: AGENT_TASK_ASSIGNABLE_ID_MAX_LENGTH,
        });
    }

    let status = if !dependencies.is_empty() {
        AgentTaskStatus::Blocked
    } else if agent_owned {
        AgentTaskStatus::Created
    } else {
        // A human-owned task is never assigned to an agent; it waits for an
        // authenticated completion through the same typed validation path.
        AgentTaskStatus::WaitingForInput
    };

    // A creation that rides a parent's transition carries the escrow that
    // parent already debited — the epoch creation the wake controller owes,
    // and later the delegated creations of phase 4. A root creation with no
    // parent scope to debit is escrowed exactly its ceilings. A goal-bearing
    // root holds the goal's own allocation instead, narrowed to that base —
    // the definition-ceiling → goal-allocation → task rung of
    // ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)): the
    // goal may hold less than the definition permits, never more.
    let base_grant = match creation.escrow {
        Some(grant) => grant,
        None => AgentBudgetGrant::from_ceilings(&creation.definition.budgets),
    };
    let mut seed = match &creation.goal_spec {
        Some(draft) => {
            AgentBudgetGrant::new(draft.spec.allocation, draft.spec.limits).narrowed_to(&base_grant)
        }
        None => base_grant,
    };
    // The conserved descendants seed: the escrow this task holds in the
    // descendants dimension is min-narrowed to every delegation ceiling in
    // scope — the definition's own, the goal spec's at a root, and the
    // parent-granted provenance budget at a delegated child. The provenance
    // is a validated cap, never a conserved grant riding A2A: the ledger
    // builds from the task's own ceilings, and a peer can only shrink it.
    let descendants_ceiling = [
        creation
            .definition
            .delegation
            .and_then(|d| d.max_descendants),
        creation
            .goal_spec
            .as_ref()
            .and_then(|draft| draft.spec.delegation.and_then(|d| d.max_descendants)),
        creation
            .delegation
            .as_deref()
            .and_then(|p| p.budget.and_then(|b| b.max_descendants)),
    ]
    .into_iter()
    .flatten()
    .map(u64::from)
    .min();
    if let Some(ceiling) = descendants_ceiling {
        let bounded = seed
            .allocation
            .descendants
            .map_or(ceiling, |held| held.min(ceiling));
        seed.allocation.descendants = Some(bounded);
    }
    let escrow = AgentEscrowLedger::new(seed);

    if creation.wake.is_some() && creation.parent.is_none() {
        // An epoch task exists to return its result to the controller that
        // admitted its wake; without the parent binding there is no
        // controller to return it to.
        return Err(AgentTaskError::EpochWithoutParent);
    }

    // The goal record is instituted in the creating transition, so the goal
    // exists from its first commit and there is no window in which the root
    // coordinates a contract it does not hold. Validation runs inside
    // `AgentGoalSpecRevision::initial`, so a spec that violates a bound
    // refuses the whole creation.
    let goal_state = match creation.goal_spec {
        Some(draft) => {
            let revision = AgentGoalSpecRevision::initial(draft.spec, draft.provenance)?;
            Some(Box::new(AgentGoalState::new(
                revision,
                draft.activate_on_creation,
                now,
            )))
        }
        None => None,
    };
    let goal_active = goal_state
        .as_ref()
        .is_some_and(|goal| goal.status().permits_work());

    let wake_controller = creation
        .goal_mode
        .is_continuous()
        .then(AgentWakeControllerState::new);
    let mut task = AgentTask {
        definition: creation.definition,
        input: creation.input,
        status,
        goal,
        goal_mode: creation.goal_mode,
        goal_state,
        wake_controller,
        wake: creation.wake,
        epoch_verdict: None,
        parent: creation.parent,
        delegation: creation.delegation,
        assignee: creation.assignee,
        dependencies,
        dependents: BTreeMap::new(),
        escrow,
        assignment: None,
        assignment_generation: AgentAssignmentGeneration::UNASSIGNED,
        assignments: 0,
        run_retries: 0,
        agent_cap_stop: None,
        cap_stop_bound_by: None,
        handoff: None,
        handoffs: 0,
        team: creation.team,
        team_claim: None,
        team_claims: 0,
        team_claim_fence: 0,
        team_terminal_notice_settled: false,
        conversation: None,
        conversations: 0,
        last_refusal: None,
        accepted_result: None,
        rejection_count: 0,
        last_rejection: None,
        rejected_submissions: Vec::new(),
        terminal_reason: None,
        cancellation: None,
        created_at: now,
        telemetry: crate::observability::sanitize_agent_telemetry_context(creation.telemetry),
    };
    // A continuous root instituted with a `Proposed` goal parks admission
    // until the goal is activated: a proposed goal spends nothing, and the
    // gate's own coalescing is what holds triggers that arrive meanwhile.
    if let (Some(goal_record), Some(controller)) =
        (task.goal_state.as_deref(), task.wake_controller.as_mut())
    {
        if goal_record.status() == AgentGoalStatus::Proposed {
            controller.suspend_by_policy(GOAL_PROPOSED_GATE_REASON);
        }
    }
    // Admission reserves growth headroom: a record accepted here must still be
    // able to hold everything its own lifecycle may add.
    task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;

    state.task = Some(task);
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::Created,
            operation_id.clone(),
            status,
            now,
        )
    });
    if goal_active {
        // A goal activated in the creating transition records its activation
        // exactly as a commanded activation would, so history reads the same
        // whichever door activated it.
        state.record_history(|sequence| {
            AgentTaskHistoryEntry::new(
                sequence,
                AgentTaskHistoryKind::GoalActivated,
                operation_id.clone(),
                status,
                now,
            )
        });
    }
    // Each declared edge is its own history row, so scenario 37's "one
    // dependency edge" is observable in history as well as in state.
    let declared: Vec<AgentTaskId> = state
        .task
        .as_ref()
        .expect("the task was just created")
        .dependencies
        .keys()
        .cloned()
        .collect();
    for dependency in declared {
        state.record_history(|sequence| {
            AgentTaskHistoryEntry::new(
                sequence,
                AgentTaskHistoryKind::DependencyDeclared,
                operation_id.clone(),
                status,
                now,
            )
            .with_detail(dependency.to_string())
        });
    }

    Ok(state.outcome())
}

/// Declares one dependency edge after creation.
fn declare_dependency(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    declaration: &AgentTaskDependencyDeclaration,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentTaskOutcome> {
    let scope_task = state.scope.task().clone();
    let task = state.task_mut()?;
    if task.status.is_terminal() {
        return Err(AgentTaskError::Terminal {
            status: task.status,
        });
    }
    declaration.validate(&scope_task)?;

    if let Some(existing) = task.dependencies.get(&declaration.dependency) {
        // The edge exists. Redeclaring it is idempotent, and it may not silently
        // change the policy a dependent already committed to.
        if existing.policy != declaration.policy {
            return Err(AgentTaskError::DependencyConflict {
                dependency: declaration.dependency.clone(),
            });
        }
        return Ok(state.outcome());
    }

    if task.dependencies.len() >= task.definition.limits.max_dependencies {
        return Err(AgentTaskError::DependencyLimitExceeded {
            maximum: task.definition.limits.max_dependencies,
        });
    }

    task.dependencies.insert(
        declaration.dependency.clone(),
        AgentTaskDependency {
            dependency: declaration.dependency.clone(),
            policy: declaration.policy,
            outcome: None,
            declared_by: operation_id.clone(),
            declared_at: now,
            registration_settled: false,
        },
    );
    // A task that has become dependent again is no longer eligible — and a
    // human-owned one is demoted the same way, because `WaitingForInput` is
    // exactly what the submission door reads as "the graph permits this now".
    // `record_dependency_outcome` reopens the door when the edge resolves.
    if matches!(
        task.status,
        AgentTaskStatus::Created | AgentTaskStatus::WaitingForInput
    ) {
        task.status = AgentTaskStatus::Blocked;
    }
    // A late edge grows the admitted record, so it keeps the same growth
    // headroom the creation reserved.
    task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;

    let status = task.status;
    let detail = declaration.dependency.to_string();
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::DependencyDeclared,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(detail)
    });
    Ok(state.outcome())
}

/// Records how one dependency resolved, and propagates its policy.
///
/// The default failed-dependency policy cancels the dependent
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)). The command
/// is the receiving half of the propagation; the sending half — an upstream task
/// notifying its dependents when it goes terminal — needs a durable dependents
/// registry and lands with slice 5.4's human-owned tasks, the first flow that
/// builds cross-task dependency graphs. Slice 4.6's propagation covers the
/// delegation and workflow trees, whose parent-child edges the run's cells
/// already record.
///
/// A cancelling dependency takes the *request* path, never a direct
/// terminalization ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)):
/// a dependency can resolve while this task's run is mid-flight, and a task
/// that terminalized here would project terminal `Cancelled` over a started
/// consequential effect whose outcome is unknown, strand its escrow, and
/// leave its run to discover the cancellation only if it ever proposes.
/// The request trades fail-fast for honesty: a dependent with in-flight work
/// stays `Cancelling` until its subtree quiesces, and that wait's liveness
/// rests on the doors every cancellation rests on — effect reconciliation
/// for a stuck consequential effect, and the hosting application's
/// workflow-tool result relay. A dependent with a closed ledger still
/// terminalizes in this same compare-and-set, through the request's own
/// finalization. Returns whatever the transition owes.
fn record_dependency_outcome(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    dependency: &AgentTaskId,
    outcome: AgentTaskDependencyOutcome,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let task = state.task_mut()?;
    if task.status.is_terminal() {
        return Err(AgentTaskError::Terminal {
            status: task.status,
        });
    }

    let edge =
        task.dependencies
            .get_mut(dependency)
            .ok_or_else(|| AgentTaskError::UnknownDependency {
                dependency: dependency.clone(),
            })?;

    match edge.outcome {
        // A dependency resolves once. A replayed outcome is idempotent; a
        // *different* outcome for a resolved dependency is a conflict, not a
        // correction, and it fails closed.
        Some(existing) if existing == outcome => return Ok(Vec::new()),
        Some(_) => {
            return Err(AgentTaskError::DependencyConflict {
                dependency: dependency.clone(),
            })
        }
        None => edge.outcome = Some(outcome),
    }

    let cancelling = task
        .cancelling_dependency()
        .map(|edge| (edge.dependency.clone(), edge.outcome));

    if let Some((dependency, Some(outcome))) = cancelling {
        return request_task_cancellation(
            state,
            operation_id,
            AgentTaskTerminalReason::DependencyNotSatisfied {
                dependency,
                outcome,
            },
            now,
        );
    }

    let task = state.task_mut()?;
    if task.dependencies_satisfied() && matches!(task.status, AgentTaskStatus::Blocked) {
        // Eligible at last. The entity's next pass decides the assignment; it
        // cannot happen here, because the decision needs the agent's durable
        // state and reading it is I/O.
        task.status = if task.definition.is_agent_owned() {
            AgentTaskStatus::Created
        } else {
            AgentTaskStatus::WaitingForInput
        };
    }

    let status = task.status;
    let detail = format!("{dependency} {outcome}");
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::DependencyResolved,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(detail)
    });
    Ok(Vec::new())
}

/// Decides the goal a root task holds under the projection its terminal
/// reason implies, and closes admission with it, when the goal is still
/// undecided. Returns the history detail of the decision it made.
///
/// A terminal root coordinator ends the goal it holds: nothing can drive
/// the contract further. A completion deliberately does not — completion
/// is evidence, and only the configured evaluator makes a goal `Satisfied`
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)); the
/// goal's own budget termination already decided itself. A cancellation
/// request runs this projection at *request* time
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)), so the
/// later finalizing [`terminate`] finds the goal terminal and skips it.
fn project_goal_decision(
    task: &mut AgentTask,
    reason: &AgentTaskTerminalReason,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<String>> {
    let goal_reason = match reason {
        AgentTaskTerminalReason::ResultAccepted => None,
        AgentTaskTerminalReason::CancellationRequested { .. }
        | AgentTaskTerminalReason::DependencyNotSatisfied { .. } => {
            Some(AgentGoalTerminalReason::RootTaskCancelled)
        }
        AgentTaskTerminalReason::GoalBudgetExhausted { exhaustion } => {
            Some(AgentGoalTerminalReason::BudgetExhausted {
                exhaustion: *exhaustion,
            })
        }
        // Symmetry with the budget arm; in practice the stagnation executor
        // decided the goal before terminating the task, so the non-terminal
        // guard below skips this projection.
        AgentTaskTerminalReason::GoalStagnant { trigger, epochs } => {
            Some(AgentGoalTerminalReason::Stagnant {
                trigger: *trigger,
                epochs: *epochs,
            })
        }
        other => Some(AgentGoalTerminalReason::ExecutionFailed {
            code: other.code().to_string(),
        }),
    };
    let row = match (goal_reason, task.goal_state.as_deref_mut()) {
        (Some(goal_reason), Some(goal)) if !goal.status().is_terminal() => {
            let detail = format!("{} {}", goal_reason.status().as_label(), goal_reason.code());
            goal.decide(
                AgentGoalDecision {
                    reason: goal_reason,
                    evaluation: None,
                    provenance: None,
                    expected_status_revision: goal.status_revision(),
                },
                now,
            )?;
            // Admission closes with the contract.
            if let Some(controller) = task.wake_controller.as_mut() {
                controller.retire_by_policy();
            }
            Some(detail)
        }
        _ => None,
    };
    Ok(row)
}

/// Records a durable, nonterminal cancellation request
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)) and returns
/// the exchanges it owes now.
///
/// In one compare-and-set: the absorbing marker is set with the terminal
/// reason finalization will record, the goal the task holds is decided, the
/// wake gate is retired whether or not the task holds a goal record
/// ([`close_admission_on_cancellation`]), and the propagation the current
/// state permits is owed — the run-cancel exchange when a run has durably
/// accepted, or the immediate finalization when no generation is live. An offered assignment
/// owes its run-cancel at the acceptance settle instead, so a cancellation
/// can never definitively refuse ahead of an in-flight assignment.
///
/// Absorbing: a request that finds the marker set is answered without a
/// second transition. A request that finds the task terminal is refused
/// exactly as the terminal transition it replays would be.
fn request_task_cancellation(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    reason: AgentTaskTerminalReason,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let task = state.task_mut()?;
    if task.status.is_terminal() {
        return Err(AgentTaskError::Terminal {
            status: task.status,
        });
    }
    if task.cancellation.is_some() {
        return Ok(Vec::new());
    }
    task.cancellation = Some(Box::new(AgentTaskCancellation {
        reason: reason.clone(),
        requested_at: now,
    }));
    // The goal decision and admission close at request time: acceptance of a
    // cancellation request immediately fences new dispatch for the scope. The
    // decision retires the gate of a task with a goal record; one without a
    // record has only the close below to retire it (issue #198).
    let goal_row = project_goal_decision(task, &reason, now)?;
    close_admission_on_cancellation(task);

    let status = task.status;
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::CancellationRequested,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(reason.code())
    });
    if let Some(detail) = goal_row {
        record_wake_history(
            state,
            AgentTaskHistoryKind::GoalDecided,
            operation_id,
            detail,
            now,
        );
    }

    // A pending handoff whose target generation was never minted resolves
    // refused here, in the same compare-and-set as the marker: the restored
    // source assignment is the accepted one the run-cancel below reaches,
    // and the source's fence releases into its wind-down through the owed
    // handoff result. A minted, still-offered generation is left to its
    // Assignment settle — acceptance routes the cancel to the target and the
    // result to the source; refusal restores the source exactly as here
    // ([specification 8.7 and 8.9](../../../docs/plans/rakka-agent/spec.md)).
    let mut owed: Vec<AgentExchangeEnvelope> = Vec::new();
    if state.task.as_ref().is_some_and(handoff_never_offered) {
        owed.extend(resolve_handoff_refusal(
            state,
            AGENT_TASK_REFUSAL_CANCEL_REQUESTED,
            now,
        )?);
    }
    // A pending board claim whose generation was never minted resolves
    // refused in the same compare-and-set as the marker, exactly as the
    // handoff does: the owed claim result reopens the board entry under the
    // cancellation code. A minted, still-offered generation is left to its
    // Assignment settle.
    let unminted_claim = state.task.as_ref().is_some_and(|task| {
        task.team_claim
            .as_deref()
            .is_some_and(|claim| !claim.is_settled() && claim.target_generation.is_none())
    });
    if unminted_claim {
        owed.extend(resolve_team_claim_refusal(
            state,
            "team-claim-task-cancelling",
            now,
        )?);
    }
    owed.extend(owed_run_cancel(state, now)?);
    owed.extend(finalize_task_cancellation(state, operation_id, now)?);
    Ok(owed)
}

/// Retires the wake gate of a task whose cancellation is recorded, so that it
/// admits no further epoch (issue #198).
///
/// Acceptance of a cancellation request fences new dispatch for its scope at
/// once ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)), and
/// an epoch's run is new dispatch. The gate is the fence every admission
/// asks. The request closes it whether or not the task holds a goal record:
/// for a task with one, the goal decision has already retired it, and a task
/// without one has nothing else to retire it. Every transition that can
/// admit on a cancelling task — an epoch's result, a delivery, an operator's
/// release and an operator's resume — runs this too, before it reads the
/// gate. So a record an earlier build left cancelling with its gate open
/// admits nothing: the first of them that commits retires its gate, and one
/// that is refused (a resume always is, on a retired gate) saves nothing,
/// the close included, and admits nothing either.
///
/// Idempotent, and a gate that has already ended (an expired one) is left
/// as it is. It records no history entry: the request's own entry stands
/// for it, as the goal decision's does for a task with a goal record.
fn close_admission_on_cancellation(task: &mut AgentTask) {
    if task.cancellation.is_none() {
        return;
    }
    if let Some(controller) = task.wake_controller.as_mut() {
        controller.retire_by_policy();
    }
}

/// The run-cancel exchange the task owes its accepted assignment, when it
/// owes one now.
///
/// Owed exactly once per generation, and only once the run durably accepted:
/// an offered assignment's run may not exist yet, and a definitive
/// `run-cancel-unassigned` refusal against it would end the propagation the
/// acceptance still owes. The journal's initiation record is the once-guard.
fn owed_run_cancel(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(None);
    };
    let Some(cancellation) = task.cancellation.as_deref() else {
        return Ok(None);
    };
    if task.status.is_terminal() {
        return Ok(None);
    }
    let Some(assignment) = task.assignment.as_ref() else {
        return Ok(None);
    };
    if assignment.status != AgentAssignmentStatus::Accepted {
        return Ok(None);
    }
    let operation_id = run_cancel_operation_id(&state.scope, assignment.generation)?;
    if state.journal.has_initiated(&operation_id) {
        return Ok(None);
    }
    let run_scope = AgentRunScope::new(
        state.scope.tenant().clone(),
        assignment.agent.clone(),
        assignment.run.clone(),
    )?;
    let request = AgentRunCancelRequest {
        task: state.scope.clone(),
        generation: assignment.generation,
        reason: cancellation.detail(),
    };
    let payload = AgentExchangePayload::encode(AGENT_RUN_CANCEL_PAYLOAD_TYPE, &request)?;
    Ok(Some(
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::RunCancel,
            AgentEntityAddress::Task(state.scope.clone()),
            AgentEntityAddress::Run(run_scope),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?
        .with_telemetry(task.telemetry.clone()),
    ))
}

/// Finalizes a requested cancellation once the task's ledger proves its work
/// quiescent, and returns the terminal reports the finalization owes.
///
/// The gate is escrow closure: every live generation and admitted epoch holds
/// an open escrow child from the transition that decided it, a refused
/// generation releases at its settle, and a terminal run's settlement and
/// return close its child — budget settlement travels only after a known
/// terminal outcome, so a closed ledger is durable proof no assigned work is
/// still running or ambiguous
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md): terminal
/// `Cancelled` only after quiescence, with every started effect's outcome
/// known or explicitly reconciled — an unresolved run rests in its own
/// `WaitingForReconciliation`, holding its escrow open and this gate closed).
fn finalize_task_cancellation(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(Vec::new());
    };
    let Some(cancellation) = task.cancellation.as_deref() else {
        return Ok(Vec::new());
    };
    if task.status.is_terminal() {
        return Ok(Vec::new());
    }
    if task.escrow.outstanding().count() > 0 {
        return Ok(Vec::new());
    }
    let reason = cancellation.reason.clone();
    terminate(state, operation_id, reason, now)?;
    owed_child_reports(state, now, 0)
}

/// Moves the task to a terminal status and records why.
///
/// The direct terminalization: it is what the *finalizing* transitions call
/// once nothing is owed — an accepted result, an exhausted assignment budget,
/// a closed-ledger cancellation. An ingress that can fire while a run is
/// mid-flight takes [`request_task_cancellation`] instead, so the task never
/// projects a terminal status over work whose outcome is unknown
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
fn terminate(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    reason: AgentTaskTerminalReason,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let task = state.task_mut()?;
    if task.status.is_terminal() {
        return Err(AgentTaskError::Terminal {
            status: task.status,
        });
    }
    // A pending transfer must not cross the terminal boundary unresolved:
    // every handoff-result derivation gates on a settled provenance, so an
    // `Initiated` cell surviving the terminal would leave the owed exchange
    // underivable and the stashed source run fenced forever, with no
    // converging re-drive. The resolution is decided here, at the one
    // terminalization choke point, from durable facts. A result accepted
    // from the very generation the transfer minted is the target durably
    // holding responsibility — its acceptance reply may still be in flight,
    // and that reply's settle is a no-op once the assignment retires below —
    // so the transfer settles `Accepted`. Every other terminal flavor
    // resolves the single-attempt offer without an accepted target: the
    // task ended first, and the source resumes from the refusal exactly as
    // it does from any other definitive resolution.
    let resolved_handoff = if task.handoff.as_deref().is_some_and(|h| !h.is_settled()) {
        let accepted_by_target = matches!(reason, AgentTaskTerminalReason::ResultAccepted)
            && task
                .assignment
                .as_ref()
                .zip(task.handoff.as_deref())
                .is_some_and(|(assignment, handoff)| {
                    handoff.target_generation == Some(assignment.generation)
                });
        let assignment = task.assignment.clone();
        task.handoff.as_deref_mut().map(|handoff| {
            if accepted_by_target {
                handoff.status = AgentTaskHandoffStatus::Accepted;
            } else {
                handoff.status = AgentTaskHandoffStatus::Refused {
                    code: AGENT_TASK_HANDOFF_TERMINAL_CODE.to_string(),
                };
            }
            handoff.settled_at = Some(now);
            (accepted_by_target, handoff.handoff.clone(), assignment)
        })
    } else {
        None
    };
    task.status = reason.status();
    task.terminal_reason = Some(reason.clone());
    // A terminal task fences its run: the assignment is retired, so a late
    // proposal from it can no longer be validated.
    task.assignment = None;
    let goal_row = project_goal_decision(task, &reason, now)?;

    let status = task.status;
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::Terminated,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(reason.code())
    });
    if let Some((accepted, handoff_id, assignment)) = resolved_handoff {
        state.record_history(|sequence| {
            let entry = AgentTaskHistoryEntry::new(
                sequence,
                if accepted {
                    AgentTaskHistoryKind::HandoffAccepted
                } else {
                    AgentTaskHistoryKind::HandoffRefused
                },
                operation_id.clone(),
                status,
                now,
            )
            .with_detail(if accepted {
                handoff_id.to_string()
            } else {
                AGENT_TASK_HANDOFF_TERMINAL_CODE.to_string()
            });
            match &assignment {
                Some(assignment) => entry.with_assignment(assignment),
                None => entry,
            }
        });
    }
    if let Some(detail) = goal_row {
        record_wake_history(
            state,
            AgentTaskHistoryKind::GoalDecided,
            operation_id,
            detail,
            now,
        );
    }
    // No upstream outcome can move a terminal task, so the registrations its
    // forward edges still owe are moot. They are withdrawn in this same
    // compare-and-set, which is what leaves the journal room for the outcome
    // notifications this terminal now owes its own dependents.
    withdraw_moot_registrations(state);
    Ok(())
}

/// Whether the task carries an unresolved handoff
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
fn task_handoff_pending(task: &AgentTask) -> bool {
    task.handoff
        .as_deref()
        .is_some_and(|handoff| !handoff.is_settled())
}

/// Whether the task carries an unresolved handoff whose target was never
/// offered the task: nothing but the task itself can resolve it.
fn handoff_never_offered(task: &AgentTask) -> bool {
    task.handoff
        .as_deref()
        .is_some_and(|handoff| !handoff.is_settled() && handoff.target_generation.is_none())
}

/// The code a handoff on a task whose goal is decided is refused with, and
/// the one a waiting handoff is released with when its goal is decided (issue
/// #274). The string is wire and durable surface: it never changes.
const HANDOFF_GOAL_DECIDED_CODE: &str = "handoff-goal-decided";

/// Records one handoff: validates the claim against durable state, stashes
/// the source assignment whole, and points the task at the target — the
/// same-task transfer of [specification 8.9](../../../docs/plans/rakka-agent/spec.md).
///
/// Atomically validate-then-mutate: a refusal leaves the task exactly as it
/// found it, which is what lets the source treat a definitive refusal as
/// proof no transfer was recorded. A replay matching the recorded handoff id
/// accepts idempotently — the materialized provenance is the deduplication
/// echo past the journal's bounded window.
fn record_handoff(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    request: &AgentTaskHandoffRequest,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let task = state.task_mut()?;
    if let Some(existing) = task.handoff.as_deref() {
        if existing.handoff == request.handoff {
            // First-writer-wins echo: the transfer is already recorded, and
            // the reply carries the recorded outcome rather than minting a
            // second one. Checked before every guard — including the
            // terminal one — because this is the deduplication echo past the
            // journal's bounded window: a re-dispatched send replaying after
            // the target completed the task must converge on the recorded
            // transfer, not be refused as if none was recorded.
            return Ok(());
        }
    }
    if task.status.is_terminal() {
        return Err(AgentTaskError::Terminal {
            status: task.status,
        });
    }
    if let Some(existing) = task.handoff.as_deref() {
        if !existing.is_settled() {
            return Err(AgentTaskError::HandoffRefused {
                code: "handoff-conflict",
                message: format!(
                    "the task already carries the unresolved handoff {}",
                    existing.handoff
                ),
            });
        }
    }
    // The structural re-validation the request's contract promises ("every
    // field is a claim the transition re-validates"): the wire's context
    // projection re-passes the sender-side reference bounds, and the whole
    // claim re-passes the record's serialized ceiling, so an oversized
    // cluster can never consume the task's bounded materialized headroom and
    // wedge later transitions that need it.
    if let Err(error) = crate::coordination::check_context_refs(&request.context) {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-context-invalid",
            message: error.to_string(),
        });
    }
    let request_bytes = serde_json::to_vec(request)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX);
    if request_bytes > crate::coordination::AGENT_HANDOFF_RECORD_MAX_BYTES {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-request-too-large",
            message: format!(
                "the handoff cluster serializes to {request_bytes} bytes; at most {} are accepted",
                crate::coordination::AGENT_HANDOFF_RECORD_MAX_BYTES
            ),
        });
    }
    if task.cancellation.is_some() {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-task-cancelling",
            message: "the task's cancellation is propagating; no transfer can be recorded"
                .to_string(),
        });
    }
    if !task.definition.is_agent_owned() {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-not-agent-owned",
            message: "only an agent-owned task can be handed off".to_string(),
        });
    }
    let Some(assignment) = task.assignment.as_ref() else {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-source-not-current",
            message: "the task has no current assignment to transfer from".to_string(),
        });
    };
    if assignment.status != AgentAssignmentStatus::Accepted
        || assignment.agent != request.source_agent
        || assignment.run != request.source_run
        || assignment.generation != request.source_generation
    {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-source-not-current",
            message: format!(
                "the claimed source {}/{} generation {} is not the current accepted assignment",
                request.source_agent, request.source_run, request.source_generation
            ),
        });
    }
    // A decided goal permits no assignment, so the target could never be given
    // the task (issue #274). Recording the transfer would take the task from
    // the one agent that can still finish it.
    if task
        .goal_state
        .as_deref()
        .is_some_and(|goal| goal.status().is_terminal())
    {
        return Err(AgentTaskError::HandoffRefused {
            code: HANDOFF_GOAL_DECIDED_CODE,
            message: "the task's goal is already decided, so no target can be assigned; the \
                      source keeps the task"
                .to_string(),
        });
    }
    if task.handoffs >= task.definition.limits.max_handoffs {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-limit-exceeded",
            message: format!(
                "the task already recorded its maximum of {} handoffs",
                task.definition.limits.max_handoffs
            ),
        });
    }
    // The target-acceptance validation of specification 8.9: the resolved
    // target must serve this task's typed contract. The definition identity
    // must match, and a target that declares an expected result schema must
    // declare *this* task's.
    if request.target_task_definition != task.definition.definition_id {
        return Err(AgentTaskError::HandoffRefused {
            code: "handoff-contract-mismatch",
            message: format!(
                "the target serves task definition {}, not {}",
                request.target_task_definition, task.definition.definition_id
            ),
        });
    }
    if let Some(schema) = request.result_schema.as_ref() {
        if *schema != task.definition.result_schema {
            return Err(AgentTaskError::HandoffRefused {
                code: "handoff-contract-mismatch",
                message: "the target's expected result schema is not this task's".to_string(),
            });
        }
    }

    let source_assignment = Box::new(assignment.clone());
    let entry_assignment = assignment.clone();
    task.handoff = Some(Box::new(AgentTaskHandoff {
        handoff: request.handoff.clone(),
        source_assignment,
        target: request.target.clone(),
        target_generation: None,
        reason: bounded_detail(request.reason.clone()),
        policy_revision: request.policy_revision,
        context: request.context.clone(),
        knowledge_spaces: request.knowledge_spaces.clone(),
        read_capabilities: request.read_capabilities.clone(),
        status: AgentTaskHandoffStatus::Initiated,
        result_settled: false,
        recorded_at: now,
        settled_at: None,
    }));
    task.handoffs += 1;
    // The source assignment leaves the record — stashed, never released: the
    // source run is still live, its escrow child stays open, and its late
    // proposals are fenced by the stale-generation fence once the target's
    // generation mints. The task dips to its assignable posture so the very
    // next decision offers the target.
    task.assignment = None;
    task.assignee = Some(request.target.clone());
    task.status = if task.dependencies_satisfied() {
        AgentTaskStatus::Created
    } else {
        AgentTaskStatus::Blocked
    };
    let status = task.status;
    let handoff_id = request.handoff.clone();
    let target = request.target.clone();
    task.check_bounds(0)?;
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::HandoffInitiated,
            operation_id.clone(),
            status,
            now,
        )
        .with_assignment(&entry_assignment)
        .with_detail(format!("{handoff_id} -> {target}"))
    });
    Ok(())
}

/// Resolves a pending handoff as refused: restores the stashed source
/// assignment — the source never stopped being its generation's accepted
/// owner, so the ledger is already consistent — and returns the owed
/// handoff-result exchange that releases the source's fence
/// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md): "or resolve
/// through explicit recovery").
///
/// The handoff offer gets exactly one assignment-generation attempt; every
/// definitive refusal of that attempt — the target's own refusal, a
/// readiness or affordability refusal, an exhausted assignment budget, a
/// cancellation or a goal's decision arriving before the generation minted —
/// resolves through this one helper. Escrow is deliberately untouched: the caller that
/// released a refused generation already released it, and no other caller
/// minted one.
fn resolve_handoff_refusal(
    state: &mut AgentTaskState,
    code: &str,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let task = state.task_mut()?;
    let Some(handoff) = task
        .handoff
        .as_deref_mut()
        .filter(|handoff| !handoff.is_settled())
    else {
        return Ok(Vec::new());
    };
    let detail = bounded_detail(code);
    handoff.status = AgentTaskHandoffStatus::Refused {
        code: detail.clone(),
    };
    handoff.settled_at = Some(now);
    let source = handoff.source_assignment.as_ref().clone();
    let operation_id =
        crate::coordination::handoff_result_operation_id(scope.tenant(), &handoff.handoff)?;
    // The restore. The generation counter is deliberately NOT rolled back:
    // the refused generation was durably offered, and a later decision must
    // mint a fresh one rather than reuse an identity a run entity may have
    // already seen.
    task.assignee = Some(source.agent.clone());
    task.assignment = Some(source.clone());
    task.status = AgentTaskStatus::InProgress;
    let status = task.status;
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::HandoffRefused,
            operation_id.clone(),
            status,
            now,
        )
        .with_assignment(&source)
        .with_detail(detail)
    });
    Ok(owed_handoff_result(state, now)?.into_iter().collect())
}

/// The handoff-result exchange the task owes its source run, when it owes
/// one now ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
///
/// Owed exactly once per handoff — the resolution is absorbing, first writer
/// wins — and re-derived by every settle pass until the exchange settles:
/// the journal's initiation record is the once-guard inside its bounded
/// window, and the provenance's `result_settled` marker is the durable
/// once-guard past it.
fn owed_handoff_result(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(None);
    };
    let Some(handoff) = task.handoff.as_deref() else {
        return Ok(None);
    };
    if !handoff.is_settled() || handoff.result_settled {
        return Ok(None);
    }
    let operation_id =
        crate::coordination::handoff_result_operation_id(state.scope.tenant(), &handoff.handoff)?;
    if state.journal.has_initiated(&operation_id) {
        return Ok(None);
    }
    let resolution = match &handoff.status {
        AgentTaskHandoffStatus::Initiated => return Ok(None),
        AgentTaskHandoffStatus::Accepted => {
            let Some(generation) = handoff.target_generation else {
                // An accepted transfer always recorded its minted generation;
                // absent one there is nothing coherent to report.
                return Ok(None);
            };
            AgentHandoffResolutionNotice::Accepted {
                target_run: run_id_for_assignment(state.scope.task(), generation)?,
                generation,
            }
        }
        AgentTaskHandoffStatus::Refused { code } => {
            AgentHandoffResolutionNotice::Refused { code: code.clone() }
        }
    };
    let source = handoff.source_assignment.as_ref();
    let source_scope = AgentRunScope::new(
        state.scope.tenant().clone(),
        source.agent.clone(),
        source.run.clone(),
    )?;
    let notice = AgentHandoffResultNotice {
        task: state.scope.clone(),
        handoff: handoff.handoff.clone(),
        resolution,
    };
    let payload = AgentExchangePayload::encode(AGENT_HANDOFF_RESULT_PAYLOAD_TYPE, &notice)?;
    Ok(Some(
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::HandoffResult,
            AgentEntityAddress::Task(state.scope.clone()),
            AgentEntityAddress::Run(source_scope),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?
        .with_telemetry(task.telemetry.clone()),
    ))
}

/// Marks the handoff-result exchange settled on the provenance: the durable
/// once-guard past the journal's bounded deduplication window.
///
/// The marker settles only when the settled envelope's operation id is the
/// one the *currently materialized* handoff derives: a settled provenance
/// can be replaced by a successor hop, and a late settlement of the previous
/// hop's exchange must not quiesce the successor's owed result — that would
/// strand its fenced source run forever.
fn settle_handoff_result_exchange(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) {
    let owed = state
        .task()
        .and_then(|task| task.handoff.as_deref())
        .and_then(|handoff| {
            crate::coordination::handoff_result_operation_id(state.scope.tenant(), &handoff.handoff)
                .ok()
        });
    if owed.as_ref() != Some(envelope.operation_id()) {
        return;
    }
    let mut settled = false;
    if let Ok(task) = state.task_mut() {
        if let Some(handoff) = task.handoff.as_deref_mut() {
            if handoff.is_settled() && !handoff.result_settled {
                handoff.result_settled = true;
                settled = true;
            }
        }
    }
    if settled {
        state.updated_at = now;
    }
}

fn task_team_claim_pending(task: &AgentTask) -> bool {
    task.team_claim
        .as_deref()
        .is_some_and(|claim| !claim.is_settled())
}

/// Refuses a board decision over a task whose assignment record still
/// stands: an accepted generation is owned, and an offered one is in
/// flight. Claim and release arbitrate the same board entry through this
/// one guard so the two can never diverge; only the in-flight code differs
/// per action — a refused claim reopens the entry, a refused release
/// restores it pending — so the caller names it.
fn check_assignment_free(task: &AgentTask, inflight_code: &'static str) -> AgentTaskResult<()> {
    let Some(assignment) = task.assignment.as_ref() else {
        return Ok(());
    };
    if assignment.status == AgentAssignmentStatus::Accepted {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-already-owned",
            message: format!(
                "generation {} is accepted by {}",
                assignment.generation, assignment.agent
            ),
        });
    }
    Err(AgentTaskError::TeamClaimRefused {
        code: inflight_code,
        message: format!(
            "generation {} is offered and undecided",
            assignment.generation
        ),
    })
}

/// Whether a board-governed task has waited unclaimed past its horizon
/// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// This is the bounded-wait replacement for the assignee fail-fast a team
/// creation forgoes: a wrong team id, a task never posted, or a board that
/// expired before any claim would otherwise park the task — and lock its
/// delegated escrow — silently forever. The wait re-arms from the task's
/// last transition, so a refused claim's reopened window starts fresh.
///
/// `updated_at` is that clock, which is why a record the task keeps about
/// *another* entity must not advance it: this horizon would otherwise be
/// extendable by anything that can write to the task, including a peer the
/// task has no way to vet.
fn task_unclaimed_expired(
    task: &AgentTask,
    updated_at: AgentTimestampMillis,
    now: AgentTimestampMillis,
) -> bool {
    if task.status != AgentTaskStatus::Created {
        return false;
    }
    if task.team.is_none()
        || task.assignee.is_some()
        || task.assignment.is_some()
        || task.cancellation.is_some()
    {
        return false;
    }
    if task_team_claim_pending(task) || task_handoff_pending(task) {
        return false;
    }
    let Some(horizon) = task.definition.limits.max_unclaimed_millis else {
        return false;
    };
    now.as_millis() >= updated_at.as_millis().saturating_add(horizon)
}

/// The code of the goal decision that ends the root `task`, when there is
/// one. [`AgentTaskEntityStore::settle_requested_cancellation`] asks it of a
/// task that is open and carries no cancellation marker, before its write and
/// again inside it, so the two can't disagree.
///
/// A decided goal ends its root in three cases:
///
/// - the decision asks for it, whatever the root is doing
///   ([`AgentGoalTerminalReason::requests_root_cancellation`]);
/// - the root is agent-owned and finite and holds no assignment, whatever its
///   goal was decided for (issue #254). A decided goal permits no new
///   assignment, so nothing else would end the task: its run was let go, or
///   it never had one. A run that is handing the task off leaves it without
///   an assignment too, but [`handoff_stranded_by_goal`] is asked first and
///   gives the task back to that run;
/// - the root is agent-owned and continuous, and nothing is out on its
///   ledger, whatever its goal was decided for (issue #273). The decision
///   retired the wake gate, so no epoch can come, and a continuous root's own
///   run ending does not end it (issue #254). An empty ledger is the proof
///   [`ended_run::ended_run`] relies on: a run holds its budget from the
///   transition that assigns it and returns it only once it is terminal, and
///   every epoch holds a share of the same ledger. So its own run, if it had
///   one, has ended, and no epoch runs. An epoch still running, or an
///   assignment still only offered, holds a share, and the root waits for it.
///
/// A finite root that holds an assignment ends the way its run does. A
/// continuous one is left to its run while that run holds its budget: if the
/// run's result is accepted, the root ends with it, and if the run ends any
/// other way, the empty ledger lets the decided goal end the root. A
/// human-owned root never holds an assignment, and a person can still submit
/// its result.
fn goal_decision_ending_root(task: &AgentTask) -> Option<&'static str> {
    let decision = task.goal_state.as_deref()?.terminal()?;
    let nothing_else_ends_it = task.definition.is_agent_owned()
        && if task.goal_mode.is_continuous() {
            task.escrow.outstanding().next().is_none()
        } else {
            task.assignment.is_none()
        };
    (nothing_else_ends_it || decision.reason.requests_root_cancellation())
        .then(|| decision.reason.code())
}

/// Whether the goal's decision stranded the task's handoff (issue #274).
///
/// A handoff can be recorded and still wait for its target to be offered the
/// task: behind a goal that is parked, or behind a dependency. Once the goal
/// is decided, that offer can never be made, and the run that handed the task
/// off waits, holding its budget, for an answer that can't come. The task
/// answers it instead, and is that run's again.
///
/// A decision that ends the task itself
/// ([`AgentGoalTerminalReason::requests_root_cancellation`]) strands nothing:
/// the cancellation resolves the handoff. Neither does one that comes after
/// the target was offered the task, because the target's own answer settles
/// that handoff.
fn handoff_stranded_by_goal(task: &AgentTask) -> bool {
    handoff_never_offered(task)
        && task
            .goal_state
            .as_deref()
            .and_then(AgentGoalState::terminal)
            .is_some_and(|decision| !decision.reason.requests_root_cancellation())
}

/// The agent whose lifecycle the settle pass reads for `task`, if it reads
/// one (issue #231): the current assignment's agent when the task has an
/// assignment, otherwise its assignee.
///
/// It reads none for a task that is terminal, already carries a cancellation
/// marker, or is not agent-owned. It reads none while a handoff or a board
/// claim is unsettled either: the transfer has already made its target, or
/// the claim its claimant, the assignee, and the assignment decision settles
/// either one — a terminated target or claimant is refused, so the task goes
/// back to its source or its board entry reopens. A handoff whose goal was
/// decided first gets no assignment decision, and is released instead
/// ([`handoff_stranded_by_goal`]). The next settle then reads whichever agent
/// the task was left with.
fn task_lifecycle_agent(task: &AgentTask) -> Option<AgentId> {
    if task.status.is_terminal()
        || task.cancellation.is_some()
        || !task.definition.is_agent_owned()
        || task_handoff_pending(task)
        || task_team_claim_pending(task)
    {
        return None;
    }
    task.assignment
        .as_ref()
        .map(|assignment| assignment.agent.clone())
        .or_else(|| task.assignee.clone())
}

/// The agent a continuous root reads when it accepts a cancelled epoch's
/// result (issue #231): its epoch spec's assignee, the agent every epoch is
/// assigned to.
///
/// It names none for a root that is terminal or already carries a
/// cancellation marker, none for one whose wake gate is retired or expired
/// (no epoch can be admitted again, so a goal its criteria decided is left to
/// its own run while that run is live, or to the person who submits a
/// human-owned root's result; once nothing is out on an agent-owned root's
/// ledger, the decided goal ends it, issue #273), and none for a task that is
/// not continuous or whose goal has no epoch spec. An agent-owned root's own
/// agent is [`task_lifecycle_agent`]'s, which the settle pass reads instead.
/// A root with no epoch running is read on its settle pass as well
/// ([`idle_continuous_epoch_agent`]).
fn continuous_epoch_agent(task: &AgentTask) -> Option<AgentId> {
    if task.status.is_terminal() || task.cancellation.is_some() {
        return None;
    }
    // A retired or expired gate admits no epoch again, so the epoch agent no
    // longer bears on the root (issue #236). A goal its criteria decided, say,
    // is left to the root's own run, a person, or its own ending rule (issue
    // #273).
    if task
        .wake_controller
        .as_ref()
        .is_some_and(|controller| controller.lifecycle().status().is_terminal())
    {
        return None;
    }
    task.goal_mode
        .continuous()
        .and_then(|spec| spec.epoch.as_deref())
        .map(|epoch| epoch.assignee.clone())
}

/// The marker of a continuous root's wake wait (issue #225): `Some(admitted)`
/// while the root holds no epoch and could still admit one, where `admitted`
/// is its controller's admission count (0 before a controller exists), and
/// `None` otherwise.
///
/// It is [`continuous_epoch_agent`]'s guard (a continuous root with an epoch
/// spec, not terminal, carrying no cancellation marker, its gate neither
/// retired nor expired), plus an agent-owned epoch definition
/// ([`human_owned_epoch`] names none) and an empty active list. A suspended
/// gate and a `Proposed` or paused goal count as waiting: the root holds no
/// epoch and could admit one later. Under a parallel overlap policy a free
/// slot beside a running epoch is not a wait.
///
/// The count is what makes the marker an identity: it moves only on an
/// admission, which ends the wait, so the park and its resolution read the
/// same value ([`wake_wait_span_identity`]).
fn wake_wait_marker(task: &AgentTask) -> Option<u64> {
    continuous_epoch_agent(task)?;
    if human_owned_epoch(task).is_some() {
        return None;
    }
    match task.wake_controller.as_ref() {
        None => Some(0),
        Some(controller) if controller.active().is_empty() => Some(controller.counters().admitted),
        Some(_) => None,
    }
}

/// What [`AgentTaskEntityStore`] reads of a root's wake wait around a commit
/// (issue #225).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WakeWaitReading {
    /// The record's [`wake_wait_marker`].
    marker: Option<u64>,
    /// Its controller's admission count, 0 before a controller exists: a
    /// resolution whose count moved was an admission.
    admitted: u64,
}

/// The span identity of the park of a root's wake wait at `admitted`
/// admissions (issue #225), derived from the root's trace context, its scope
/// and the count, and stored nowhere: the park exports under it and the
/// resolution links it. `None` for a root with no trace context.
///
/// The scope key (tenant and task) keeps two roots created inside one request
/// apart. The context is never rewritten after creation, and the count moves
/// only on the admission that ends the wait, so both ends derive the same id.
pub(crate) fn wake_wait_span_identity(
    scope: &AgentTaskScope,
    context: &AgentTelemetryContext,
    admitted: u64,
) -> Option<AgentTraceContext> {
    agent_durable_span_identity(
        context,
        &[
            "wait",
            AGENT_WAIT_KIND_WAKE,
            &scope.key(),
            &admitted.to_string(),
        ],
    )
}

/// The agent an idle continuous root reads on its settle pass (issue #236):
/// its epoch spec's assignee, while no epoch runs.
///
/// A root that admits no epoch receives no cancelled result, so
/// [`continuous_epoch_agent`]'s read on accepting one never comes for a
/// paused goal, a `Proposed` one, or an `Active` one whose triggers stopped.
/// This names the agent that ends such a root. It names none:
///
/// - for a root that is terminal or already carries a cancellation marker:
///   there is nothing left to end. Nor for one whose gate is retired or
///   expired ([`continuous_epoch_agent`]);
/// - for a task that is not continuous, or whose goal has no epoch spec:
///   there is no epoch agent to read;
/// - while the root's wake controller lists an active occurrence. Admission
///   puts the occurrence there and only its release takes it out, so a wake
///   that admits, coalesces or pends behind a running epoch finds one active
///   at its own command's settle pass and reads nothing. A running epoch
///   ends through its own cancelled result instead. A root with no
///   controller is idle. The one exception is an occurrence released by
///   hand (`CompleteWakeOccurrence`) while its epoch still runs: the list is
///   empty then, so the root reads, and a terminated agent's live epoch
///   still ends through its own settle step;
/// - when the root is agent-owned and the epoch assignee is its own agent,
///   its assignment's or else its assignee: the settle pass's
///   terminated-agent step reads that one under its own rules
///   ([`task_lifecycle_agent`]), so each agent is read once a pass. An
///   agent-owned root whose epochs go to a different agent reads that agent
///   here, and so does a human-owned root, whatever its assignee, since that
///   step reads no agent for it.
///
/// [`AgentTaskEntityStore::observe_idle_continuous_root`] asks this again
/// inside its commit, against the record the pass holds, so a change an
/// earlier step of the same pass made (a marker, say) commits nothing. A
/// concurrent writer is fenced by the compare-and-set instead.
fn idle_continuous_epoch_agent(task: &AgentTask) -> Option<AgentId> {
    let epoch_agent = continuous_epoch_agent(task)?;
    if task
        .wake_controller
        .as_ref()
        .is_some_and(|controller| !controller.active().is_empty())
    {
        return None;
    }
    // Only an agent-owned root's own agent is read by the terminated-agent
    // step; a human-owned root may carry an assignee that step never reads.
    let own_agent = task
        .definition
        .is_agent_owned()
        .then(|| {
            task.assignment
                .as_ref()
                .map(|assignment| &assignment.agent)
                .or(task.assignee.as_ref())
        })
        .flatten();
    if own_agent == Some(&epoch_agent) {
        return None;
    }
    Some(epoch_agent)
}

/// The operation id a task's cancellation for its terminated agent is
/// recorded under (issue #231), derived from the task alone: the settle
/// pass's terminated-agent step, the assignment decision, and a continuous
/// root's cancelled-epoch step — whichever reaches the task — record the
/// same request.
fn agent_terminated_operation_id(scope: &AgentTaskScope) -> AgentTaskResult<AgentOperationId> {
    Ok(AgentOperationId::new(
        AgentOperationKind::Command,
        [
            scope.tenant().as_str(),
            scope.task().as_str(),
            AGENT_TERMINATED_CODE,
        ],
    )?)
}

/// The bounded outcome echo one applied team-claim exchange returns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTeamClaimApplyOutcome {
    /// The task's status once the transition committed.
    pub status: AgentTaskStatus,
    /// The claim the arbitration recorded or echoed.
    pub claim: crate::identity::AgentTeamClaimId,
    /// The task's claim fence after the transition.
    pub epoch: u64,
}

/// Payload type of the team-claim outcome echo.
pub const AGENT_TEAM_CLAIM_OUTCOME_PAYLOAD_TYPE: &str = "rakka.agent.TeamClaimOutcome";

/// Applies one delivered team-claim exchange: the task-side arbitration of a
/// board decision ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// The reply means "claim recorded", never "assignment made" — the receiving
/// entity's local-progress pass decides the assignment right after this, and
/// the outcome returns by the claim-result exchange.
fn apply_team_claim(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let command: crate::coordination::AgentTeamClaimCommand = match envelope
        .payload()
        .decode(crate::coordination::AGENT_TEAM_CLAIM_PAYLOAD_TYPE)
    {
        Ok(command) => command,
        Err(error) => return refuse(state, error.code(), error.to_string()),
    };
    // The initiator must be the team the command names: a board decision
    // about team T sent by anything but T's entity is forged.
    match envelope.initiator() {
        AgentEntityAddress::Team(scope) if scope == &command.team => {}
        _ => {
            return refuse(
                state,
                "team-claim-forged",
                "a team claim must be initiated by the team it names".to_string(),
            )
        }
    }
    let applied = match &command.action {
        crate::coordination::AgentTeamClaimAction::Claim { member } => {
            record_team_claim(state, envelope.operation_id(), &command, member, now)
        }
        crate::coordination::AgentTeamClaimAction::Release => {
            release_team_claim(state, envelope.operation_id(), &command, now)
        }
    };
    match applied {
        Ok(outcome) => AgentExchangeResult::accepted(
            AgentExchangePayload::encode(AGENT_TEAM_CLAIM_OUTCOME_PAYLOAD_TYPE, &outcome)
                .unwrap_or_else(|_| {
                    AgentExchangePayload::empty(AGENT_TEAM_CLAIM_OUTCOME_PAYLOAD_TYPE)
                }),
        ),
        Err(error) => refuse(state, error.code(), error.to_string()),
    }
}

/// Records one board claim: validates the decision against durable state and
/// points the task's assignee at the claimant
/// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// Atomically validate-then-mutate: a refusal leaves the task exactly as it
/// found it, which is what lets the board treat a definitive refusal as
/// proof no claim was recorded. A replay matching the recorded claim id
/// accepts idempotently — the materialized claim is the deduplication echo
/// past the journal's bounded window, checked before every guard including
/// the terminal one. The epoch fence closes courier reordering: a stale
/// board decision refuses however well formed it is.
fn record_team_claim(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    command: &crate::coordination::AgentTeamClaimCommand,
    member: &AgentId,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentTeamClaimApplyOutcome> {
    let task = state
        .task
        .as_mut()
        .ok_or(AgentTaskError::TeamClaimRefused {
            code: "team-claim-task-unknown",
            message: "no task exists under this scope".to_string(),
        })?;
    if let Some(existing) = task.team_claim.as_deref() {
        if existing.claim == command.claim {
            return Ok(AgentTeamClaimApplyOutcome {
                status: task.status,
                claim: existing.claim.clone(),
                epoch: task.team_claim_fence,
            });
        }
    }
    if task.team.as_ref() != Some(command.team.team()) {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-wrong-team",
            message: "the task is not governed by this team's board".to_string(),
        });
    }
    if !task.definition.is_agent_owned() {
        // The record-level half of the door `create_task` now closes (the
        // human-owned + team pairing is refused at creation): a claim
        // accepted here would latch `Initiated` forever, because the
        // assignment decision requires agent ownership and so never runs,
        // no claim result is ever owed back to the board, and the unclaimed
        // horizon requires `Created` — all while durably falsifying
        // `assignee` on a task a human answers. Deliberately refused under
        // the *registered* wrong-team code rather than a fresh one: the
        // team's `check_settle` enumerates the claim codes it may settle,
        // so a code deployed boards do not know would leave the claim
        // exchange re-driving forever, while `team-claim-wrong-team`
        // already closes the board entry `Done` — exactly right for a task
        // no board can ever assign. The message carries the true reason.
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-wrong-team",
            message: "the task is human-owned; a board claim can only assign an agent-owned task"
                .to_string(),
        });
    }
    if command.epoch <= task.team_claim_fence {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-stale-epoch",
            message: format!(
                "the decision's epoch {} is not above the recorded fence {}",
                command.epoch, task.team_claim_fence
            ),
        });
    }
    if task.status.is_terminal() {
        let detail = task.terminal_reason.as_ref().map_or_else(
            || task.status.to_string(),
            |reason| reason.code().to_string(),
        );
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-task-terminal",
            message: format!("the task is terminal: {detail}"),
        });
    }
    if task.cancellation.is_some() {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-task-cancelling",
            message: "the task's cancellation is propagating; no claim can be recorded".to_string(),
        });
    }
    if task_handoff_pending(task) {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-handoff-pending",
            message: "the task carries an unresolved handoff".to_string(),
        });
    }
    // An offered generation belongs to the decision the board is
    // superseding; refusing keeps exactly one generation in flight
    // ever, and the board reopens for a retry after the offer resolves.
    check_assignment_free(task, "team-claim-assignment-inflight")?;
    if task.team_claims >= task.definition.limits.max_team_claims {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-limit-exceeded",
            message: format!(
                "the task already recorded its maximum of {} board claims",
                task.definition.limits.max_team_claims
            ),
        });
    }

    // A superseding claim replaces a pending predecessor whose generation
    // never minted — a transfer's prior claimant, or an expired-lease steal.
    // The board recorded the supersession in the same compare-and-set that
    // committed this decision, so the predecessor has no board slot left to
    // report into and its materialized record is simply replaced; the chain
    // is history.
    //
    // Bounds are checked over the fully recorded claim, and a failure
    // restores every touched field before the refusal leaves: the accept
    // path persists state even under a refusal, and the board treats a
    // definitive refusal as proof no claim was recorded.
    let previous_claim = task.team_claim.take();
    let previous_claims = task.team_claims;
    let previous_fence = task.team_claim_fence;
    let previous_assignee = task.assignee.take();
    let previous_refusal = task.last_refusal.take();
    task.team_claim = Some(Box::new(AgentTaskTeamClaim {
        claim: command.claim.clone(),
        team: command.team.clone(),
        member: member.clone(),
        epoch: command.epoch,
        target_generation: None,
        status: AgentTaskTeamClaimStatus::Initiated,
        result_settled: false,
        recorded_at: now,
        settled_at: None,
    }));
    task.team_claims += 1;
    task.team_claim_fence = command.epoch;
    task.assignee = Some(member.clone());
    let status = task.status;
    if let Err(error) = task.check_bounds(0) {
        task.team_claim = previous_claim;
        task.team_claims = previous_claims;
        task.team_claim_fence = previous_fence;
        task.assignee = previous_assignee;
        task.last_refusal = previous_refusal;
        return Err(error);
    }
    state.updated_at = now;
    let claim_id = command.claim.clone();
    let member = member.clone();
    let operation = operation_id.clone();
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::TeamClaimRecorded,
            operation,
            status,
            now,
        )
        .with_detail(format!("{claim_id} -> {member}"))
    });
    Ok(AgentTeamClaimApplyOutcome {
        status,
        claim: command.claim.clone(),
        epoch: command.epoch,
    })
}

/// Releases one pending board claim before its assignment accepted.
///
/// Valid only pre-mint: an offered generation refuses in-flight (the entry
/// restores and the release may be retried once the offer resolves), and an
/// accepted assignment refuses owned — ownership leaves the board only
/// through task-side outcomes. The release's outcome rides the reply home;
/// no claim-result exchange is owed for it.
fn release_team_claim(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    command: &crate::coordination::AgentTeamClaimCommand,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentTeamClaimApplyOutcome> {
    let task = state
        .task
        .as_mut()
        .ok_or(AgentTaskError::TeamClaimRefused {
            code: "team-claim-task-unknown",
            message: "no task exists under this scope".to_string(),
        })?;
    let Some(existing) = task
        .team_claim
        .as_deref()
        .filter(|claim| claim.claim == command.claim)
    else {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-release-unknown",
            message: "the task holds no such claim to release".to_string(),
        });
    };
    if existing.status == AgentTaskTeamClaimStatus::Accepted {
        // Ownership leaves the board only through task-side outcomes: a
        // release that raced the acceptance refuses owned even though the
        // claim is settled, so the board marks the entry owned instead of
        // reopening an entry whose task is durably in progress.
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-already-owned",
            message: format!(
                "claim {} is accepted by {}",
                existing.claim, existing.member
            ),
        });
    }
    if existing.is_settled() {
        // The release replayed past the journal window; the recorded
        // resolution stands.
        return Ok(AgentTeamClaimApplyOutcome {
            status: task.status,
            claim: existing.claim.clone(),
            epoch: task.team_claim_fence,
        });
    }
    if command.epoch <= task.team_claim_fence {
        return Err(AgentTaskError::TeamClaimRefused {
            code: "team-claim-stale-epoch",
            message: format!(
                "the release's epoch {} is not above the recorded fence {}",
                command.epoch, task.team_claim_fence
            ),
        });
    }
    check_assignment_free(task, "team-release-assignment-inflight")?;

    let claim = task
        .team_claim
        .as_deref_mut()
        .expect("the claim was matched above");
    claim.status = AgentTaskTeamClaimStatus::Refused {
        code: "team-claim-released".to_string(),
    };
    claim.settled_at = Some(now);
    claim.result_settled = true;
    let claim_id = claim.claim.clone();
    let member = claim.member.clone();
    task.team_claim_fence = command.epoch;
    task.assignee = None;
    let status = task.status;
    state.updated_at = now;
    let operation = operation_id.clone();
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::TeamClaimRefused,
            operation,
            status,
            now,
        )
        .with_detail(format!("{claim_id} released by {member}"))
    });
    Ok(AgentTeamClaimApplyOutcome {
        status,
        claim: command.claim.clone(),
        epoch: command.epoch,
    })
}

/// Resolves the pending team claim as refused: clears the assignee back to
/// the board-pending posture and settles the claim under a stable code.
///
/// The claim gets exactly one assignment-generation attempt — the handoff
/// single-attempt precedent: every definitive refusal of that attempt (the
/// run's own refusal, a readiness or affordability refusal, an exhausted
/// assignment budget, a cancellation arriving before the generation minted)
/// resolves through this one helper, and the owed claim-result exchange
/// carries the code back to the board, which reopens the entry. Escrow is
/// deliberately untouched: the caller that released a refused generation
/// already released it, and no other caller minted one.
fn resolve_team_claim_refusal(
    state: &mut AgentTaskState,
    code: &str,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let task = state.task_mut()?;
    let Some(claim) = task
        .team_claim
        .as_deref_mut()
        .filter(|claim| !claim.is_settled())
    else {
        return Ok(Vec::new());
    };
    let detail = bounded_detail(code);
    claim.status = AgentTaskTeamClaimStatus::Refused {
        code: detail.clone(),
    };
    claim.settled_at = Some(now);
    let claim_id = claim.claim.clone();
    let member = claim.member.clone();
    let operation_id =
        crate::coordination::team_claim_result_operation_id(scope.tenant(), &claim_id)?;
    task.assignee = None;
    let status = task.status;
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::TeamClaimRefused,
            operation_id,
            status,
            now,
        )
        .with_detail(format!("{claim_id} {member}: {detail}"))
    });
    Ok(owed_team_claim_result(state, now)?.into_iter().collect())
}

/// The claim-result exchange the task owes its claim's team, when it owes
/// one now ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// Owed exactly once per claim — the resolution is absorbing, first writer
/// wins — and re-derived by every settle pass until the exchange settles:
/// the journal's initiation record is the once-guard inside its bounded
/// window, and the claim's `result_settled` marker is the durable
/// once-guard past it.
fn owed_team_claim_result(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(None);
    };
    let Some(claim) = task.team_claim.as_deref() else {
        return Ok(None);
    };
    if !claim.is_settled() || claim.result_settled {
        return Ok(None);
    }
    let operation_id =
        crate::coordination::team_claim_result_operation_id(state.scope.tenant(), &claim.claim)?;
    if state.journal.has_initiated(&operation_id) {
        return Ok(None);
    }
    let outcome = match &claim.status {
        AgentTaskTeamClaimStatus::Initiated => return Ok(None),
        AgentTaskTeamClaimStatus::Accepted => {
            let Some(generation) = claim.target_generation else {
                // An accepted claim always recorded its minted generation;
                // absent one there is nothing coherent to report.
                return Ok(None);
            };
            crate::coordination::AgentTeamClaimOutcome::Activated {
                generation,
                run: run_id_for_assignment(state.scope.task(), generation)?,
                member: claim.member.clone(),
            }
        }
        AgentTaskTeamClaimStatus::Refused { code } => {
            crate::coordination::AgentTeamClaimOutcome::Refused { code: code.clone() }
        }
    };
    let notice = crate::coordination::AgentTeamClaimResultNotice {
        task: state.scope.clone(),
        claim: claim.claim.clone(),
        epoch: claim.epoch,
        outcome,
    };
    let payload = AgentExchangePayload::encode(
        crate::coordination::AGENT_TEAM_CLAIM_RESULT_PAYLOAD_TYPE,
        &notice,
    )?;
    Ok(Some(
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::TeamClaimResult,
            AgentEntityAddress::Task(state.scope.clone()),
            AgentEntityAddress::Team(claim.team.clone()),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?
        .with_telemetry(task.telemetry.clone()),
    ))
}

/// Marks the claim-result exchange settled on the claim provenance: the
/// durable once-guard past the journal's bounded deduplication window.
///
/// The marker settles only when the settled envelope's operation id is the
/// one the *currently materialized* claim derives, exactly as the handoff
/// marker does: a settled claim can be replaced by a successor, and a late
/// settlement of the predecessor's exchange must not quiesce the
/// successor's owed result.
fn settle_team_claim_result_exchange(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) {
    let owed = state
        .task()
        .and_then(|task| task.team_claim.as_deref())
        .and_then(|claim| {
            crate::coordination::team_claim_result_operation_id(state.scope.tenant(), &claim.claim)
                .ok()
        });
    if owed.as_ref() != Some(envelope.operation_id()) {
        return;
    }
    let mut settled = false;
    if let Ok(task) = state.task_mut() {
        if let Some(claim) = task.team_claim.as_deref_mut() {
            if claim.is_settled() && !claim.result_settled {
                claim.result_settled = true;
                settled = true;
            }
        }
    }
    if settled {
        state.updated_at = now;
    }
}

/// The terminal notice the task owes its governing team's board, when it
/// owes one now ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
///
/// Owed exactly once per task — terminality is absorbing and the governing
/// team is immutable creation provenance — and re-derived by every settle
/// pass until the exchange settles: the journal's initiation record is the
/// once-guard inside its bounded window, and the task's
/// `team_terminal_notice_settled` marker is the durable once-guard past it.
/// This is what closes the board entry eagerly; before it, a terminal
/// task's entry closed only through a member's refused claim attempt.
fn owed_team_terminal_notice(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(None);
    };
    let Some(team) = task.team.as_ref() else {
        return Ok(None);
    };
    if !task.status.is_terminal() || task.team_terminal_notice_settled {
        return Ok(None);
    }
    let operation_id = crate::coordination::team_terminal_notice_operation_id(
        state.scope.tenant(),
        team,
        state.scope.task(),
    )?;
    if state.journal.has_initiated(&operation_id) {
        return Ok(None);
    }
    let notice = crate::coordination::AgentTeamTerminalNotice {
        task: state.scope.clone(),
        status: task.status,
        terminal_reason: task
            .terminal_reason
            .as_ref()
            .map(AgentTaskTerminalReason::code)
            .unwrap_or("terminal")
            .to_string(),
    };
    let payload = AgentExchangePayload::encode(
        crate::coordination::AGENT_TEAM_TERMINAL_NOTICE_PAYLOAD_TYPE,
        &notice,
    )?;
    Ok(Some(
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::TeamTerminalNotice,
            AgentEntityAddress::Task(state.scope.clone()),
            AgentEntityAddress::Team(crate::identity::AgentTeamScope::new(
                state.scope.tenant().clone(),
                team.clone(),
            )?),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?
        .with_telemetry(task.telemetry.clone()),
    ))
}

/// Marks the team terminal notice settled on the task: the durable
/// once-guard past the journal's bounded deduplication window.
///
/// The marker settles only when the settled envelope's operation id is the
/// one the task currently derives — the same discipline as the claim-result
/// marker, kept even though `(team, task)` is immutable, so the guard never
/// depends on that immutability holding elsewhere.
fn settle_team_terminal_notice_exchange(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) {
    let owed = state.task().and_then(|task| {
        let team = task.team.as_ref()?;
        crate::coordination::team_terminal_notice_operation_id(
            state.scope.tenant(),
            team,
            state.scope.task(),
        )
        .ok()
    });
    if owed.as_ref() != Some(envelope.operation_id()) {
        return;
    }
    let mut settled = false;
    if let Ok(task) = state.task_mut() {
        if task.status.is_terminal() && !task.team_terminal_notice_settled {
            task.team_terminal_notice_settled = true;
            settled = true;
        }
    }
    if settled {
        state.updated_at = now;
    }
}

/// The continuous root control task a wake command must address, or the
/// refusal it answers instead.
///
/// Every wake transition shares these fences: the task must exist, must not be
/// terminal, and must coordinate a continuous goal.
fn continuous_task_mut(state: &mut AgentTaskState) -> AgentTaskResult<&mut AgentTask> {
    let scope = state.scope.clone();
    let task = state
        .task
        .as_mut()
        .ok_or(AgentTaskError::NotCreated { scope })?;
    if task.status.is_terminal() {
        return Err(AgentTaskError::Terminal {
            status: task.status,
        });
    }
    if !task.goal_mode.is_continuous() {
        return Err(AgentTaskError::WakeNotContinuous);
    }
    Ok(task)
}

/// The command an [`AgentExchangeKind::EpochResult`] exchange carries to the
/// continuous root control task: one completed epoch's terminal outcome,
/// consumption, and evidence reference
/// ([specification 8.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// Epoch completion returns evidence to the controller and never by itself
/// terminates the continuous goal; the controller releases the wake, settles
/// the epoch's escrow, and promotes whatever the release makes admittable. A
/// goal evaluation the result carries ([`Self::verdict`]) is the configured
/// evaluator's verdict, not the epoch's completion (issue #293).
/// A result that reports `Cancelled` also has the controller read its epoch
/// agent once the result has committed, and a terminated one ends the goal
/// (issue #231): its every later epoch would be cancelled too.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentEpochResult {
    /// The wake whose epoch completed.
    pub wake: AgentWakeId,
    /// The epoch's derived child task.
    pub task: AgentTaskId,
    /// The epoch task's terminal status.
    pub status: AgentTaskStatus,
    /// What the epoch consumed, settled up from its own ledger.
    pub consumed: AgentBudgetConsumption,
    /// The accepted result's fingerprint, when the epoch produced one.
    pub result_digest: Option<AgentContentDigest>,
    /// The goal evaluation the epoch's task kept from its run, when it kept
    /// one (issue #293): the root decides its goal from it. Left out when
    /// there is none, so a result with no verdict keeps the bytes every
    /// earlier build sent, and an earlier root that receives one ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<Box<crate::evaluation::AgentGoalEvaluationRecord>>,
}

/// The epoch-result exchange one completed epoch task owes its controller,
/// when it owes one now.
///
/// An epoch owes its result exactly once, after its own ledger closed — the
/// run's settlement and return have both applied, so the consumption it
/// reports is what its parent settles, never an early under-count. The
/// journal's initiation record is the once-guard: whichever transition
/// observes the closed ledger first owes the exchange, and every later
/// observer finds it initiated.
fn owed_epoch_result(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(None);
    };
    if !task.status.is_terminal() {
        return Ok(None);
    }
    let (Some(wake), Some(parent), Some(goal)) = (&task.wake, &task.parent, &task.goal) else {
        return Ok(None);
    };
    if task.escrow.outstanding().count() > 0 {
        // The run has not settled and returned its escrow yet; reporting now
        // would under-count what the parent settles.
        return Ok(None);
    }
    // A construction failure from here on is loud: the transition that owed
    // nothing when it should have would silently orphan the controller's
    // active occurrence. Refusing lets the exchange or command re-drive.
    let operation_id = epoch_result_operation_id(state.scope.tenant(), goal, wake)?;
    if state.journal.has_initiated(&operation_id) {
        return Ok(None);
    }
    let parent_scope = AgentTaskScope::new(state.scope.tenant().clone(), parent.clone())?;
    let result = AgentEpochResult {
        wake: wake.clone(),
        task: state.scope.task().clone(),
        status: task.status,
        consumed: *task.escrow.consumed(),
        result_digest: task
            .accepted_result
            .as_ref()
            .map(|accepted| accepted.digest.clone()),
        verdict: task.epoch_verdict.clone(),
    };
    let payload = AgentExchangePayload::encode(AGENT_EPOCH_RESULT_PAYLOAD_TYPE, &result)?;
    Ok(Some(
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::EpochResult,
            AgentEntityAddress::Task(state.scope.clone()),
            AgentEntityAddress::Task(parent_scope),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?
        .with_telemetry(task.telemetry.clone()),
    ))
}

/// The payload an [`AgentExchangeKind::DelegationResult`] exchange carries to
/// the parent run: one delegated child task's terminal outcome, as bounded
/// references only ([specification 8.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// A child's terminal state is evidence returned to the parent — never a goal
/// decision, and never the child's content: the digest fingerprints the
/// accepted result, and the child task id is the authorized-query handle for
/// anything more ([`crate::query::authorized_agent_goal_view`] assembles the
/// goal-wide view those handles key into).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentDelegationReport {
    /// The delegation whose child reports.
    pub delegation: AgentDelegationId,
    /// The reporting child task.
    pub child_task: AgentTaskId,
    /// The run that served the child's terminal assignment, when it was ever
    /// assigned one.
    #[serde(default)]
    pub child_run: Option<AgentRunId>,
    /// The child task's terminal status.
    pub status: AgentTaskStatus,
    /// The child's stable terminal-reason code, when it recorded one.
    #[serde(default)]
    pub terminal_reason: Option<String>,
    /// The accepted result's fingerprint, when the child produced one.
    #[serde(default)]
    pub result_digest: Option<AgentContentDigest>,
    /// Descendant tasks the child's own subtree created, from its settled
    /// ledger. Recorded on the parent's cell for a later slice to credit
    /// unused sub-quota; slice 4.4 never credits.
    #[serde(default)]
    pub descendants_created: u64,
}

/// The command an [`AgentExchangeKind::DelegationCancel`] exchange carries to
/// a delegated child task: the parent run's durable cancellation request
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// The request names the delegation the parent's cell recorded, so the child
/// authenticates it against its own delegation provenance — a sender that is
/// not the recorded parent run, or a delegation the child does not carry, is
/// a forged request refused definitively.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDelegationCancelRequest {
    /// The delegation whose child is asked to cancel.
    pub delegation: AgentDelegationId,
    /// The child task the parent's cell created.
    pub child_task: AgentTaskId,
    /// The bounded reason recorded on the child's cancellation marker.
    pub reason: String,
}

/// The child task's durable receipt replying to an
/// [`AgentExchangeKind::DelegationCancel`].
///
/// Acceptance means the child durably recorded the request — its own
/// cancellation marker is set, or it was already terminal. The child's
/// terminal outcome still arrives separately as its
/// [`AgentExchangeKind::DelegationResult`]; an accepted receipt is never
/// proof the child's started effects stopped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDelegationCancelReceipt {
    /// The child task that recorded the request.
    pub child_task: AgentTaskId,
    /// The status the child held after recording it: nonterminal while its
    /// own wind-down propagates, or the terminal status the request found.
    pub status: AgentTaskStatus,
}

/// The delegation-result exchange one terminal delegated child owes its
/// parent run, when it owes one now.
///
/// Owed exactly once, after the child's own ledger closed — the run's
/// settlement and return have both applied, so the consumption-derived
/// fields are final. The journal's initiation record is the once-guard,
/// exactly as the epoch result's.
fn owed_delegation_result(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(None);
    };
    if !task.status.is_terminal() {
        return Ok(None);
    }
    let Some(provenance) = task.delegation.as_deref() else {
        return Ok(None);
    };
    if task.escrow.outstanding().count() > 0 {
        // The child's run has not settled and returned its escrow yet;
        // reporting now would carry a non-final consumption.
        return Ok(None);
    }
    let operation_id = crate::delegation::delegation_result_operation_id(
        state.scope.tenant(),
        &provenance.delegation,
    )?;
    if state.journal.has_initiated(&operation_id) {
        return Ok(None);
    }
    let child_run = (task.assignment_generation != AgentAssignmentGeneration::UNASSIGNED)
        .then(|| run_id_for_assignment(state.scope.task(), task.assignment_generation))
        .transpose()?;
    let report = AgentDelegationReport {
        delegation: provenance.delegation.clone(),
        child_task: state.scope.task().clone(),
        child_run,
        status: task.status,
        terminal_reason: task
            .terminal_reason
            .as_ref()
            .map(|reason| reason.code().to_string()),
        result_digest: task
            .accepted_result
            .as_ref()
            .map(|accepted| accepted.digest.clone()),
        descendants_created: task.escrow.consumed().descendants,
    };
    let payload = AgentExchangePayload::encode(AGENT_DELEGATION_RESULT_PAYLOAD_TYPE, &report)?;
    Ok(Some(
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::DelegationResult,
            AgentEntityAddress::Task(state.scope.clone()),
            AgentEntityAddress::Run(provenance.parent_run.clone()),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?
        .with_telemetry(task.telemetry.clone()),
    ))
}

/// The dependency-registration exchanges this task owes its upstreams right
/// now: one per unresolved forward edge whose registration has not settled
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// Pure over durable state: the journal's initiation record guards the
/// bounded window, and the edge's `registration_settled` marker quiesces the
/// derivation past it. A terminal or cancelling task registers nothing — an
/// outcome could no longer move it. Edges persisted before the registry
/// existed carry an unsettled marker, so an unresolved pre-registry edge
/// registers itself on the next settle pass.
fn owed_dependency_registrations(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(Vec::new());
    };
    if task.status.is_terminal() || task.cancellation.is_some() {
        return Ok(Vec::new());
    }
    let mut owed = Vec::new();
    for edge in task.dependencies.values() {
        if edge.outcome.is_some() || edge.registration_settled {
            continue;
        }
        let operation_id = dependency_registration_operation_id(
            state.scope.tenant(),
            &edge.dependency,
            state.scope.task(),
        )?;
        if state.journal.has_initiated(&operation_id) {
            continue;
        }
        let upstream = AgentTaskScope::new(state.scope.tenant().clone(), edge.dependency.clone())?;
        let registration = AgentDependencyRegistration {
            dependent: state.scope.clone(),
            upstream: edge.dependency.clone(),
            policy: edge.policy,
        };
        let payload = AgentExchangePayload::encode(
            AGENT_DEPENDENCY_REGISTRATION_PAYLOAD_TYPE,
            &registration,
        )?;
        owed.push(
            AgentExchangeEnvelope::new(
                operation_id.clone(),
                AgentExchangeKind::DependencyRegistration,
                AgentEntityAddress::Task(state.scope.clone()),
                AgentEntityAddress::Task(upstream),
                payload,
                AgentCorrelationId::new(operation_id.as_str()),
                now,
            )?
            .with_telemetry(task.telemetry.clone()),
        );
    }
    Ok(owed)
}

/// The dependency-outcome notifications a terminal task owes its registered
/// dependents right now
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)) — owed
/// immediately at the terminal commit, with no escrow gate: the status, the
/// terminal reason, and the result digest are all absorbing the moment
/// [`terminate`] commits, unlike a delegation report's consumption-derived
/// fields. The journal's initiation record guards the bounded window; the
/// registry entry's `outcome_settled` marker quiesces the derivation past
/// it.
///
/// At most `budget` notifications are derived per call, so a registry larger
/// than the journal's free pending slots defers the remainder to a later round
/// or pass rather than failing the terminal transition outright
/// ([`owed_exchange_budget`]).
fn owed_dependent_outcomes(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
    budget: usize,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(Vec::new());
    };
    if !task.status.is_terminal() {
        return Ok(Vec::new());
    }
    let Some(outcome) = AgentTaskDependencyOutcome::from_terminal_status(task.status) else {
        return Ok(Vec::new());
    };
    let mut owed = Vec::new();
    for record in task.dependents.values() {
        if owed.len() >= budget {
            // Out of journal headroom, not out of dependents: the rest are
            // owed by a later round or pass. See [`owed_exchange_budget`].
            break;
        }
        if record.outcome_settled {
            continue;
        }
        let operation_id = dependency_outcome_operation_id(
            state.scope.tenant(),
            state.scope.task(),
            &record.dependent,
        )?;
        if state.journal.has_initiated(&operation_id) {
            continue;
        }
        let dependent =
            AgentTaskScope::new(state.scope.tenant().clone(), record.dependent.clone())?;
        let notice = AgentDependencyOutcomeNotice {
            upstream: state.scope.clone(),
            outcome,
            terminal_reason: task
                .terminal_reason
                .as_ref()
                .map(|reason| reason.code().to_string()),
            result_digest: task
                .accepted_result
                .as_ref()
                .map(|accepted| accepted.digest.clone()),
        };
        let payload = AgentExchangePayload::encode(AGENT_DEPENDENCY_OUTCOME_PAYLOAD_TYPE, &notice)?;
        owed.push(
            AgentExchangeEnvelope::new(
                operation_id.clone(),
                AgentExchangeKind::DependencyOutcome,
                AgentEntityAddress::Task(state.scope.clone()),
                AgentEntityAddress::Task(dependent),
                payload,
                AgentCorrelationId::new(operation_id.as_str()),
                now,
            )?
            .with_telemetry(task.telemetry.clone()),
        );
    }
    Ok(owed)
}

/// How many further exchanges this task may owe in one transition without
/// overflowing the journal's bounded pending list, given the `reserved`
/// envelopes the calling transition already owes.
///
/// Recording an owed exchange fails the *whole* transition on overflow rather
/// than dropping the exchange, so a derivation that produces a batch — the
/// outcome notifications a terminal task owes its dependents — has to fit
/// itself to what is free, or a task with a full dependency graph could not
/// terminalize at all. The dependent registry and the forward edges are each
/// bounded by their own ceiling and share one pending list, and a terminal
/// task's registrations are withdrawn before this is consulted
/// ([`withdraw_moot_registrations`]), so in practice the budget binds only a
/// task that owes an unusual amount of other work at the same moment.
///
/// Fitting is safe because the derivation is pure over durable state: the
/// registry entry's `outcome_settled` marker survives the transition, so a
/// notification that does not fit here is owed later instead: by the same
/// pass's second round (issue #281), or by the next settle pass. Deferral,
/// never loss.
fn owed_exchange_budget(state: &AgentTaskState, reserved: usize) -> usize {
    AGENT_EXCHANGE_PENDING_CAPACITY
        .saturating_sub(state.journal.outstanding_count())
        .saturating_sub(reserved)
}

/// Withdraws the dependency registrations a task can no longer act on, and
/// reports how many it dropped.
///
/// A registration exists to make an upstream owe this task an outcome
/// notification. A terminal task consumes no outcome — [`owed_dependency_registrations`]
/// already derives nothing for one — so an outstanding registration is dead
/// weight holding a pending slot that this task's *own* notifications to its
/// dependents need. Both sides of the graph are bounded by the same ceiling
/// and the pending list is smaller than their sum, which is exactly the case
/// this reclaims.
fn withdraw_moot_registrations(state: &mut AgentTaskState) -> usize {
    let Some(task) = state.task.as_ref() else {
        return 0;
    };
    if !task.status.is_terminal() {
        return 0;
    }
    let operations: Vec<AgentOperationId> = task
        .dependencies
        .values()
        .filter_map(|edge| {
            dependency_registration_operation_id(
                state.scope.tenant(),
                &edge.dependency,
                state.scope.task(),
            )
            .ok()
        })
        .collect();
    operations
        .iter()
        .filter(|operation| state.journal.withdraw(operation))
        .count()
}

/// Every child report a terminal task owes right now: the epoch result to a
/// wake controller, the delegation result to a delegating parent run, the
/// terminal notice to its governing team's board, and the dependency
/// outcomes its registered dependents wait on. One consult point, so every
/// transition that can terminalize a task or close its ledger owes all of
/// them from the same compare-and-set.
///
/// `reserved` is how many envelopes the calling transition already owes; the
/// dependent notifications fit themselves into what is left of the journal's
/// pending list ([`owed_exchange_budget`]).
fn owed_child_reports(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
    reserved: usize,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let mut owed = Vec::new();
    owed.extend(owed_epoch_result(state, now)?);
    owed.extend(owed_delegation_result(state, now)?);
    owed.extend(owed_team_terminal_notice(state, now)?);
    let budget = owed_exchange_budget(state, reserved.saturating_add(owed.len()));
    owed.extend(owed_dependent_outcomes(state, now, budget)?);
    Ok(owed)
}

/// One epoch's end, as the controller that admitted its wake settles it.
struct EpochEnd<'a> {
    /// The wake the epoch was admitted for.
    wake: &'a AgentWakeId,
    /// How the epoch ended, for the failure streak and the stagnation detector.
    outcome: AgentEpochOutcomeClass,
    /// What the epoch consumed, settled against its escrow child.
    consumed: &'a AgentBudgetConsumption,
    /// The epoch's result fingerprint, when it produced one.
    digest: Option<AgentContentDigest>,
    /// The `epoch-settled` history entry's detail.
    detail: String,
    /// The operation the settlement is recorded under.
    operation_id: &'a AgentOperationId,
}

/// The root's escrow child for the epoch `wake` derives: the down-front
/// debit [`owe_epoch_creation`] opened under the epoch's generation-one run.
fn epoch_escrow_child(wake: &AgentWakeId) -> AgentTaskResult<AgentEscrowChildId> {
    let task = epoch_task_id_for_wake(wake)?;
    let run = run_id_for_assignment(&task, AgentAssignmentGeneration::new(1))?;
    Ok(AgentEscrowChildId::for_run(&run)?)
}

/// Settles one epoch's end on the controller that admitted its wake: settles
/// and returns the epoch's escrow, accounts the outcome, releases the wake,
/// and owes the promoted occurrence's epoch creation. The body
/// [`apply_epoch_result`] commits for an epoch's result, and the settle pass
/// for a refused epoch creation (issue #246).
///
/// It mutates before it can still fail, so callers run it on a scratch clone
/// and commit only a whole success.
///
/// The settlement takes an occurrence and an escrow child off the record, so
/// it checks the full bound; the growth reserve guards only the occurrence a
/// promotion adds, and a promotion that does not fit under it is dropped,
/// leaving the occurrence parked (issue #248).
fn settle_epoch_end(
    state: &mut AgentTaskState,
    end: EpochEnd<'_>,
    now: AgentTimestampMillis,
) -> AgentTaskResult<(
    Option<crate::wake::AgentWakeRelease>,
    Vec<AgentExchangeEnvelope>,
)> {
    let ended = state
        .task
        .as_ref()
        .is_some_and(|task| task.status.is_terminal() && task.goal_mode.is_continuous());
    if ended {
        return settle_ended_epoch_end(state, end, now);
    }
    apply_with_promotion_fallback(state, |state, promote| {
        let settled = settle_live_epoch_end(state, &end, now, promote)?;
        Ok(((settled.release, settled.owed), settled.promoted))
    })
}

/// Settles and returns the epoch's escrow, idempotently: a child the ledger
/// no longer knows was settled and returned by an earlier delivery.
fn settle_epoch_escrow(task: &mut AgentTask, end: &EpochEnd<'_>) -> AgentTaskResult<()> {
    let child = epoch_escrow_child(end.wake)?;
    match task.escrow.settle_child(&child, end.consumed) {
        Ok(_) => {
            task.escrow.return_child(&child)?;
        }
        Err(error) if error.code() == AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

/// [`settle_epoch_end`] on a control task that has ended: the settlement is
/// all an ended goal takes from its epoch (issue #181).
fn settle_ended_epoch_end(
    state: &mut AgentTaskState,
    end: EpochEnd<'_>,
    now: AgentTimestampMillis,
) -> AgentTaskResult<(
    Option<crate::wake::AgentWakeRelease>,
    Vec<AgentExchangeEnvelope>,
)> {
    let task = state.task_mut()?;
    settle_epoch_escrow(task, &end)?;
    // The place is released without a promotion; a wake that is no longer
    // active was released by hand.
    let release = match task
        .wake_controller
        .as_mut()
        .map(|controller| controller.release_ended(end.wake))
    {
        Some(Ok(release)) => Some(release),
        Some(Err(AgentWakeError::NotActive { .. })) | None => None,
        Some(Err(error)) => return Err(error.into()),
    };
    // The settlement takes a ledger child and an active occurrence off the
    // record and adds nothing to it; the history entry is kept beside the
    // record. An ended record has no growth to reserve for.
    task.check_bounds(0)?;
    state.updated_at = now;
    record_wake_history_with_digest(
        state,
        AgentTaskHistoryKind::EpochSettled,
        end.operation_id,
        end.detail,
        end.digest,
        now,
    );
    // This settlement may have closed the ended task's ledger, the gate its
    // own reports upward wait behind: a control task that is a delegated
    // child owes its parent run a result once it has ended and holds no
    // budget out. Owed here, in the transition that closes the ledger, as the
    // ledger exchanges owe it. A construction failure must not refuse the
    // settlement, which would leave the ledger open for good.
    let owed = match owed_child_reports(state, now, 0) {
        Ok(owed) => owed,
        Err(error) => {
            debug_assert!(false, "child-report construction failed: {error}");
            Vec::new()
        }
    };
    Ok((release, owed))
}

/// What a live root's epoch settlement did, before its bound is checked.
struct LiveEpochEnd {
    /// The wake's release, when it was still active.
    release: Option<crate::wake::AgentWakeRelease>,
    /// The promoted occurrence's owed epoch creation, if any.
    owed: Vec<AgentExchangeEnvelope>,
    /// Whether a parked occurrence was promoted into the place: the growth
    /// the reserve guards.
    promoted: bool,
}

/// Applies a wake-path transition that may promote a parked occurrence, and
/// checks the bound that fits what it did (issue #248).
///
/// `apply` runs first with promotion allowed, on a scratch clone, and reports
/// whether it promoted. A transition that promoted keeps the growth reserve,
/// since the promoted occurrence and its escrow are what the reserve is held
/// for; one that did not checks the full bound. A promotion that does not
/// fit under the reserve is dropped: `apply` runs again on the record it was
/// given, with promotion off, and checks the full bound. It restarts from
/// the record rather than undoing the promotion, which also charged the
/// goal's window. Any other error is returned as it is.
fn apply_with_promotion_fallback<T>(
    state: &mut AgentTaskState,
    apply: impl Fn(&mut AgentTaskState, bool) -> AgentTaskResult<(T, bool)>,
) -> AgentTaskResult<T> {
    let mut promoting = state.clone();
    let (value, promoted) = apply(&mut promoting, true)?;
    let reserve = if promoted {
        AGENT_TASK_STATE_GROWTH_RESERVE_BYTES
    } else {
        0
    };
    match promoting.task_mut()?.check_bounds(reserve) {
        Ok(()) => {
            *state = promoting;
            Ok(value)
        }
        Err(AgentTaskError::MaterializedStateTooLarge { .. }) if promoted => {
            let (value, _) = apply(state, false)?;
            state.task_mut()?.check_bounds(0)?;
            Ok(value)
        }
        Err(error) => Err(error),
    }
}

/// [`settle_epoch_end`] on a control task that has not ended, with no bound
/// check: [`apply_with_promotion_fallback`] checks the bound that fits what
/// it did. With `promote` off, the release promotes nothing, as an ended
/// goal's does.
fn settle_live_epoch_end(
    state: &mut AgentTaskState,
    end: &EpochEnd<'_>,
    now: AgentTimestampMillis,
    promote: bool,
) -> AgentTaskResult<LiveEpochEnd> {
    let scope = state.scope.clone();
    let task = continuous_task_mut(state)?;
    settle_epoch_escrow(task, end)?;

    // A cancelling task's result releases and admits nothing: its gate
    // is closed before the lifecycle is read below (issue #198).
    close_admission_on_cancellation(task);

    // Account the epoch's outcome *before* the release attempt, so the
    // raced-CompleteWakeOccurrence path — where the release answers
    // NotActive — still counts a failure exactly as its settlement still
    // counts. An escalation suspends here, and the release's own
    // promotion is gated by it in the same breath.
    let outcome_class = end.outcome;
    let policy = task
        .goal_mode
        .continuous()
        .expect("continuous_task_mut proved the mode")
        .wake_policy
        .policy()
        .clone();
    // The stagnation facts, read before the controller borrow: the
    // detector always accounts, but an action fires only against a goal
    // that is authorized or parked — the exhaustion executor's guards.
    let (stagnation_policy, stagnation_allowed) = match task.goal_state.as_deref() {
        Some(goal) => (
            goal.spec().spec().stagnation_policy.clone(),
            matches!(
                goal.status(),
                AgentGoalStatus::Active | AgentGoalStatus::Waiting
            ),
        ),
        None => (AgentGoalStagnationPolicy::default(), false),
    };
    // The goal's ledger, read after it settled what this epoch returned:
    // what it can pay for now decides whether a parked occurrence takes
    // the place this result frees (issue #179).
    let ledger_shortfall = epoch_ledger_gate(task);
    // A goal whose epoch spec cannot run (issue #238) releases without
    // promoting, as an ended goal does (issue #181); so does a settlement
    // whose promotion did not fit (issue #248).
    let promotes = promote && human_owned_epoch(task).is_none();
    let controller = task
        .wake_controller
        .get_or_insert_with(AgentWakeControllerState::new);
    let lifecycle_before = controller.lifecycle().status();
    controller.observe_lifecycle(&policy, now);
    controller.record_epoch_outcome(&policy, outcome_class, now);
    // The outcome accounting itself may have flipped the lifecycle — an
    // escalated failure streak auto-suspends — so the flip window spans
    // both the observation and the accounting. It deliberately excludes
    // the stagnation action below: a stagnation park is the contract
    // door's own wait, and projecting the gate's view of it would hand
    // the park to the wrong resume door.
    let lifecycle_flip =
        observed_lifecycle_history(lifecycle_before, controller.lifecycle().status());
    // Account the epoch's progress evidence. Only a completed epoch moves
    // the detector, so a stagnation trip and a failure flip can never
    // fire from one settlement.
    let tripped =
        controller.record_epoch_progress(&stagnation_policy, outcome_class, end.digest.as_ref());
    let stagnation = tripped.filter(|_| stagnation_allowed).map(|trigger| {
        let epochs = match trigger {
            AgentStagnationTrigger::RepeatedResult => {
                controller.lifecycle().repeated_result_epochs()
            }
            AgentStagnationTrigger::NoProgress => controller.lifecycle().no_progress_epochs(),
        };
        (trigger, epochs)
    });
    // A gate-closing action lands *before* the release, the failure
    // escalation's precedent: the release's promotion is gated by the
    // lifecycle in the same breath, so a closed gate releases the active
    // wake without promoting a coalesced occurrence nobody should admit.
    if let Some((trigger, _)) = stagnation {
        match stagnation_policy.action_for(trigger) {
            AgentGoalStagnationAction::Wait | AgentGoalStagnationAction::Escalate => {
                controller.suspend_by_policy(AgentGoalWaitReason::Stagnant { trigger }.code());
            }
            AgentGoalStagnationAction::Terminate => {
                controller.retire_by_policy();
            }
            AgentGoalStagnationAction::Continue | AgentGoalStagnationAction::Replan => {}
        }
    }

    // Release the wake. A wake that is no longer active was released by
    // an explicit CompleteWakeOccurrence; the settlement above still
    // counted.
    let released = if promotes {
        controller.release_within(&policy, end.wake, now, ledger_shortfall)
    } else {
        controller.release_ended(end.wake)
    };
    let release = match released {
        Ok(release) => Some(release),
        Err(AgentWakeError::NotActive { .. }) => None,
        Err(error) => return Err(error.into()),
    };
    // A result that arrives after its wake was released by hand frees no
    // place, but it returns budget. An occurrence that waited for that
    // budget is retried here: nothing else is promised to retry it.
    let admitted_next = match &release {
        Some(release) => release.admitted_next.clone(),
        None if promotes => controller.promote_admittable_within(&policy, now, ledger_shortfall),
        None => None,
    };
    controller.ensure_rewakes(&policy, now);

    let mut owed = Vec::new();
    if let Some(next) = &admitted_next {
        owed.push(owe_epoch_creation(&scope, task, next, now)?);
    }
    state.updated_at = now;
    let operation_id = end.operation_id;
    if let Some(kind) = lifecycle_flip {
        record_wake_history(state, kind, operation_id, "observed".to_string(), now);
        project_gate_onto_goal(state, operation_id, None, now)?;
    }
    if let Some((trigger, epochs)) = stagnation {
        let digest = match trigger {
            AgentStagnationTrigger::RepeatedResult => end.digest.clone(),
            AgentStagnationTrigger::NoProgress => None,
        };
        apply_goal_stagnation(state, operation_id, trigger, epochs, digest, now)?;
    }
    record_wake_history_with_digest(
        state,
        AgentTaskHistoryKind::EpochSettled,
        operation_id,
        end.detail.clone(),
        end.digest.clone(),
        now,
    );
    if let Some(next) = &admitted_next {
        record_wake_history(
            state,
            AgentTaskHistoryKind::EpochAdmitted,
            operation_id,
            next.to_string(),
            now,
        );
    }
    settle_epoch_ledger_gate(state, operation_id, now)?;
    let promoted = admitted_next.is_some();
    Ok(LiveEpochEnd {
        release,
        owed,
        promoted,
    })
}

/// The wake whose epoch `child` is the escrow of: the inverse of
/// [`epoch_escrow_child`], through which the settle pass finds the epochs
/// whose end the root still owes (issue #246). Any other child — a delegated
/// run's, a later generation's — maps to no wake. The wake is re-derived and
/// must give back `child` exactly: under today's id formats that always holds
/// once the strip succeeds, and it keeps a later change to either format from
/// settling an epoch through a child that is not its own.
fn epoch_wake_for_escrow_child(child: &AgentEscrowChildId) -> Option<AgentWakeId> {
    let suffix = format!("-gen-{}", AgentAssignmentGeneration::new(1));
    let digest = child
        .as_str()
        .strip_suffix(suffix.as_str())?
        .strip_prefix("epoch-")?;
    if digest.is_empty() {
        return None;
    }
    let wake = AgentWakeId::new(format!("{AGENT_WAKE_ID_PREFIX}{digest}")).ok()?;
    (epoch_escrow_child(&wake).ok()? == *child).then_some(wake)
}

/// The code a record too large for its bound is refused with
/// ([`AgentTaskError::MaterializedStateTooLarge`]).
const TASK_STATE_TOO_LARGE_CODE: &str = "task-state-too-large";

/// Why the root still owes an epoch's end.
enum OwedEpochEndCause {
    /// The epoch's creation was refused by its target, so no epoch ran
    /// (issue #246).
    CreationRefused,
    /// The epoch ran, and the root refused its result for the size of its
    /// record, as builds before issue #248 did. The root kept the refusal,
    /// not the result, so it does not know what the epoch spent and charges
    /// `charge`, the epoch's whole allocation.
    ResultRefused {
        /// The epoch's whole allocation, as consumption.
        charge: AgentBudgetConsumption,
    },
}

impl OwedEpochEndCause {
    /// How the epoch is accounted: a refused creation is a failed epoch, and
    /// a refused result a cancelled one, which neither grows nor resets the
    /// failure streak.
    const fn outcome(&self) -> AgentEpochOutcomeClass {
        match self {
            Self::CreationRefused => AgentEpochOutcomeClass::Failed,
            Self::ResultRefused { .. } => AgentEpochOutcomeClass::Cancelled,
        }
    }

    /// What the epoch is charged.
    fn consumed(&self) -> AgentBudgetConsumption {
        match self {
            Self::CreationRefused => AgentBudgetConsumption::default(),
            Self::ResultRefused { charge } => *charge,
        }
    }

    /// The `epoch-settled` history entry's detail.
    fn detail(&self, wake: &AgentWakeId, code: &str) -> String {
        let prefix = match self {
            Self::CreationRefused => "creation-refused",
            Self::ResultRefused { .. } => "result-refused",
        };
        bounded_detail(format!("{prefix} {wake} {code}"))
    }

    /// The `rakka.agent.epochs` outcome label.
    const fn metric_label(&self) -> &'static str {
        match self {
            Self::CreationRefused => "refused",
            Self::ResultRefused { .. } => "stranded",
        }
    }

    /// The warning logged once the settlement commits, carrying no id.
    const fn warning(&self) -> &'static str {
        match self {
            Self::CreationRefused => {
                "an epoch creation was refused by its target; the epoch is settled as failed"
            }
            Self::ResultRefused { .. } => {
                "an epoch result was refused for the root's size; the epoch is settled as cancelled with its whole allocation charged"
            }
        }
    }
}

/// An epoch whose end the root still owes because a refusal left it open
/// (issues #246 and #248).
struct OwedEpochEnd {
    /// The wake the epoch was admitted for.
    wake: AgentWakeId,
    /// The refused exchange's operation id: the creation's, or the result's.
    operation_id: AgentOperationId,
    /// The refusal code.
    code: String,
    /// Which refusal left the epoch's end owed.
    cause: OwedEpochEndCause,
}

/// The consumption that charges an escrow child its whole allocation: each
/// conserved dimension at its allocated amount, and an unbounded one at
/// zero, since an unbounded grant has no amount to charge (issue #248).
fn allocation_as_charge(allocated: &AgentBudgetAllocation) -> AgentBudgetConsumption {
    let mut charge = AgentBudgetConsumption::default();
    for dimension in AgentBudgetDimension::CONSERVED {
        charge.add(dimension, allocated.get(dimension).unwrap_or(0));
    }
    charge
}

/// The epochs whose end the root still owes because a refusal left it open,
/// found through the escrow the root reserved for them.
///
/// An admission opens its epoch's escrow child in the same transition that
/// owes the creation, and only settling the epoch's end
/// ([`settle_epoch_end`]) closes it. So the open epoch children are exactly
/// the epochs whose end the root still owes, whether the occurrence is still
/// active or was released by hand. Two refusals leave one owed for good:
///
/// - the epoch's creation, refused by its target and held in the settled
///   log (issue #246), whether this pass's drive, a pass that failed after
///   it, or an older build settled it;
/// - the epoch's result, refused by this root for the size of its record and
///   held in the applied log (issue #248). Builds before that fix refused a
///   running epoch's genuine result when a goal decision had spent the
///   record's growth reserve, and a refused result is never re-sent. Only
///   that exact code qualifies: any other refusal is not this repair's to
///   undo.
///
/// The creation is checked first: a refused creation means no epoch ran. A
/// running epoch's creation settled accepted and its result has not come; an
/// ended epoch's result returned its child. Settling a candidate returns its
/// child, so it is never found, or counted, twice. Read-only, so a root with
/// nothing to settle writes nothing.
fn owed_epoch_ends(state: &AgentTaskState) -> Vec<OwedEpochEnd> {
    let Some(task) = state.task.as_ref() else {
        return Vec::new();
    };
    let Some(goal) = task.goal.as_ref() else {
        return Vec::new();
    };
    task.escrow
        .outstanding()
        .filter_map(|(child, escrow)| {
            let wake = epoch_wake_for_escrow_child(child)?;
            let creation = epoch_admission_operation_id(state.scope.tenant(), goal, &wake).ok()?;
            if let Some(result) = state
                .journal
                .settled_result(&creation, AgentExchangeKind::Creation)
                .ok()
                .flatten()
            {
                if !result.is_accepted() {
                    let code = result
                        .status()
                        .rejection_code()
                        .unwrap_or("refused")
                        .to_string();
                    return Some(OwedEpochEnd {
                        wake,
                        operation_id: creation,
                        code,
                        cause: OwedEpochEndCause::CreationRefused,
                    });
                }
            }
            let result_operation =
                epoch_result_operation_id(state.scope.tenant(), goal, &wake).ok()?;
            let result = state
                .journal
                .applied_result(&result_operation, AgentExchangeKind::EpochResult)
                .ok()
                .flatten()?;
            if result.status().rejection_code() != Some(TASK_STATE_TOO_LARGE_CODE) {
                return None;
            }
            Some(OwedEpochEnd {
                wake,
                operation_id: result_operation,
                code: TASK_STATE_TOO_LARGE_CODE.to_string(),
                cause: OwedEpochEndCause::ResultRefused {
                    charge: allocation_as_charge(escrow.allocated()),
                },
            })
        })
        .collect()
}

/// What one settled owed epoch end reports once its write commits.
struct SettledEpochEnd {
    /// The `rakka.agent.epochs` outcome label.
    metric_label: &'static str,
    /// The warning to log, carrying no id.
    warning: &'static str,
    /// The refusal code the warning carries.
    code: String,
}

/// Settles each owed epoch end ([`settle_epoch_end`]) as its cause accounts
/// it, and returns what each it settled reports, with the exchanges the
/// settlements owe.
///
/// Each settlement runs on its own scratch clone and is kept only whole: one
/// that fails leaves the others standing, and fails the transition only when
/// nothing settled. The transition stops before a settlement that would take
/// its history past [`AGENT_TASK_MAX_HISTORY_PER_TRANSITION`]; the next pass
/// settles the rest.
fn settle_owed_epoch_ends_in(
    state: &mut AgentTaskState,
    owed_ends: &[OwedEpochEnd],
    now: AgentTimestampMillis,
) -> AgentTaskResult<(Vec<SettledEpochEnd>, Vec<AgentExchangeEnvelope>)> {
    let history_before = state.pending_history.len();
    let mut settled = Vec::new();
    let mut owed = Vec::new();
    let mut first_failure = None;
    for end in owed_ends {
        let mut scratch = state.clone();
        let consumed = end.cause.consumed();
        let applied = settle_epoch_end(
            &mut scratch,
            EpochEnd {
                wake: &end.wake,
                outcome: end.cause.outcome(),
                consumed: &consumed,
                digest: None,
                detail: end.cause.detail(&end.wake, &end.code),
                operation_id: &end.operation_id,
            },
            now,
        );
        match applied {
            Ok((_release, envelopes)) => {
                let recorded = scratch.pending_history.len() - history_before;
                if !settled.is_empty() && recorded > AGENT_TASK_MAX_HISTORY_PER_TRANSITION {
                    break;
                }
                *state = scratch;
                settled.push(SettledEpochEnd {
                    metric_label: end.cause.metric_label(),
                    warning: end.cause.warning(),
                    code: end.code.clone(),
                });
                owed.extend(envelopes);
            }
            Err(error) => {
                tracing::warn!(
                    code = error.code(),
                    "an owed epoch end could not be settled; the next settle pass retries it"
                );
                first_failure.get_or_insert(error);
            }
        }
    }
    match first_failure {
        Some(error) if settled.is_empty() => Err(error),
        _ => Ok((settled, owed)),
    }
}

/// Applies one epoch's result to the controller that admitted its wake:
/// decides the goal from the verdict the result carries, when it carries one
/// the root takes (issue #293); settles and returns the epoch's escrow,
/// releases the wake, and owes the promoted occurrence's epoch creation — all
/// in this one accepted transition.
///
/// A control task that has ended still takes the result, as a settlement
/// alone (issue #181). The epoch it admitted went on to its own end, and its
/// result is the only thing that returns its budget: refused, the ended
/// goal's ledger would hold that budget out for good and never count what the
/// epoch spent. The budget is settled and returned and the wake's place is
/// released. No status moves, nothing is promoted, and the outcome is not
/// counted toward a failure streak or a stagnation the goal can no longer
/// act on.
fn apply_epoch_result(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeTransition {
    let (result, unreadable_verdict) = match decode_epoch_result(envelope.payload()) {
        Ok(decoded) => decoded,
        Err(error) => {
            return AgentExchangeTransition::new(refuse(state, error.code(), error.to_string()))
        }
    };

    // The sender must be the very epoch the wake derives: a result from any
    // other address is a forgery, whatever it claims.
    let derived = match epoch_task_id_for_wake(&result.wake) {
        Ok(derived) => derived,
        Err(error) => {
            return AgentExchangeTransition::new(refuse(state, error.code(), error.to_string()))
        }
    };
    let sender = match envelope.initiator() {
        AgentEntityAddress::Task(scope) => scope.task().clone(),
        other => {
            return AgentExchangeTransition::new(refuse(
                state,
                "task-epoch-forged",
                format!("an epoch result cannot originate from {other}"),
            ))
        }
    };
    if derived != result.task || sender != derived {
        return AgentExchangeTransition::new(refuse(
            state,
            "task-epoch-forged",
            format!(
                "the epoch result claims task {}, sent by {sender}, but the wake derives {derived}",
                result.task
            ),
        ));
    }

    let outcome = match result.status {
        AgentTaskStatus::Completed => AgentEpochOutcomeClass::Completed,
        AgentTaskStatus::Failed => AgentEpochOutcomeClass::Failed,
        // Cancellation — and, defensively, anything that is not a
        // terminal outcome — neither resets nor grows the streak.
        _ => AgentEpochOutcomeClass::Cancelled,
    };
    let label = format!("{} {}", outcome.as_label(), result.wake);
    let end = |detail: String| EpochEnd {
        wake: &result.wake,
        outcome,
        consumed: &result.consumed,
        digest: result.result_digest.clone(),
        detail,
        operation_id: envelope.operation_id(),
    };

    // The verdict the epoch kept decides the goal first (issue #293), so the
    // settlement below reads a decided goal: a decision retires the gate, so
    // nothing is promoted, and a decided goal takes no stagnation action. It
    // is tried before the settlement picks its live or ended path, so the
    // goal of a root that has ended is decided too. A verdict never refuses
    // the result it rides on: one the root turns down is named beside the
    // settlement, and the result settles as if it carried none.
    let verdict = match (unreadable_verdict, result.verdict.as_deref()) {
        (Some(refusal), _) => Some(Err(refusal)),
        (None, Some(record)) => Some(try_epoch_verdict(
            state,
            &result.wake,
            record,
            envelope.operation_id(),
            now,
        )),
        (None, None) => None,
    };
    let turned_down = match verdict {
        None => None,
        Some(Err(refusal)) => Some(refusal.code),
        Some(Ok(mut decided)) => match settle_epoch_end(&mut decided, end(label.clone()), now) {
            Ok(applied) => return accept_epoch_result(state, *decided, applied),
            // Defence: the decision fit the full bound, and a decided goal's
            // settlement only takes from the record, so this is not expected
            // to fail. Should it, the result settles undecided below rather
            // than being refused, which would strand the epoch's budget.
            Err(error) => Some(error.code().to_string()),
        },
    };
    let detail = match turned_down {
        Some(code) => format!("{label} verdict-refused {code}"),
        None => label,
    };

    // The sequence below mutates before it can still fail: the settlement and
    // the release land ahead of the owed creation and the bounds check, either
    // of which may yet refuse. It therefore runs on a scratch clone, committed
    // only whole — a refusal persists the recorded result alone, never a
    // half-applied release that promoted an occurrence whose epoch nobody
    // owes.
    let mut scratch = Box::new(state.clone());
    match settle_epoch_end(&mut scratch, end(detail), now) {
        Ok(applied) => accept_epoch_result(state, *scratch, applied),
        Err(error) => AgentExchangeTransition::new(refuse(state, error.code(), error.to_string())),
    }
}

/// Commits `settled`, the root an epoch's result settled, and answers the
/// result with the wake's release, owing whatever the settlement owes.
fn accept_epoch_result(
    state: &mut AgentTaskState,
    settled: AgentTaskState,
    (release, owed): (
        Option<crate::wake::AgentWakeRelease>,
        Vec<AgentExchangeEnvelope>,
    ),
) -> AgentExchangeTransition {
    *state = settled;
    let outcome = release.map(AgentWakeOutcome::Release);
    let payload = AgentExchangePayload::encode(AGENT_EPOCH_RESULT_OUTCOME_PAYLOAD_TYPE, &outcome)
        .unwrap_or_else(|_| AgentExchangePayload::empty(AGENT_EPOCH_RESULT_OUTCOME_PAYLOAD_TYPE));
    let mut transition = AgentExchangeTransition::new(AgentExchangeResult::accepted(payload));
    for envelope in owed {
        transition = transition.owing(envelope);
    }
    transition
}

/// [`AgentEpochResult`] without its verdict: what every earlier build sent,
/// read when the verdict alone fails to decode (issue #293).
#[derive(Deserialize)]
struct AgentEpochResultWithoutVerdict {
    wake: AgentWakeId,
    task: AgentTaskId,
    status: AgentTaskStatus,
    consumed: AgentBudgetConsumption,
    result_digest: Option<AgentContentDigest>,
}

/// Reads the epoch result `payload` carries.
///
/// A verdict that fails to decode does not refuse the result it rides on
/// (issue #293): the result is read without it, and the decode's refusal is
/// returned beside it, for the root to name. A result that fails without its
/// verdict too is refused with the first decode's error, as before.
fn decode_epoch_result(
    payload: &AgentExchangePayload,
) -> AgentChoreographyResult<(AgentEpochResult, Option<VerdictRefusal>)> {
    match payload.decode::<AgentEpochResult>(AGENT_EPOCH_RESULT_PAYLOAD_TYPE) {
        Ok(result) => Ok((result, None)),
        Err(error) => {
            let Ok(bare) =
                payload.decode::<AgentEpochResultWithoutVerdict>(AGENT_EPOCH_RESULT_PAYLOAD_TYPE)
            else {
                return Err(error);
            };
            let refusal = VerdictRefusal::new(error.code(), error.to_string());
            let result = AgentEpochResult {
                wake: bare.wake,
                task: bare.task,
                status: bare.status,
                consumed: bare.consumed,
                result_digest: bare.result_digest,
                verdict: None,
            };
            Ok((result, Some(refusal)))
        }
    }
}

/// Why the root turned down a goal evaluation without deciding its goal: the
/// refusal's stable code and its message (issue #293). The root's own door
/// answers its run with it. An epoch's verdict never refuses the result it
/// rides on, so its code is named beside the epoch's settlement instead.
struct VerdictRefusal {
    code: String,
    message: String,
}

impl VerdictRefusal {
    fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

impl From<AgentTaskError> for VerdictRefusal {
    fn from(error: AgentTaskError) -> Self {
        Self::new(error.code(), error.to_string())
    }
}

impl From<crate::evaluation::AgentGoalEvaluationError> for VerdictRefusal {
    fn from(error: crate::evaluation::AgentGoalEvaluationError) -> Self {
        Self::new(error.code(), error.to_string())
    }
}

/// Decides the goal of the root in `state` from `record`, a completed goal
/// evaluation. The one body behind the root's own door
/// ([`apply_goal_evaluation`]) and an epoch's verdict ([`try_epoch_verdict`],
/// issue #293).
///
/// The record must judge the goal this root coordinates. Every contract
/// fence then runs in [`apply_goal_decision`], against the status revision
/// read here, in the same transition. It mutates before it can still fail,
/// so callers run it on a scratch copy and commit only a success.
fn decide_from_evaluation(
    state: &mut AgentTaskState,
    record: &AgentGoalEvaluationRecord,
    operation_id: &AgentOperationId,
    now: AgentTimestampMillis,
) -> Result<(), VerdictRefusal> {
    let (goal_id, expected) = match state.task.as_ref() {
        Some(task) => (
            task.goal.clone(),
            task.goal_state
                .as_deref()
                .map(AgentGoalState::status_revision),
        ),
        None => (None, None),
    };
    if goal_id.as_ref() != Some(&record.goal) {
        return Err(VerdictRefusal::new(
            "task-goal-evaluation-forged",
            format!(
                "the evaluation judges goal {}, which this task does not coordinate",
                record.goal
            ),
        ));
    }
    let reason = match record.outcome {
        crate::evaluation::AgentGoalEvaluationOutcome::Satisfied => {
            AgentGoalTerminalReason::CriteriaSatisfied
        }
        crate::evaluation::AgentGoalEvaluationOutcome::NotSatisfied => {
            AgentGoalTerminalReason::CriteriaNotMet
        }
    };
    // The attestation digest is what binds this decision to this record, so a
    // reference that cannot be built refuses rather than deciding unbound.
    let evaluation = record.to_evaluation_ref()?;
    let decision = AgentGoalDecision {
        reason,
        evaluation: Some(Box::new(evaluation)),
        provenance: None,
        expected_status_revision: expected.unwrap_or(AgentRevisionNumber::INITIAL),
    };
    apply_goal_decision(state, operation_id, decision, now)?;
    Ok(())
}

/// Decides the root's goal from `record`, the verdict the epoch of `wake`
/// kept (issue #293), on a copy of `state`, and returns the decided copy.
///
/// Only an epoch the root admitted and has not yet settled has a verdict the
/// root takes: its escrow child is still held. A result for any other wake
/// holds no budget out, and its verdict is refused `escrow-child-unknown`,
/// the code the ledger answers for a child it does not know.
fn try_epoch_verdict(
    state: &AgentTaskState,
    wake: &AgentWakeId,
    record: &AgentGoalEvaluationRecord,
    operation_id: &AgentOperationId,
    now: AgentTimestampMillis,
) -> Result<Box<AgentTaskState>, VerdictRefusal> {
    let child = epoch_escrow_child(wake)?;
    let held = state
        .task
        .as_ref()
        .is_some_and(|task| task.escrow.child(&child).is_some());
    if !held {
        return Err(VerdictRefusal::new(
            AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN,
            format!(
                "the root holds no budget out for the epoch of wake {wake}, so it takes no \
                 verdict from its result"
            ),
        ));
    }
    let mut decided = Box::new(state.clone());
    decide_from_evaluation(&mut decided, record, operation_id, now)?;
    Ok(decided)
}

/// Whether `task` is a continuous goal's epoch (issue #293): it executes as
/// one of its root's wakes and carries the goal binding with no goal record
/// of its own. A delegated child carries the binding too, but no wake.
fn is_epoch(task: &AgentTask) -> bool {
    task.wake.is_some() && task.goal_state.is_none()
}

/// Keeps `record`, the goal evaluation an epoch's run reported, for the
/// epoch's result to carry to its root (issue #293).
///
/// Only an open epoch keeps one. Its result is owed once it has ended, and
/// the payload of an owed result must never change, so an ended epoch refuses
/// the report. A later report from the same open epoch replaces an earlier
/// one. The verdict must leave the growth reserve the epoch's own lifecycle
/// needs; one that does not fit is refused, and nothing is kept, not even an
/// earlier verdict the refused one would have replaced.
fn keep_epoch_verdict(
    state: &mut AgentTaskState,
    record: AgentGoalEvaluationRecord,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let refusal = match state.task.as_mut() {
        None => Some(AgentTaskError::NotCreated {
            scope: state.scope.clone(),
        }),
        Some(task) if task.status.is_terminal() => Some(AgentTaskError::Terminal {
            status: task.status,
        }),
        Some(task) => {
            task.epoch_verdict = Some(Box::new(record));
            match task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES) {
                Ok(()) => None,
                Err(error) => {
                    // The earlier verdict goes too: the evaluator has since
                    // reported a later one, so it must not decide the goal.
                    // The refused transition's state is persisted, so the
                    // epoch is stored holding no verdict, and the goal waits
                    // for another.
                    task.epoch_verdict = None;
                    Some(error)
                }
            }
        }
    };
    if let Some(error) = refusal {
        return refuse(state, error.code(), error.to_string());
    }
    state.updated_at = now;
    // The goal's outcome is not known yet: the root decides when the epoch's
    // result arrives. The run reads only whether the report was taken.
    AgentExchangeResult::accepted(
        AgentExchangePayload::encode(
            AGENT_GOAL_EVALUATION_OUTCOME_PAYLOAD_TYPE,
            &None::<AgentGoalOutcome>,
        )
        .unwrap_or_else(|_| {
            AgentExchangePayload::empty(AGENT_GOAL_EVALUATION_OUTCOME_PAYLOAD_TYPE)
        }),
    )
}

/// Applies one completed goal evaluation to the coordinating root task
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)): the
/// exchange ingress of the decision door. Under a configured evaluator, it and
/// an epoch's verdict ([`apply_epoch_result`], issue #293) are the only ways a
/// criteria decision is made.
///
/// The sender fence is the attestation: the initiator must be the run the
/// task's current assignment binds, so a forged or superseded report never
/// reaches the door. An epoch's task keeps the verdict instead of deciding
/// (issue #293): its result carries it to the root, which decides there
/// ([`keep_epoch_verdict`]). Every contract fence — terminality, status revision read
/// in this same transition, criteria revision, evaluator identity, required
/// evidence — runs in the shared decision core; a contract refusal becomes
/// the exchange's refused reply, which settles the run's evaluation cell and
/// tells the caller to re-evaluate.
fn apply_goal_evaluation(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeTransition {
    let record: AgentGoalEvaluationRecord = match envelope
        .payload()
        .decode(AGENT_GOAL_EVALUATION_PAYLOAD_TYPE)
    {
        Ok(record) => record,
        Err(error) => {
            return AgentExchangeTransition::new(refuse(state, error.code(), error.to_string()))
        }
    };

    let sender = match envelope.initiator() {
        AgentEntityAddress::Run(scope) => scope.run().clone(),
        other => {
            return AgentExchangeTransition::new(refuse(
                state,
                "task-goal-evaluation-forged",
                format!("a goal evaluation cannot originate from {other}"),
            ))
        }
    };
    let (assigned, goal_id) = match state.task.as_ref() {
        Some(task) => (
            task.assignment
                .as_ref()
                .map(|assignment| assignment.run.clone()),
            task.goal.clone(),
        ),
        None => (None, None),
    };
    if assigned.as_ref() != Some(&sender) {
        return AgentExchangeTransition::new(refuse(
            state,
            "task-goal-evaluation-forged",
            format!("the evaluation was sent by run {sender}, which is not the current assignment"),
        ));
    }
    if goal_id.as_ref() != Some(&record.goal) {
        return AgentExchangeTransition::new(refuse(
            state,
            "task-goal-evaluation-forged",
            format!(
                "the evaluation judges goal {}, which this task does not coordinate",
                record.goal
            ),
        ));
    }
    // An epoch contributes to the goal and never coordinates it: it keeps its
    // run's verdict for its result to carry to the root (issue #293).
    if state.task.as_ref().is_some_and(is_epoch) {
        return AgentExchangeTransition::new(keep_epoch_verdict(state, record, now));
    }

    // The status revision is read inside this same transition — local state,
    // no window — so the load-bearing fences are the ones the record must
    // prove: terminality, criteria revision, evaluator, evidence. Replays are
    // already deduplicated by the journal before this arm runs.
    //
    // The decision mutates before its bound is checked, and the host persists
    // the state of a refused transition too, so it runs on a copy committed
    // only whole: a decision the record cannot hold leaves the goal undecided.
    let mut decided = Box::new(state.clone());
    match decide_from_evaluation(&mut decided, &record, envelope.operation_id(), now) {
        Ok(()) => {
            *state = *decided;
            let outcome = state
                .task
                .as_ref()
                .and_then(|task| task.goal_state.as_deref())
                .map(|goal| AgentGoalOutcome {
                    status: goal.status(),
                    status_revision: goal.status_revision(),
                });
            let payload =
                AgentExchangePayload::encode(AGENT_GOAL_EVALUATION_OUTCOME_PAYLOAD_TYPE, &outcome)
                    .unwrap_or_else(|_| {
                        AgentExchangePayload::empty(AGENT_GOAL_EVALUATION_OUTCOME_PAYLOAD_TYPE)
                    });
            AgentExchangeTransition::new(AgentExchangeResult::accepted(payload))
        }
        Err(refusal) => AgentExchangeTransition::new(refuse(state, &refusal.code, refusal.message)),
    }
}

/// The epoch definition of `task`'s continuous goal, when the goal has an
/// epoch spec and its definition is not agent-owned (issue #238).
///
/// Creation refuses such a goal, so only a record an earlier build created
/// has one. Every door that can admit an occurrence asks this:
/// `AdmitWake` refuses with [`AgentTaskError::EpochNotAgentOwned`], and
/// every promotion (an epoch result's release, a hand release, a resume, an
/// activation) admits nothing into the place it frees, as an ended goal's
/// release does (issue #181). A goal with no epoch spec is not named here:
/// its admission and promotions answer [`AgentTaskError::EpochUndefined`]
/// as they always have.
fn human_owned_epoch(task: &AgentTask) -> Option<&AgentTaskDefinition> {
    task.goal_mode
        .continuous()
        .and_then(|spec| spec.epoch.as_deref())
        .map(|epoch| &epoch.definition)
        .filter(|definition| !definition.is_agent_owned())
}

/// Owes the creation of one admitted wake's epoch
/// ([specification 8.2](../../../docs/plans/rakka-agent/spec.md)): derives the
/// epoch's task and run identities from the wake, debits its escrow from the
/// root controller's own ledger, attaches the epoch to its active occurrence,
/// and returns the creation exchange the courier delivers.
///
/// Everything here commits in the admitting transition's one compare-and-set:
/// the controller can never durably hold an admitted occurrence while having
/// forgotten the epoch it owes, and a replay resolves to the same derived
/// identities and the same already-debited escrow rather than a second epoch.
fn owe_epoch_creation(
    scope: &AgentTaskScope,
    task: &mut AgentTask,
    wake: &AgentWakeId,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentExchangeEnvelope> {
    let spec = task
        .goal_mode
        .continuous()
        .expect("the caller proved the mode");
    let Some(epoch_spec) = spec.epoch.clone() else {
        // A pre-3.3 record, or a goal that never declared its epoch contract:
        // there is no definition to run, so admission fails closed rather
        // than guessing one.
        return Err(AgentTaskError::EpochUndefined);
    };
    let epoch_budget = spec.wake_policy.policy().epoch_budget;
    let epoch_deadline = spec.wake_policy.policy().epoch_deadline_millis;
    let goal = task
        .goal
        .clone()
        .expect("a continuous task binds its goal at creation");

    let epoch_task = epoch_task_id_for_wake(wake)?;
    let generation = AgentAssignmentGeneration::new(1);
    let run = run_id_for_assignment(&epoch_task, generation)?;
    let operation_id = epoch_admission_operation_id(scope.tenant(), &goal, wake)?;
    let epoch_scope = AgentTaskScope::new(scope.tenant().clone(), epoch_task.clone())?;

    // The down-front escrow of specification 9.7: debited from the root's
    // ledger here, idempotent on the derived run id, carried on the creation.
    let allocation = task
        .escrow
        .open_child(AgentEscrowChildId::for_run(&run)?, &epoch_budget)?;
    let mut limits = *task.escrow.limits();
    limits.max_wall_clock_millis = match (limits.max_wall_clock_millis, epoch_deadline) {
        (Some(root), Some(epoch)) => Some(root.min(epoch)),
        (root, epoch) => epoch.or(root),
    };
    let budget = AgentBudgetGrant::new(allocation, limits);

    let controller = task
        .wake_controller
        .as_mut()
        .expect("an admission just ran on this controller");
    let binding = controller
        .active()
        .iter()
        .find(|active| active.binding().wake_id() == wake)
        .map(|active| active.binding().clone())
        .ok_or_else(|| AgentTaskError::Wake(AgentWakeError::NotActive { wake: wake.clone() }))?;
    controller.attach_epoch(
        wake,
        AgentEpochRef {
            task: epoch_task,
            run,
        },
    )?;

    // The epoch's input: the occurrence it observes and the authorized
    // observation scope — bounded, credential-free, and derived, so a replay
    // encodes the identical payload.
    let input = AgentTaskContent::inline(serde_json::json!({
        "wake": wake.as_str(),
        "occurrence": binding.occurrence(),
        "schedule_revision": binding.schedule_revision().get(),
        "observation_scope": epoch_spec.observation_scope,
    }))?;

    let creation = AgentTaskCreation {
        definition: epoch_spec.definition.clone(),
        input,
        assignee: Some(epoch_spec.assignee.clone()),
        // An epoch is admitted by its own controller, never board-claimed.
        team: None,
        goal: Some(goal),
        goal_mode: AgentGoalMode::Finite,
        // An epoch task contributes to the goal; it never coordinates it, so
        // it carries the binding and no goal record of its own.
        goal_spec: None,
        parent: Some(scope.task().clone()),
        dependencies: Vec::new(),
        escrow: Some(budget),
        wake: Some(wake.clone()),
        // An epoch is admitted by its own controller, never delegated.
        delegation: None,
        telemetry: task.telemetry.clone(),
    };
    let payload = AgentExchangePayload::encode(AGENT_TASK_CREATION_PAYLOAD_TYPE, &creation)?;
    Ok(AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::Creation,
        AgentEntityAddress::Task(scope.clone()),
        AgentEntityAddress::Task(epoch_scope),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        now,
    )?
    .with_telemetry(task.telemetry.clone()))
}

/// Dispositions one delivered wake occurrence, or fails closed.
///
/// The operation id must be the one the binding itself derives — every trigger
/// path reconstructs it, so a delivery whose id disagrees with its own binding
/// is not a redelivery, it is a forgery, and it is refused before any state is
/// read. The disposition — including a fence or a skip — is a recorded
/// transition, which is what makes the wake counters exact and a replayed
/// delivery a [`AgentTaskEntityReply::Duplicate`] instead of a second epoch.
/// An admission additionally owes the epoch's creation exchange, committed in
/// the same compare-and-set.
/// The audit entry an observed lifecycle flip earns, when a recorded
/// transition's own observation — an expiry crossed, a retirement count
/// reached, a failure streak escalated — moved the goal rather than an
/// operator command.
fn observed_lifecycle_history(
    before: AgentGoalLifecycleStatus,
    after: AgentGoalLifecycleStatus,
) -> Option<AgentTaskHistoryKind> {
    if before == after {
        return None;
    }
    match after {
        AgentGoalLifecycleStatus::Suspended => Some(AgentTaskHistoryKind::GoalSuspended),
        AgentGoalLifecycleStatus::Expired => Some(AgentTaskHistoryKind::GoalExpired),
        AgentGoalLifecycleStatus::Retired => Some(AgentTaskHistoryKind::GoalRetired),
        AgentGoalLifecycleStatus::Active => None,
    }
}

/// Records one wake-audit history entry against the task's current status.
///
/// Audit is history ([specification 17.13](../../../docs/plans/rakka-agent/spec.md)):
/// the entry rides the same recorded transition as the change it describes,
/// so it is emitted exactly once per committed transition and replays never
/// duplicate it.
fn record_wake_history(
    state: &mut AgentTaskState,
    kind: AgentTaskHistoryKind,
    operation_id: &AgentOperationId,
    detail: String,
    now: AgentTimestampMillis,
) {
    let status = state
        .task
        .as_ref()
        .expect("a wake transition proved the task exists")
        .status;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(sequence, kind, operation_id.clone(), status, now)
            .with_detail(detail)
    });
}

/// Records one wake-scoped history row carrying a content fingerprint in the
/// entry's digest slot — the epoch's result fingerprint on its settlement row,
/// the repeated fingerprint on a stagnation detection. History is bounded
/// observability; the controller's durable counters remain the correctness
/// record.
fn record_wake_history_with_digest(
    state: &mut AgentTaskState,
    kind: AgentTaskHistoryKind,
    operation_id: &AgentOperationId,
    detail: String,
    digest: Option<AgentContentDigest>,
    now: AgentTimestampMillis,
) {
    let status = state
        .task
        .as_ref()
        .expect("a wake transition proved the task exists")
        .status;
    state.record_history(|sequence| {
        let entry = AgentTaskHistoryEntry::new(sequence, kind, operation_id.clone(), status, now)
            .with_detail(detail.clone());
        match &digest {
            Some(digest) => entry.with_digest(digest.clone()),
            None => entry,
        }
    });
}

fn admit_wake(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    binding: AgentWakeBinding,
    now: AgentTimestampMillis,
) -> AgentTaskResult<(AgentWakeOutcome, Vec<AgentExchangeEnvelope>)> {
    let expected = binding.admission_operation_id()?;
    if *operation_id != expected {
        return Err(AgentTaskError::WakeOperationMismatch);
    }
    let scope = state.scope.clone();
    let task = continuous_task_mut(state)?;
    if task.goal.as_ref() != Some(binding.goal()) {
        return Err(AgentTaskError::WakeGoalMismatch {
            offered: binding.goal().clone(),
        });
    }
    // A goal an earlier build created with a human-owned epoch definition
    // admits no epoch (issue #238), as a goal that declares none admits none:
    // nothing parked is promoted, and a delivery that would admit is refused
    // below, so the whole transition records nothing. A delivery the goal
    // would not admit anyway (barred, fenced, a duplicate, parked) is
    // recorded as it always was, and the scanner marks its entry terminal.
    let not_agent_owned =
        human_owned_epoch(task).map(|definition| AgentTaskError::EpochNotAgentOwned {
            definition: definition.definition_id.clone(),
        });
    // A delivery to a cancelling task is barred by its closed gate
    // (issue #198).
    close_admission_on_cancellation(task);
    let spec = task
        .goal_mode
        .continuous()
        .expect("continuous_task_mut proved the mode");
    let current_revision = spec.schedule_revision;
    let policy = spec.wake_policy.policy().clone();
    let lifecycle_flip = {
        let controller = task
            .wake_controller
            .get_or_insert_with(AgentWakeControllerState::new);
        // Logical time first: an expiry or retirement this delivery's clock
        // has made true is observed by this same recorded transition.
        let lifecycle_before = controller.lifecycle().status();
        controller.observe_lifecycle(&policy, now);
        observed_lifecycle_history(lifecycle_before, controller.lifecycle().status())
    };
    let mut admitted_wakes = Vec::new();
    let mut owed = Vec::new();
    // Oldest parked first: a deferred occurrence takes the free slot ahead
    // of the fresh delivery once it can be paid for, so fresher occurrences
    // never leapfrog it. The goal's ledger is read before each admission,
    // and an admitted occurrence's epoch is debited before the next is
    // asked, so two admissions in one transition never count on the same
    // budget (issue #179).
    let ledger_shortfall = epoch_ledger_gate(task);
    let promoted = if not_agent_owned.is_none() {
        task.wake_controller
            .get_or_insert_with(AgentWakeControllerState::new)
            .promote_admittable_within(&policy, now, ledger_shortfall)
    } else {
        None
    };
    if let Some(wake) = promoted {
        owed.push(owe_epoch_creation(&scope, task, &wake, now)?);
        admitted_wakes.push(wake);
    }
    let ledger_shortfall = epoch_ledger_gate(task);
    let (disposition, parked) = {
        let controller = task
            .wake_controller
            .get_or_insert_with(AgentWakeControllerState::new);
        let pending_before = controller.pending().len();
        let disposition =
            controller.admit_within(&policy, current_revision, binding, now, ledger_shortfall)?;
        let parked = controller.pending().len() > pending_before;
        controller.ensure_rewakes(&policy, now);
        (disposition, parked)
    };
    if disposition.is_admission() {
        if let Some(refusal) = not_agent_owned {
            return Err(refusal);
        }
        owed.push(owe_epoch_creation(
            &scope,
            task,
            disposition.wake_id(),
            now,
        )?);
        admitted_wakes.push(disposition.wake_id().clone());
    }
    // An occurrence the delivery admitted, promoted or parked is growth the
    // record's reserve is held for, so it must fit under the reserve,
    // measured here, before the goal projections: what they record (an
    // exhaustion park or termination, a lifecycle observation) is the growth
    // the reserve keeps room for, and holding it to the reserve line would
    // refuse a spent goal's park for good. A delivery that adds no occurrence
    // (barred, fenced, a duplicate, skipped, or a coalesce that replaces the
    // parked one) checks the full bound only, so a root over the reserve line
    // still answers it and the scanner can mark its entry (issue #248).
    if parked || !admitted_wakes.is_empty() {
        task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;
    }
    state.updated_at = now;
    if let Some(kind) = lifecycle_flip {
        record_wake_history(state, kind, operation_id, "observed".to_string(), now);
        project_gate_onto_goal(state, operation_id, None, now)?;
    }
    record_wake_history(
        state,
        AgentTaskHistoryKind::WakeDispositioned,
        operation_id,
        format!("{} {}", disposition.as_label(), disposition.wake_id()),
        now,
    );
    for wake in &admitted_wakes {
        record_wake_history(
            state,
            AgentTaskHistoryKind::EpochAdmitted,
            operation_id,
            wake.to_string(),
            now,
        );
    }
    settle_epoch_ledger_gate(state, operation_id, now)?;
    // The whole transition, the goal projections included, stays within the
    // full bound.
    state.task_mut()?.check_bounds(0)?;
    Ok((AgentWakeOutcome::Disposition(disposition), owed))
}

/// Releases the active occurrence a completed execution owned, promoting the
/// oldest parked occurrence in the same transition — and owing the promoted
/// occurrence's epoch creation, committed in the same compare-and-set.
///
/// The epoch-result exchange drives this same transition; the command exists
/// so the release is a durable, deduplicated act rather than an implicit
/// consequence of anything resident.
///
/// The release takes an occurrence off the record, so it checks the full
/// bound; the growth reserve guards only the occurrence a promotion adds, and
/// a promotion that does not fit under it is dropped, leaving the occurrence
/// parked (issue #248).
fn complete_wake_occurrence(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    wake: &AgentWakeId,
    now: AgentTimestampMillis,
) -> AgentTaskResult<(AgentWakeOutcome, Vec<AgentExchangeEnvelope>)> {
    apply_with_promotion_fallback(state, |state, promote| {
        release_wake_occurrence(state, operation_id, wake, now, promote)
    })
}

/// [`complete_wake_occurrence`] with no bound check, reporting whether it
/// promoted: [`apply_with_promotion_fallback`] checks the bound that fits
/// what it did. With `promote` off, the release promotes nothing, as an
/// ended goal's does.
fn release_wake_occurrence(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    wake: &AgentWakeId,
    now: AgentTimestampMillis,
    promote: bool,
) -> AgentTaskResult<((AgentWakeOutcome, Vec<AgentExchangeEnvelope>), bool)> {
    let scope = state.scope.clone();
    let task = continuous_task_mut(state)?;
    // A cancelling task's release admits nothing (issue #198).
    close_admission_on_cancellation(task);
    let policy = task
        .goal_mode
        .continuous()
        .expect("continuous_task_mut proved the mode")
        .wake_policy
        .policy()
        .clone();
    // The epoch whose wake is released by hand may still hold its budget, so
    // the goal's ledger decides whether the parked occurrence can follow it
    // now or waits for that epoch's result (issue #179).
    let ledger_shortfall = epoch_ledger_gate(task);
    // A goal whose epoch spec cannot run (issue #238) frees the place and
    // admits nothing into it, as an ended goal does (issue #181); so does a
    // release whose promotion did not fit (issue #248).
    let promotes = promote && human_owned_epoch(task).is_none();
    let (release, lifecycle_flip) = {
        let controller = task
            .wake_controller
            .get_or_insert_with(AgentWakeControllerState::new);
        let lifecycle_before = controller.lifecycle().status();
        controller.observe_lifecycle(&policy, now);
        let lifecycle_flip =
            observed_lifecycle_history(lifecycle_before, controller.lifecycle().status());
        let release = if promotes {
            controller.release_within(&policy, wake, now, ledger_shortfall)?
        } else {
            controller.release_ended(wake)?
        };
        controller.ensure_rewakes(&policy, now);
        (release, lifecycle_flip)
    };
    let owed = if let Some(next) = release.admitted_next.clone() {
        vec![owe_epoch_creation(&scope, task, &next, now)?]
    } else {
        Vec::new()
    };
    state.updated_at = now;
    if let Some(kind) = lifecycle_flip {
        record_wake_history(state, kind, operation_id, "observed".to_string(), now);
        project_gate_onto_goal(state, operation_id, None, now)?;
    }
    if let Some(next) = &release.admitted_next {
        record_wake_history(
            state,
            AgentTaskHistoryKind::EpochAdmitted,
            operation_id,
            next.to_string(),
            now,
        );
    }
    let promoted = release.admitted_next.is_some();
    Ok(((AgentWakeOutcome::Release(release), owed), promoted))
}

/// Takes a schedule update into force, fencing every parked occurrence the
/// old schedule created.
///
/// The revision must move strictly forward — a replayed update inside the
/// deduplication window answers as a duplicate, and one outside it is refused
/// here, so a restart can never reset the revision
/// ([specification 6.9](../../../docs/plans/rakka-agent/spec.md)). A policy
/// update rides the same transition and must also move strictly forward.
fn update_continuous_schedule(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    schedule_revision: ScheduleRevision,
    wake_policy: Option<AgentWakePolicyRevision>,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentWakeOutcome> {
    let task = continuous_task_mut(state)?;
    let AgentGoalMode::Continuous(spec) = &mut task.goal_mode else {
        unreachable!("continuous_task_mut proved the mode");
    };
    if schedule_revision <= spec.schedule_revision {
        return Err(AgentTaskError::ScheduleNotMonotonic {
            offered: schedule_revision,
            current: spec.schedule_revision,
        });
    }
    if let Some(policy) = wake_policy {
        if policy.revision() <= spec.wake_policy.revision() {
            return Err(AgentTaskError::WakePolicyNotNewer {
                offered: policy.revision(),
                current: spec.wake_policy.revision(),
            });
        }
        policy.policy().validate()?;
        spec.wake_policy = policy;
    }
    spec.schedule_revision = schedule_revision;
    let policy_revision = spec.wake_policy.revision();
    // The update may have replaced the policy: observation and the re-wake
    // recomputation both run under the one now in force.
    let policy = spec.wake_policy.policy().clone();
    let (fenced, lifecycle_flip) = {
        let controller = task
            .wake_controller
            .get_or_insert_with(AgentWakeControllerState::new);
        let fenced = controller.apply_schedule_update(schedule_revision);
        let lifecycle_before = controller.lifecycle().status();
        controller.observe_lifecycle(&policy, now);
        let lifecycle_flip =
            observed_lifecycle_history(lifecycle_before, controller.lifecycle().status());
        controller.ensure_rewakes(&policy, now);
        (fenced, lifecycle_flip)
    };
    task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;
    state.updated_at = now;
    if let Some(kind) = lifecycle_flip {
        record_wake_history(state, kind, operation_id, "observed".to_string(), now);
        project_gate_onto_goal(state, operation_id, None, now)?;
    }
    record_wake_history(
        state,
        AgentTaskHistoryKind::ScheduleUpdated,
        operation_id,
        format!(
            "schedule-revision {} policy-revision {} fenced {fenced}",
            schedule_revision.get(),
            policy_revision.get(),
        ),
        now,
    );
    Ok(AgentWakeOutcome::ScheduleUpdated {
        schedule_revision,
        policy_revision,
        fenced,
    })
}

/// Suspends the continuous goal under an operator's authority.
fn suspend_continuous_goal(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    expected: AgentRevisionNumber,
    reason: Option<String>,
    provenance: AgentRevisionProvenance,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentWakeOutcome> {
    let task = continuous_task_mut(state)?;
    let policy = task
        .goal_mode
        .continuous()
        .expect("continuous_task_mut proved the mode")
        .wake_policy
        .policy()
        .clone();
    let controller = task
        .wake_controller
        .get_or_insert_with(AgentWakeControllerState::new);
    controller.observe_lifecycle(&policy, now);
    let detail = reason.clone().unwrap_or_default();
    let lifecycle_revision = controller.suspend(expected, reason, provenance)?;
    controller.ensure_rewakes(&policy, now);
    let status = controller.lifecycle().status();
    state.updated_at = now;
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalSuspended,
        operation_id,
        detail,
        now,
    );
    project_gate_onto_goal(state, operation_id, None, now)?;
    Ok(AgentWakeOutcome::Lifecycle {
        status,
        lifecycle_revision,
    })
}

/// Resumes the continuous goal, promoting whatever the suspension parked and
/// owing its epoch creation in this same transition.
fn resume_continuous_goal(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    expected: AgentRevisionNumber,
    provenance: AgentRevisionProvenance,
    now: AgentTimestampMillis,
) -> AgentTaskResult<(AgentWakeOutcome, Vec<AgentExchangeEnvelope>)> {
    let scope = state.scope.clone();
    let task = continuous_task_mut(state)?;
    // A cancelling task's gate is closed, and the resume is refused on it
    // (issue #198).
    close_admission_on_cancellation(task);
    // Any wait the gate door does not own fences this resume: a budget park
    // or a stagnation park is the goal door's wait, and resuming the gate
    // under it would re-admit spending the contract says is parked. The goal
    // door's own resume — `ResumeGoal` — lifts both records together.
    if let Some(wait) = task.goal_state.as_deref().and_then(AgentGoalState::wait) {
        if !matches!(wait, AgentGoalWaitReason::AdmissionSuspended) {
            return Err(AgentTaskError::GoalWaitOwnedElsewhere { code: wait.code() });
        }
    }
    let policy = task
        .goal_mode
        .continuous()
        .expect("continuous_task_mut proved the mode")
        .wake_policy
        .policy()
        .clone();
    let ledger_shortfall = epoch_ledger_gate(task);
    // A goal whose epoch spec cannot run (issue #238) resumes and admits
    // nothing.
    let promotes = human_owned_epoch(task).is_none();
    let (promoted, status, lifecycle_revision) = {
        let controller = task
            .wake_controller
            .get_or_insert_with(AgentWakeControllerState::new);
        controller.observe_lifecycle(&policy, now);
        let lifecycle_revision = controller.resume(expected, provenance.clone())?;
        let promoted = if promotes {
            controller.promote_admittable_within(&policy, now, ledger_shortfall)
        } else {
            None
        };
        controller.ensure_rewakes(&policy, now);
        (
            promoted,
            controller.lifecycle().status(),
            lifecycle_revision,
        )
    };
    let owed = match &promoted {
        Some(wake) => vec![owe_epoch_creation(&scope, task, wake, now)?],
        None => Vec::new(),
    };
    task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;
    state.updated_at = now;
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalResumed,
        operation_id,
        String::new(),
        now,
    );
    if let Some(wake) = &promoted {
        record_wake_history(
            state,
            AgentTaskHistoryKind::EpochAdmitted,
            operation_id,
            wake.to_string(),
            now,
        );
    }
    project_gate_onto_goal(state, operation_id, Some(&provenance), now)?;
    Ok((
        AgentWakeOutcome::Lifecycle {
            status,
            lifecycle_revision,
        },
        owed,
    ))
}

/// Extends the continuous goal's effective expiry.
fn renew_continuous_goal(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    expected: AgentRevisionNumber,
    new_expires_at: AgentTimestampMillis,
    provenance: AgentRevisionProvenance,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentWakeOutcome> {
    let task = continuous_task_mut(state)?;
    let policy = task
        .goal_mode
        .continuous()
        .expect("continuous_task_mut proved the mode")
        .wake_policy
        .policy()
        .clone();
    let controller = task
        .wake_controller
        .get_or_insert_with(AgentWakeControllerState::new);
    controller.observe_lifecycle(&policy, now);
    let lifecycle_revision =
        controller.renew(expected, &policy, new_expires_at, provenance, now)?;
    controller.ensure_rewakes(&policy, now);
    let status = controller.lifecycle().status();
    state.updated_at = now;
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalRenewed,
        operation_id,
        format!("expires-at {}", new_expires_at.as_millis()),
        now,
    );
    Ok(AgentWakeOutcome::Lifecycle {
        status,
        lifecycle_revision,
    })
}

/// Retires the continuous goal under an operator's authority.
fn retire_continuous_goal(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    expected: AgentRevisionNumber,
    provenance: AgentRevisionProvenance,
    now: AgentTimestampMillis,
) -> AgentTaskResult<AgentWakeOutcome> {
    let task = continuous_task_mut(state)?;
    let policy = task
        .goal_mode
        .continuous()
        .expect("continuous_task_mut proved the mode")
        .wake_policy
        .policy()
        .clone();
    let controller = task
        .wake_controller
        .get_or_insert_with(AgentWakeControllerState::new);
    controller.observe_lifecycle(&policy, now);
    let lifecycle_revision = controller.retire(expected, provenance.clone())?;
    controller.ensure_rewakes(&policy, now);
    let status = controller.lifecycle().status();
    state.updated_at = now;
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalRetired,
        operation_id,
        String::new(),
        now,
    );
    project_gate_onto_goal(state, operation_id, Some(&provenance), now)?;
    Ok(AgentWakeOutcome::Lifecycle {
        status,
        lifecycle_revision,
    })
}

/// The gate-suspension reason a goal instituted `Proposed` parks continuous
/// admission under, lifted by [`AgentTaskEntityCommand::ActivateGoal`].
const GOAL_PROPOSED_GATE_REASON: &str = "goal-proposed";

/// Converges the goal contract with the continuous admission gate, one-way —
/// gate to contract — inside the same transition that moved the gate.
///
/// The wake-side [`AgentGoalLifecycleStatus`] is the admission gate; the goal
/// record carries the contract status of
/// [specification 8.1](../../../docs/plans/rakka-agent/spec.md). Where the two
/// overlap, the gate drives: a retirement cancels the goal with the `Retired`
/// reason, an observed expiry expires it, a suspension parks it, and a resume
/// reactivates a goal that was waiting on exactly that suspension — and
/// nothing else, so a goal parked for budget exhaustion is never silently
/// reactivated by a gate resume that granted nothing.
///
/// Every arm must stay infallible by construction: this runs inside exchange
/// transitions — the epoch-result apply among them — where an error becomes a
/// durably recorded refusal that is replayed forever. The guards are what
/// guarantee it today (`Retired`/`Expired` map to reasons every non-terminal
/// status accepts, the park and reactivate arms are status-guarded, and the
/// fence uses the current revision); a future arm inherits the obligation.
fn project_gate_onto_goal(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    provenance: Option<&AgentRevisionProvenance>,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let Some(task) = state.task.as_mut() else {
        return Ok(());
    };
    let Some(gate) = task
        .wake_controller
        .as_ref()
        .map(|controller| controller.lifecycle().status())
    else {
        return Ok(());
    };
    let Some(goal) = task.goal_state.as_deref_mut() else {
        return Ok(());
    };
    if goal.status().is_terminal() {
        return Ok(());
    }
    let row = match gate {
        AgentGoalLifecycleStatus::Retired | AgentGoalLifecycleStatus::Expired => {
            let reason = if gate == AgentGoalLifecycleStatus::Retired {
                AgentGoalTerminalReason::Retired
            } else {
                AgentGoalTerminalReason::ScheduleExpired
            };
            let detail = format!("{} {}", reason.status().as_label(), reason.code());
            goal.decide(
                AgentGoalDecision {
                    reason,
                    evaluation: None,
                    provenance: provenance.cloned().map(Box::new),
                    expected_status_revision: goal.status_revision(),
                },
                now,
            )?;
            Some((AgentTaskHistoryKind::GoalDecided, detail))
        }
        AgentGoalLifecycleStatus::Suspended if goal.status() == AgentGoalStatus::Active => {
            goal.park(AgentGoalWaitReason::AdmissionSuspended, now)?;
            Some((
                AgentTaskHistoryKind::GoalParked,
                AgentGoalWaitReason::AdmissionSuspended.code().to_string(),
            ))
        }
        AgentGoalLifecycleStatus::Active
            if matches!(goal.wait(), Some(AgentGoalWaitReason::AdmissionSuspended)) =>
        {
            let Some(provenance) = provenance else {
                return Ok(());
            };
            goal.reactivate(goal.status_revision(), provenance.clone(), now)?;
            Some((AgentTaskHistoryKind::GoalReactivated, String::new()))
        }
        _ => None,
    };
    if let Some((kind, detail)) = row {
        state.updated_at = now;
        record_wake_history(state, kind, operation_id, detail, now);
    }
    Ok(())
}

/// The goal-scope exhaustion the root task's own ledger reports right now:
/// what is spoken for — consumption and still-outstanding child escrow
/// together — against the goal's allocation.
fn goal_scope_exhaustion(
    task: &AgentTask,
    dimension: AgentBudgetDimension,
) -> AgentBudgetExhaustion {
    let limit = task.escrow.allocation().get(dimension).unwrap_or(0);
    let available = task.escrow.available(dimension).unwrap_or(0);
    AgentBudgetExhaustion::new(dimension, limit, limit.saturating_sub(available))
}

/// The conserved dimension whose assignment refusal no settlement can relieve,
/// when there is one: zero available headroom for `request` and no
/// outstanding child escrow in that dimension whose return could restore any.
///
/// `request` is the run request [`task_budget_refusal`] refused, the
/// agent-bound one an assignment decision derives
/// ([`agent_bound_request`]).
fn permanent_budget_exhaustion(
    task: &AgentTask,
    request: &AgentBudgetAllocation,
) -> Option<AgentBudgetDimension> {
    if task.escrow.outstanding().count() >= AGENT_ESCROW_CHILD_CAPACITY {
        return None;
    }
    let affordable = request.narrowed_to(&task.escrow.available_allocation());
    let dimension = affordable.first_empty_for(request)?;
    let outstanding_holds = task
        .escrow
        .outstanding()
        .any(|(_, escrow)| escrow.allocated().get(dimension).unwrap_or(0) > 0);
    (!outstanding_holds).then_some(dimension)
}

/// The dimension in which the goal's own ledger cannot pay for one more
/// epoch, and whether nothing still out could refill it (issue #179).
///
/// An epoch is granted the wake policy's epoch budget, narrowed to what the
/// goal has left. The ledger is what refuses where the goal itself has
/// nothing left in a dimension the epoch's run asks for. The grant would be
/// empty there, and the epoch's task could never escrow a run: the question
/// [`task_budget_refusal`] would ask on the epoch's own ledger, asked before
/// the epoch exists. An empty grant in a dimension the goal still has budget
/// in comes from the policy's own zero. That is the policy's contradiction
/// and not the goal's exhaustion, and no top-up could relieve it, so it is
/// not reported here.
///
/// The shortfall is permanent when no epoch still out holds any of that
/// dimension. The goal's own run, on an agent-owned goal, does not count: its
/// budget comes back only when the task ends or its next generation takes it
/// again, so an occurrence that waited for it would wait for good.
///
/// Unlike [`task_budget_refusal`], this does not report a ledger that holds
/// as many children as it can: that is no dimension's shortfall.
///
/// It keeps the epoch definition's own run request, not the agent-bound one
/// an assignment decision derives ([`agent_bound_request`]), because none of
/// its callers reads the epoch's agent.
fn epoch_ledger_shortfall(task: &AgentTask) -> Option<(AgentBudgetDimension, bool)> {
    let spec = task.goal_mode.continuous()?;
    // With no epoch contract there is no epoch to pay for, and admission
    // fails closed on that by itself.
    let epoch = spec.epoch.as_ref()?;
    let available = task.escrow.available_allocation();
    let wanted = epoch.definition.run_allocation_request();
    let dimension = AgentBudgetDimension::WORK.into_iter().find(|dimension| {
        wanted.get(*dimension).unwrap_or(u64::MAX) > 0 && available.get(*dimension) == Some(0)
    })?;
    let own_run = task
        .assignment
        .as_ref()
        .and_then(|assignment| AgentEscrowChildId::for_run(&assignment.run).ok());
    let held_by_an_epoch = task.escrow.outstanding().any(|(child, escrow)| {
        Some(child) != own_run.as_ref() && escrow.allocated().get(dimension).unwrap_or(0) > 0
    });
    Some((dimension, !held_by_an_epoch))
}

/// What the wake controller is told with each admission: the dimension in
/// which the goal's ledger cannot pay for one more epoch, if there is one.
fn epoch_ledger_gate(task: &AgentTask) -> Option<AgentBudgetDimension> {
    epoch_ledger_shortfall(task).map(|(dimension, _)| dimension)
}

/// Asks the goal's exhaustion policy when a parked occurrence waits on a
/// ledger that nothing can refill (issue #179).
///
/// Run by a delivery and by an epoch's result: the transitions in which an
/// occurrence arrives or an epoch returns what it held. The policy speaks
/// only when the budget is what stands in the way: an occurrence is parked,
/// a place is free and the gate is open. A shortfall that an epoch still out
/// could relieve is left alone, and that epoch's result retries the
/// admission.
///
/// The policy is asked only of a goal that is authorized or parked, the
/// guard its other callers keep. A task with no goal record has no policy,
/// and a goal that is only proposed cannot be ended or parked for budget: in
/// both the occurrence stays parked. With that guard nothing here can fail
/// for a record this binary wrote, which matters inside an epoch's result,
/// where a failure would be the exchange's durable refusal.
fn settle_epoch_ledger_gate(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let Some(task) = state.task.as_ref() else {
        return Ok(());
    };
    if task.status.is_terminal() {
        return Ok(());
    }
    let Some((dimension, true)) = epoch_ledger_shortfall(task) else {
        return Ok(());
    };
    let asked = task.goal_state.as_deref().is_some_and(|goal| {
        matches!(
            goal.status(),
            AgentGoalStatus::Active | AgentGoalStatus::Waiting
        )
    });
    if !asked {
        return Ok(());
    }
    let Some(spec) = task.goal_mode.continuous() else {
        return Ok(());
    };
    let policy = spec.wake_policy.policy().clone();
    let waits = task
        .wake_controller
        .as_ref()
        .is_some_and(|controller| controller.holds_admittable(&policy, now));
    if !waits {
        return Ok(());
    }
    apply_goal_exhaustion(state, operation_id, dimension, now)?;
    // The policy may have closed the gate, and a closed gate owes no re-wake.
    if let Some(controller) = state
        .task
        .as_mut()
        .and_then(|task| task.wake_controller.as_mut())
    {
        controller.ensure_rewakes(&policy, now);
    }
    Ok(())
}

/// Applies the goal's persisted budget-exhaustion policy
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md): hard
/// ceilings deterministically park, escalate, or terminate per persisted
/// policy), inside the transition that observed the exhaustion.
///
/// Idempotent: a goal already parked on the same reason, or already terminal,
/// moves nothing — the consult runs inside command transitions and settle
/// passes alike, and an unchanged exhaustion is not a new fact.
fn apply_goal_exhaustion(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    dimension: AgentBudgetDimension,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let task = state.task_mut()?;
    let Some(goal) = task.goal_state.as_deref() else {
        return Ok(());
    };
    if goal.status().is_terminal() {
        return Ok(());
    }
    let action = goal.spec().spec().exhaustion.action_for(dimension);
    let exhaustion = goal_scope_exhaustion(task, dimension);
    match action {
        AgentGoalExhaustionAction::Park | AgentGoalExhaustionAction::Escalate => {
            let reason = match action {
                AgentGoalExhaustionAction::Park => {
                    AgentGoalWaitReason::BudgetExhausted { exhaustion }
                }
                _ => AgentGoalWaitReason::Escalated { exhaustion },
            };
            let escalation = task
                .goal_state
                .as_deref()
                .and_then(|goal| goal.spec().spec().escalation.clone());
            let goal = task
                .goal_state
                .as_deref_mut()
                .expect("the goal record was read above");
            // A Proposed goal spends nothing already, so there is nothing to
            // park; only an authorized goal parks.
            if !matches!(
                goal.status(),
                AgentGoalStatus::Active | AgentGoalStatus::Waiting
            ) {
                return Ok(());
            }
            let before = goal.status_revision();
            let code = reason.code();
            let moved = goal.park(reason, now)? != before;
            if !moved {
                return Ok(());
            }
            // For a continuous goal the park closes admission in the same
            // compare-and-set, so triggers coalesce and nothing spends — the
            // same durable suspension a failure escalation makes.
            if task.goal_mode.is_continuous() {
                task.wake_controller
                    .get_or_insert_with(AgentWakeControllerState::new)
                    .suspend_by_policy(code);
            }
            let detail = match (action, escalation) {
                (AgentGoalExhaustionAction::Escalate, Some(policy)) => {
                    format!("{code} {exhaustion} escalation {policy}")
                }
                _ => format!("{code} {exhaustion}"),
            };
            state.updated_at = now;
            record_wake_history(
                state,
                AgentTaskHistoryKind::GoalParked,
                operation_id,
                detail,
                now,
            );
        }
        AgentGoalExhaustionAction::Terminate => {
            let goal = task
                .goal_state
                .as_deref_mut()
                .expect("the goal record was read above");
            let reason = AgentGoalTerminalReason::BudgetExhausted { exhaustion };
            let detail = format!(
                "{} {} {exhaustion}",
                reason.status().as_label(),
                reason.code()
            );
            goal.decide(
                AgentGoalDecision {
                    reason,
                    evaluation: None,
                    provenance: None,
                    expected_status_revision: goal.status_revision(),
                },
                now,
            )?;
            // Admission closes with the contract, and the root task ends with
            // the goal: durability does not authorize unbounded compute, and a
            // policy that says terminate means the whole scope stops
            // ([specification 8.1](../../../docs/plans/rakka-agent/spec.md)).
            if task.goal_mode.is_continuous() {
                if let Some(controller) = task.wake_controller.as_mut() {
                    controller.retire_by_policy();
                }
            }
            state.updated_at = now;
            record_wake_history(
                state,
                AgentTaskHistoryKind::GoalDecided,
                operation_id,
                detail,
                now,
            );
            terminate(
                state,
                operation_id,
                AgentTaskTerminalReason::GoalBudgetExhausted { exhaustion },
                now,
            )?;
        }
    }
    Ok(())
}

/// Applies the goal's persisted stagnation policy
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md): bounded
/// repetition and no-progress epochs continue, wait, escalate, or terminate
/// under deterministic policy), inside the epoch-settle transition that
/// observed the trip.
///
/// Every arm is infallible against a record this binary wrote — the exhaustion
/// executor's obligation, inherited because this runs inside an exchange
/// transition where an error becomes a durably replayed refusal. The
/// detection row is always recorded; a `Continue` records nothing else. The
/// gate-side suspension or retirement already landed beside the release; the
/// idempotent re-application here keeps the executor total on every path.
fn apply_goal_stagnation(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    trigger: AgentStagnationTrigger,
    epochs: u32,
    digest: Option<AgentContentDigest>,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let task = state.task_mut()?;
    let Some(goal) = task.goal_state.as_deref() else {
        return Ok(());
    };
    if goal.status().is_terminal() {
        return Ok(());
    }
    // A Proposed goal spends nothing already; only an authorized or parked
    // goal is acted on. The streak was still accounted durably — it is a fact
    // about the epochs — but a suppressed trip is deliberately *not* counted,
    // because it leaves no detection row for the count to correspond to.
    if !matches!(
        goal.status(),
        AgentGoalStatus::Active | AgentGoalStatus::Waiting
    ) {
        return Ok(());
    }
    let action = goal.spec().spec().stagnation_policy.action_for(trigger);
    let escalation = goal.spec().spec().escalation.clone();
    let stagnation_ref = goal.spec().spec().stagnation.clone();
    let detection = format!("{} {epochs} {}", trigger.code(), action.as_label());
    // Past every guard, so the durable counter moves exactly with the
    // detection row recorded below and the metric counts what happened.
    if let Some(controller) = task.wake_controller.as_mut() {
        controller.record_stagnation_trip(trigger);
    }

    let follow_up = match action {
        // Observe-only; `Replan` is refused at spec validation, so its arm is
        // defensively identical rather than silently a park.
        AgentGoalStagnationAction::Continue | AgentGoalStagnationAction::Replan => None,
        AgentGoalStagnationAction::Wait | AgentGoalStagnationAction::Escalate => {
            let goal = task
                .goal_state
                .as_deref_mut()
                .expect("the goal record was read above");
            let before = goal.status_revision();
            let reason = AgentGoalWaitReason::Stagnant { trigger };
            let code = reason.code();
            let moved = goal.park(reason, now)? != before;
            if moved {
                if task.goal_mode.is_continuous() {
                    task.wake_controller
                        .get_or_insert_with(AgentWakeControllerState::new)
                        .suspend_by_policy(code);
                }
                let detail = match (action, escalation, stagnation_ref) {
                    (AgentGoalStagnationAction::Escalate, Some(policy), Some(stagnation)) => {
                        format!("{code} {trigger} {epochs} escalation {policy} policy {stagnation}")
                    }
                    (AgentGoalStagnationAction::Escalate, Some(policy), None) => {
                        format!("{code} {trigger} {epochs} escalation {policy}")
                    }
                    _ => format!("{code} {trigger} {epochs}"),
                };
                Some((AgentTaskHistoryKind::GoalParked, detail, false))
            } else {
                None
            }
        }
        AgentGoalStagnationAction::Terminate => {
            let goal = task
                .goal_state
                .as_deref_mut()
                .expect("the goal record was read above");
            let reason = AgentGoalTerminalReason::Stagnant { trigger, epochs };
            let detail = format!(
                "{} {} {trigger} {epochs}",
                reason.status().as_label(),
                reason.code()
            );
            goal.decide(
                AgentGoalDecision {
                    reason,
                    evaluation: None,
                    provenance: None,
                    expected_status_revision: goal.status_revision(),
                },
                now,
            )?;
            // Admission closes with the contract, and the root task ends with
            // the goal — the exhaustion terminate's posture: durability does
            // not authorize unbounded compute.
            if task.goal_mode.is_continuous() {
                if let Some(controller) = task.wake_controller.as_mut() {
                    controller.retire_by_policy();
                }
            }
            Some((AgentTaskHistoryKind::GoalDecided, detail, true))
        }
    };

    state.updated_at = now;
    record_wake_history_with_digest(
        state,
        AgentTaskHistoryKind::GoalStagnationDetected,
        operation_id,
        detection,
        digest,
        now,
    );
    if let Some((kind, detail, terminates)) = follow_up {
        record_wake_history(state, kind, operation_id, detail, now);
        if terminates {
            terminate(
                state,
                operation_id,
                AgentTaskTerminalReason::GoalStagnant { trigger, epochs },
                now,
            )?;
        }
    }
    Ok(())
}

/// Activates a `Proposed` goal under an authorized command, lifting the
/// proposed-goal admission park when this is a continuous root.
fn activate_goal(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    expected: AgentRevisionNumber,
    provenance: AgentRevisionProvenance,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let task = state.task_mut()?;
    let goal = task
        .goal_state
        .as_deref_mut()
        .ok_or(AgentTaskError::GoalNotCoordinated)?;
    // Every goal entry point observes the deadline: a passed one expires the
    // goal, and the activation below then refuses it as terminal.
    goal.observe_deadline(now);
    goal.activate(expected, provenance.clone(), now)?;
    let mut promoted = None;
    let mut owed = Vec::new();
    if task.goal_mode.is_continuous() {
        let policy = task
            .goal_mode
            .continuous()
            .expect("the mode was just matched")
            .wake_policy
            .policy()
            .clone();
        let ledger_shortfall = epoch_ledger_gate(task);
        // A goal whose epoch spec cannot run (issue #238) activates and
        // admits nothing.
        let promotes = human_owned_epoch(task).is_none();
        let controller = task
            .wake_controller
            .get_or_insert_with(AgentWakeControllerState::new);
        // Lift only the park the proposed goal itself made: an operator's own
        // suspension stays until the operator resumes it.
        if controller.lifecycle().status() == AgentGoalLifecycleStatus::Suspended
            && controller.lifecycle().suspended_reason() == Some(GOAL_PROPOSED_GATE_REASON)
        {
            let revision = controller.lifecycle().lifecycle_revision();
            controller.resume(revision, provenance)?;
            if promotes {
                promoted = controller.promote_admittable_within(&policy, now, ledger_shortfall);
            }
            controller.ensure_rewakes(&policy, now);
            if let Some(wake) = &promoted {
                owed.push(owe_epoch_creation(&scope, task, wake, now)?);
            }
        }
    }
    task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;
    state.updated_at = now;
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalActivated,
        operation_id,
        String::new(),
        now,
    );
    if let Some(wake) = &promoted {
        record_wake_history(
            state,
            AgentTaskHistoryKind::EpochAdmitted,
            operation_id,
            wake.to_string(),
            now,
        );
    }
    // The gate may still be suspended by an operator, in which case the goal
    // parks right back — the projection converges the two records either way.
    project_gate_onto_goal(state, operation_id, None, now)?;
    Ok(owed)
}

/// The one decision core every ingress shares — the open command, the
/// goal-evaluation exchange, and an epoch's verdict (issue #293): observe the
/// deadline, decide, close a continuous
/// gate with the contract, enforce the bound whole, and record the decision
/// row. Every fence the contract owns — status revision, criteria revision,
/// evaluator identity, required evidence — runs inside
/// [`AgentGoalState::decide`], so the two ingresses can never diverge on what
/// a decision must prove.
fn apply_goal_decision(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    decision: AgentGoalDecision,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let task = state.task_mut()?;
    let goal = task
        .goal_state
        .as_deref_mut()
        .ok_or(AgentTaskError::GoalNotCoordinated)?;
    goal.observe_deadline(now);
    let outcome = decision.reason.status();
    let code = decision.reason.code();
    goal.decide(decision, now)?;
    if task.goal_mode.is_continuous() {
        if let Some(controller) = task.wake_controller.as_mut() {
            controller.retire_by_policy();
        }
    }
    // The decision spends growth headroom admission reserved, so it checks
    // the full bound: `decide` truncated the reason strings, but the
    // evaluation reference carries caller-sized artifact fields the record
    // must still be able to hold.
    task.check_bounds(0)?;
    state.updated_at = now;
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalDecided,
        operation_id,
        format!("{} {code}", outcome.as_label()),
        now,
    );
    Ok(())
}

/// Records a terminal goal decision under an authorized command; a terminal
/// continuous goal closes admission with the contract.
///
/// Under a configured evaluator, a criteria decision may not enter here at
/// all: the evaluator's own record is the attestation, and it arrives only
/// through the goal-evaluation exchange, whose sender fence binds it to the
/// root's run, or as an epoch's verdict, whose result's sender fence binds it
/// to an epoch the root admitted (issue #293)
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)). Without a
/// configured evaluator the 4.1 contract stands: any authorized commander may
/// record a criteria decision, still revision- and evidence-fenced.
fn record_goal_decision(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    decision: AgentGoalDecision,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    {
        let task = state.task_mut()?;
        let goal = task
            .goal_state
            .as_deref_mut()
            .ok_or(AgentTaskError::GoalNotCoordinated)?;
        // Every goal entry point observes the deadline, and this one observes
        // it *before* the attestation fence: an expired goal is terminal, and
        // refusing it `task-goal-decision-unattested` would answer the wrong
        // question — the decision is not unattested, the goal is over. The
        // now-terminal goal falls through to `decide`, which refuses it
        // `goal-terminal`. Durability of the expiry itself stays the settle
        // pass's job, as it is for every other refused decision.
        goal.observe_deadline(now);
        if !goal.status().is_terminal()
            && decision.reason.requires_evaluation()
            && goal.spec().spec().evaluator.is_some()
        {
            return Err(AgentTaskError::GoalDecisionUnattested);
        }
    }
    apply_goal_decision(state, operation_id, decision, now)
}

/// Accepts a revised success criteria under an authorized command
/// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md): if the goal
/// changes, evaluations against the old revision are invalid — which the
/// decision door's existing staleness fence enforces, so this command carries
/// no cancellation machinery at all).
fn revise_goal_criteria(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    expected_criteria_revision: AgentRevisionNumber,
    source: AgentGoalCriteriaSource,
    digest: Option<AgentContentDigest>,
    provenance: AgentRevisionProvenance,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let task = state.task_mut()?;
    let goal = task
        .goal_state
        .as_deref_mut()
        .ok_or(AgentTaskError::GoalNotCoordinated)?;
    // Every goal entry point observes the deadline: a passed one expires the
    // goal, and the revision below then refuses it as terminal.
    goal.observe_deadline(now);
    let revision = goal.revise_criteria(expected_criteria_revision, source, digest, provenance)?;
    task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;
    state.updated_at = now;
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalCriteriaRevised,
        operation_id,
        revision.to_string(),
        now,
    );
    Ok(())
}

/// Reactivates a `Waiting` goal under an authorized command — the un-park door
/// of the goal-scope exhaustion policy. One command widens the ledger under
/// the definition ceilings, reactivates the contract, and lifts the
/// goal-driven admission park, in one fenced compare-and-set.
fn resume_goal(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    expected: AgentRevisionNumber,
    top_up: Option<AgentBudgetAllocation>,
    provenance: AgentRevisionProvenance,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let task = state.task_mut()?;
    let goal = task
        .goal_state
        .as_deref_mut()
        .ok_or(AgentTaskError::GoalNotCoordinated)?;
    goal.observe_deadline(now);
    // What the park recorded, before reactivation clears it. An admission
    // suspension is the gate door's wait: resuming it here would lift a
    // suspension this command never examined.
    let wait = goal.wait().cloned();
    let wait_code = wait.as_ref().map(AgentGoalWaitReason::code);
    if matches!(wait, Some(AgentGoalWaitReason::AdmissionSuspended)) {
        return Err(AgentTaskError::GoalWaitOwnedElsewhere {
            code: AgentGoalWaitReason::AdmissionSuspended.code(),
        });
    }
    let parked = goal
        .wait()
        .and_then(AgentGoalWaitReason::exhaustion)
        .copied();
    goal.reactivate(expected, provenance.clone(), now)?;
    if let Some(additional) = &top_up {
        // The widening is the owner's parent-scope allocation decision; the
        // definition ceiling still bounds it
        // ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
        let ceiling = AgentBudgetAllocation::from_ceilings(&task.definition.budgets);
        task.escrow.widen(additional, &ceiling);
    }
    if let Some(exhaustion) = parked {
        // The resume must actually relieve what parked the goal; resuming
        // into the same exhaustion would only re-park on the next decision.
        if task.escrow.available(exhaustion.dimension) == Some(0) {
            return Err(AgentTaskError::GoalResumeUnrelieved {
                exhaustion: goal_scope_exhaustion(task, exhaustion.dimension),
            });
        }
    }
    // The structured reason, not its label: the detector reset below is a
    // durable state change, and a code two reasons could share must not decide
    // it. `wait_code` stays for the gate's own suspension-reason comparison,
    // which is string-keyed on the controller side.
    let stagnant = matches!(wait, Some(AgentGoalWaitReason::Stagnant { .. }));
    let mut promoted = None;
    let mut owed = Vec::new();
    if task.goal_mode.is_continuous() {
        let policy = task
            .goal_mode
            .continuous()
            .expect("the mode was just matched")
            .wake_policy
            .policy()
            .clone();
        // Read after the widening above, so a top-up that covers the epoch
        // admits the occurrence that waited for it.
        let ledger_shortfall = epoch_ledger_gate(task);
        // A goal whose epoch spec cannot run (issue #238) resumes and admits
        // nothing.
        let promotes = human_owned_epoch(task).is_none();
        let controller = task
            .wake_controller
            .get_or_insert_with(AgentWakeControllerState::new);
        // Lift only the park the goal's own policy made — exhaustion or
        // stagnation alike.
        let goal_driven = controller.lifecycle().status() == AgentGoalLifecycleStatus::Suspended
            && controller.lifecycle().suspended_reason() == wait_code;
        if goal_driven {
            let revision = controller.lifecycle().lifecycle_revision();
            controller.resume(revision, provenance)?;
            if promotes {
                promoted = controller.promote_admittable_within(&policy, now, ledger_shortfall);
            }
            controller.ensure_rewakes(&policy, now);
            if let Some(wake) = &promoted {
                owed.push(owe_epoch_creation(&scope, task, wake, now)?);
            }
        }
        if stagnant {
            // The one deliberate non-progress reset
            // ([specification 8.3](../../../docs/plans/rakka-agent/spec.md):
            // never silently reset): the authorized resume clears the
            // detector, with provenance on the contract and the reset in
            // history — otherwise the very next identical epoch would
            // instantly re-park, and the operator who knows the repetition is
            // benign would have no relief valve.
            task.wake_controller
                .get_or_insert_with(AgentWakeControllerState::new)
                .reset_stagnation();
        }
    }
    task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)?;
    state.updated_at = now;
    let mut detail_parts = Vec::new();
    if top_up.is_some() {
        detail_parts.push("top-up");
    }
    if stagnant {
        detail_parts.push("stagnation-reset");
    }
    record_wake_history(
        state,
        AgentTaskHistoryKind::GoalReactivated,
        operation_id,
        detail_parts.join(" "),
        now,
    );
    if let Some(wake) = &promoted {
        record_wake_history(
            state,
            AgentTaskHistoryKind::EpochAdmitted,
            operation_id,
            wake.to_string(),
            now,
        );
    }
    // The gate may still be suspended by an operator, in which case the goal
    // parks right back — the projection converges the two records either way.
    project_gate_onto_goal(state, operation_id, None, now)?;
    Ok(owed)
}

/// Why the task cannot escrow a run right now, when it cannot.
///
/// The affordability answer is derived from the ledger without touching it, so
/// both the decision and the settle pass that predicts the decision ask the same
/// question of the same record. It predicts *every* way `open_child` can refuse
/// — an exhausted dimension and a full child set alike — so the decision path
/// records a stable refusal and stays assignable rather than failing the
/// transition on an error the prediction never saw.
///
/// `request` is the run request the ledger would be debited: the agent-bound
/// one ([`agent_bound_request`]) for the decision and its prediction alike, so
/// both ask the same question. A dimension `request` asks none of is never
/// the refusal's, which is what lets an agent capped at zero be assigned.
fn task_budget_refusal(
    task: &AgentTask,
    request: &AgentBudgetAllocation,
) -> Option<(AgentAssignmentRefusalReason, String)> {
    if task.escrow.outstanding().count() >= AGENT_ESCROW_CHILD_CAPACITY {
        return Some((
            AgentAssignmentRefusalReason::BudgetUnavailable,
            format!(
                "the task cannot escrow a run: its ledger already holds \
                 {AGENT_ESCROW_CHILD_CAPACITY} outstanding children"
            ),
        ));
    }
    let affordable = request.narrowed_to(&task.escrow.available_allocation());
    let dimension = affordable.first_empty_for(request)?;
    // The exhaustion reports what is *spoken for* — consumption and
    // still-outstanding child escrow together — because that is what the
    // headroom is measured against. Reporting consumption alone would tell an
    // operator "consumed 0 of 10" about a ledger whose 10 are all escrowed to
    // a child that has not settled yet.
    let limit = task.escrow.allocation().get(dimension).unwrap_or(0);
    let available = task.escrow.available(dimension).unwrap_or(0);
    let exhaustion = AgentBudgetExhaustion::new(dimension, limit, limit.saturating_sub(available));
    Some((
        AgentAssignmentRefusalReason::BudgetUnavailable,
        format!("the task cannot escrow a run: {exhaustion}"),
    ))
}

/// What one assignment decision is made against: the agent facts read from
/// durable state, and what the deployment's work gate answered (issue #305).
///
/// The answer travels beside the readiness rather than inside it, so the
/// public [`AgentAssignmentReadiness`] keeps its shape.
#[derive(Debug)]
struct AssignmentInputs {
    /// The agent facts.
    readiness: AgentAssignmentReadiness,
    /// The gate's answer, or [`AgentWorkAnswer::NotAsked`].
    work: AgentWorkAnswer,
}

/// Why the work an assignment decision on `task` would start arose, as the
/// deployment's work gate is told it (issue #305). The first match wins: a
/// pending handoff's target, a pending board claim, an epoch, a delegated
/// child, and otherwise root work.
fn work_origin(task: &AgentTask) -> AgentWorkOrigin {
    if task_handoff_pending(task) {
        AgentWorkOrigin::HandoffTarget
    } else if task_team_claim_pending(task) {
        AgentWorkOrigin::TeamClaim
    } else if is_epoch(task) {
        AgentWorkOrigin::Epoch
    } else if task.delegation.is_some() || task.parent.is_some() {
        AgentWorkOrigin::DelegatedChild
    } else {
        AgentWorkOrigin::Root
    }
}

/// [`work_origin`] for a task that does not exist yet: the creation of an
/// epoch carries its wake, and a delegated child its delegation or parent.
/// A creation is never a handoff or a claim.
fn creation_work_origin(creation: &AgentTaskCreation) -> AgentWorkOrigin {
    if creation.wake.is_some() {
        AgentWorkOrigin::Epoch
    } else if creation.delegation.is_some() || creation.parent.is_some() {
        AgentWorkOrigin::DelegatedChild
    } else {
        AgentWorkOrigin::Root
    }
}

/// What the deployment's work gate would be asked about one assignment
/// decision (issue #305), and the facts of the task that decide whether its
/// answer could change that decision.
///
/// Both readiness paths, a command's and the settle pass's, ask through
/// [`Self::could_matter`], so the rule is written once.
#[derive(Debug, Clone, Copy)]
struct WorkQuestion {
    /// Why the work arose, as the gate is told it.
    origin: AgentWorkOrigin,
    /// Whether the task has an assignment left to spend.
    assignments_left: bool,
    /// Whether a board claim is pending on the task.
    team_claim_pending: bool,
    /// Whether the decision waits on dependencies the task has not resolved,
    /// so it decides nothing whatever the gate says. Only a creation knows
    /// this before its transition runs (issue #315).
    waits_on_dependencies: bool,
}

impl WorkQuestion {
    /// The question about a decision on `task` as it stands.
    fn about_task(task: &AgentTask) -> Self {
        Self::about(task, work_origin(task))
    }

    /// The question about the target a handoff recorded on `task` would be
    /// offered. Recording the transfer spends no assignment and leaves any
    /// claim as it is, so the task's facts before it are the decision's.
    fn about_handoff_target(task: &AgentTask) -> Self {
        Self::about(task, AgentWorkOrigin::HandoffTarget)
    }

    fn about(task: &AgentTask, origin: AgentWorkOrigin) -> Self {
        Self {
            origin,
            assignments_left: task.assignments < task.definition.limits.max_assignments,
            team_claim_pending: task_team_claim_pending(task),
            waits_on_dependencies: false,
        }
    }

    /// The question about a creation. A task that does not exist yet has
    /// spent no assignment, and a definition permits at least one; nothing
    /// claims it yet. A creation that declares a dependency creates its task
    /// blocked, waiting on it.
    fn about_creation(creation: &AgentTaskCreation) -> Self {
        Self {
            origin: creation_work_origin(creation),
            assignments_left: true,
            team_claim_pending: false,
            waits_on_dependencies: !creation.dependencies.is_empty(),
        }
    }

    /// Whether the gate's answer could change the decision `readiness` leads
    /// to. It cannot when an earlier step of [`decide_assignment`] settles
    /// the decision whatever the gate says: the agent's own refusal, the
    /// board claim's team-coordination door, and an exhausted assignment
    /// limit (which ends the task, or resolves a pending handoff or claim).
    /// Nor can it when the task will wait on its dependencies, deciding
    /// nothing (issue #315). The gate is asked about nothing else.
    fn could_matter(&self, readiness: &AgentAssignmentReadiness) -> bool {
        readiness.refusal().is_none()
            && !(self.team_claim_pending && !readiness.permits_team_coordination)
            && self.assignments_left
            && !self.waits_on_dependencies
    }
}

/// The room a command whose assignment decision a work-gate fault skipped
/// keeps, beyond that decision made with no gate, for the deployment's
/// ceilings (issue #313).
///
/// A gate that later says start widens the assignment: a cap in every
/// dimension it bounds, each recorded as the deployment's, and narrowed
/// limits. The widest it gets is an agent with no figures of its own under a
/// deployment that sets every ceiling at the widest figure each holds;
/// `the_widest_handoff_a_gate_fault_lets_commit_still_assigns_its_target` in
/// `tests/task_bounded_state.rs` measures that and holds this figure to it.
/// Measured on 2026-12-25 it adds 481 bytes, so this keeps about twice that.
const WORK_GATE_CEILINGS_HEADROOM_BYTES: usize = 1024;

/// Refuses a command whose assignment decision a work-gate fault skipped
/// when that decision could not fit (issue #313).
///
/// The decision runs on a throwaway copy of `state` with no gate answer, as
/// it ran before issue #305. Its error refuses the command, as the inline
/// decision's did. When it would assign, the copy must also keep
/// [`WORK_GATE_CEILINGS_HEADROOM_BYTES`] below the bound. Otherwise a handoff
/// near the bound would commit its transfer, and every later settle pass
/// would fail the target's assignment: the task would neither flush its
/// history nor drive what it owes until something ended it.
fn require_room_for_skipped_decision(
    state: &AgentTaskState,
    readiness: &AgentAssignmentReadiness,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let Some(generation) = state.task().map(|task| task.assignment_generation) else {
        return Ok(());
    };
    let mut decided = state.clone();
    decide_assignment(&mut decided, readiness, &AgentWorkAnswer::NotAsked, now)?;
    let task = decided.task_mut()?;
    if task.assignment_generation != generation {
        task.check_bounds(WORK_GATE_CEILINGS_HEADROOM_BYTES)?;
    }
    Ok(())
}

/// What a [`AgentTaskEntityCommand::CreateUnlessHeld`] creation answers when
/// the deployment's work gate did not tell it to start (issue #305):
/// [`AgentTaskError::WorkHeld`] with the gate's code under a hold, and
/// [`AgentTaskError::WorkGate`] with the gate's bounded message on a fault.
/// `None` when the gate said start or was not asked.
fn unstarted_creation_error(inputs: &AssignmentInputs) -> Option<AgentTaskError> {
    let agent = inputs.readiness.agent.clone();
    match &inputs.work {
        AgentWorkAnswer::Hold(code) => Some(AgentTaskError::WorkHeld {
            agent,
            code: code.clone(),
        }),
        AgentWorkAnswer::Fault(message) => Some(AgentTaskError::WorkGate {
            agent,
            message: message.clone(),
        }),
        AgentWorkAnswer::NotAsked | AgentWorkAnswer::Start(_) => None,
    }
}

/// The refusal one assignment decision would record now, if it would record
/// one.
///
/// It mirrors [`decide_assignment`]'s order, so the settle pass can predict the
/// decision without running it. It deliberately reports nothing when the
/// decision would change the task rather than refuse it again: an exhausted
/// assignment limit ends the task, and a terminated agent (issue #231)
/// cancels it, or, while a handoff or a board claim is pending, either
/// resolves that transfer or claim refused. Each is a change worth a
/// transition, not a refusal to deduplicate against. The terminated agent
/// matters because an earlier build refused it — `agent-not-active`, "agent …
/// is terminated" — so that refusal may be on record, and reporting it would
/// let the settle pass skip the decision that now acts on it.
///
/// A hold by the deployment's work gate (issue #305) sits where the decision
/// puts it, after the exhausted limit and before the budget: a hold on the
/// task's own assignment reports `work-held` under the gate's code, and a
/// hold on a pending handoff or board claim reports nothing, because
/// resolving that transfer or claim is a change. A gate fault records
/// nothing, so it reports nothing.
fn pending_assignment_refusal(
    task: &AgentTask,
    readiness: &AgentAssignmentReadiness,
    work: &AgentWorkAnswer,
) -> Option<(AgentAssignmentRefusalReason, String)> {
    if readiness.agent_terminated() {
        return None;
    }
    if let Some(refusal) = readiness.refusal() {
        return Some(refusal);
    }
    if task.assignments >= task.definition.limits.max_assignments {
        return None;
    }
    match work {
        AgentWorkAnswer::Hold(code) => {
            if task_handoff_pending(task) || task_team_claim_pending(task) {
                return None;
            }
            return Some((AgentAssignmentRefusalReason::WorkHeld, code.clone()));
        }
        AgentWorkAnswer::Fault(_) => return None,
        AgentWorkAnswer::NotAsked | AgentWorkAnswer::Start(_) => {}
    }
    task_budget_refusal(
        task,
        &agent_bound_request(task, &run_ceilings(readiness, work)),
    )
}

/// The ceilings one assigned run is bound by: its agent's (issue #257),
/// narrowed by minimum to the deployment's when the work gate said start
/// (issue #305). With no gate asked they are the agent's alone; a hold or a
/// fault never reaches an assignment.
fn run_ceilings(
    readiness: &AgentAssignmentReadiness,
    work: &AgentWorkAnswer,
) -> AgentBudgetCeilings {
    work.deployment_ceilings()
        .map_or(readiness.budgets, |deployment| {
            readiness.budgets.narrowed_to(deployment)
        })
}

/// The run request one assignment decision makes of the task's ledger: the
/// task definition's run request, narrowed to the conserved `ceilings` the
/// run is bound by ([`run_ceilings`]): its agent's (issue #257), and the
/// deployment's cap when there is one (issue #305).
///
/// The decision derives it once and checks, predicts and debits that one
/// request. A dimension either caps at zero is therefore asked for zero, and
/// an empty ledger there refuses nothing.
fn agent_bound_request(task: &AgentTask, ceilings: &AgentBudgetCeilings) -> AgentBudgetAllocation {
    task.definition
        .run_allocation_request()
        .narrowed_to(&AgentBudgetAllocation::from_ceilings(ceilings))
}

/// The limits one assigned run inherits: the task's own, narrowed to the
/// elapsed limit, active limit and limit on calls at once of the `ceilings`
/// the run is bound by ([`run_ceilings`], issues #257 and #305). Each composes
/// by minimum, the epoch deadline already in the task's limits included.
fn agent_bound_limits(task: &AgentTask, ceilings: &AgentBudgetCeilings) -> AgentBudgetLimits {
    task.escrow
        .limits()
        .narrowed_to(&AgentBudgetLimits::from_ceilings(ceilings))
}

/// The cap one assigned run's escrow is held to, top-ups included, and whose
/// figure it is in each dimension it bounds; `None` when it binds in none
/// (issues #257 and #305).
///
/// Its figure in each conserved dimension is the smaller of the `agent`'s and
/// the `deployment`'s, where either sets one. The binder says which: the
/// agent's where the deployment sets none or a larger one, the deployment's
/// where the agent sets none or a larger one, and both where they are equal.
///
/// It can bind where that figure is below the most this task's ledger could
/// ever give one run. That most is unbounded where the ledger is. A
/// task holding a goal can have its ledger widened up to its definition's
/// ceiling (`resume_goal`), so its most is the larger of that ceiling and the
/// ledger's allocation, and unbounded where the ceiling is. Any other ledger,
/// an epoch's included, is never widened, so its most is its allocation. A
/// dimension the task's own run request asks none of is left out: no grant
/// or top-up there can reach that figure.
///
/// Recording the cap only where it can bind keeps the ledger of a task no
/// wider than its agent at the version an older build reads.
fn agent_run_cap(
    task: &AgentTask,
    agent: &AgentBudgetCeilings,
    deployment: Option<&AgentBudgetCeilings>,
) -> Option<(AgentBudgetAllocation, AgentRunCapBinders)> {
    let agent = AgentBudgetAllocation::from_ceilings(agent);
    let deployment = deployment.map(AgentBudgetAllocation::from_ceilings);
    let asked = task.definition.run_allocation_request();
    let ceiling = AgentBudgetAllocation::from_ceilings(&task.definition.budgets);
    let mut cap = AgentBudgetAllocation::unbounded();
    let mut bound_by = AgentRunCapBinders::new();
    for dimension in AgentBudgetDimension::CONSERVED {
        let offered = deployment.and_then(|deployment| deployment.get(dimension));
        let (figure, binder) = match (agent.get(dimension), offered) {
            (None, None) => continue,
            (Some(own), None) => (own, AgentRunCapBinder::Agent),
            (None, Some(offered)) => (offered, AgentRunCapBinder::Deployment),
            (Some(own), Some(offered)) if own < offered => (own, AgentRunCapBinder::Agent),
            (Some(own), Some(offered)) if offered < own => (offered, AgentRunCapBinder::Deployment),
            (Some(own), Some(_)) => (own, AgentRunCapBinder::Both),
        };
        if asked.get(dimension) == Some(0) {
            continue;
        }
        let most = task.escrow.allocation().get(dimension).and_then(|held| {
            if task.goal_state.is_some() {
                ceiling.get(dimension).map(|ceiling| ceiling.max(held))
            } else {
                Some(held)
            }
        });
        if most.is_none_or(|most| figure < most) {
            cap.set(dimension, Some(figure));
            bound_by.insert(dimension, binder);
        }
    }
    (!bound_by.is_empty()).then_some((cap, bound_by))
}

/// Whose figure a run's escrow cap is, per dimension it bounds (issue #305).
type AgentRunCapBinders = BTreeMap<AgentBudgetDimension, AgentRunCapBinder>;

/// Whether the refusal on record already states this fact, so recording it
/// again would add nothing.
fn assignment_refusal_is_current(
    task: &AgentTask,
    agent: &AgentId,
    reason: AgentAssignmentRefusalReason,
    detail: &str,
) -> bool {
    task.last_refusal
        .as_ref()
        .is_some_and(|last| last.agent == *agent && last.reason == reason && last.detail == detail)
}

/// Records one assignment refusal and stays assignable.
///
/// Failing closed here is not failing the task: resuming the agent, widening
/// its envelope, re-admitting it, or an earlier generation settling its escrow
/// all let the next decision succeed without re-creating anything. The refusal
/// deduplicates against the one on record, because the decision runs inside the
/// command transition and again on every settle pass, and the same agent
/// refused for the same reason is not a new fact.
///
/// A terminated agent is the exception, and never reaches here: no later
/// decision could succeed for it, so [`decide_assignment`] requests the task's
/// cancellation with reason `agent-terminated` instead of leaving it
/// assignable (issue #231).
///
/// A hold by the deployment's work gate is recorded here as reason
/// `work-held` with the gate's code as the detail (issue #305), and
/// deduplicates the same way: a pass over a task still held under the same
/// code writes nothing, and a changed code is a new fact, recorded once.
fn refuse_assignment(
    state: &mut AgentTaskState,
    readiness: &AgentAssignmentReadiness,
    reason: AgentAssignmentRefusalReason,
    detail: impl Into<String>,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let detail = bounded_detail(detail);
    let task = state.task_mut()?;
    if assignment_refusal_is_current(task, &readiness.agent, reason, &detail) {
        // Re-recording it — on the settle pass of the same command, or on every
        // recovery sweep while the agent stays refused — would grow the
        // append-only history without a new fact.
        return Ok(None);
    }

    task.last_refusal = Some(AgentAssignmentRefusal {
        agent: readiness.agent.clone(),
        reason,
        detail: detail.clone(),
        refused_at: now,
    });
    let status = task.status;
    let operation_id = assignment_operation_id(&scope, task.assignment_generation.next())?;
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::AssignmentRefused,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(format!("{}: {detail}", reason.code()))
    });
    Ok(None)
}

/// Decides one assignment against the agent facts the entity read from durable
/// state, and returns the exchanges the decision owes: the run-creation
/// command of a decided assignment, or — when the decision exhausts the
/// task's assignments instead — the terminal reports the newly terminal task
/// owes upward, from this same compare-and-set.
///
/// A terminated agent cancels the task instead of being refused (issue
/// #231), and the decision returns what that cancellation owes. A pending
/// handoff's target or a pending claim's claimant is not the task's own
/// agent, so a terminated one is refused like any other, and the transfer or
/// the claim resolves.
///
/// `work` is what the deployment's work gate answered (issue #305), and the
/// decision reads it in this order: the agent's own refusals, the board
/// claim's coordination door, the exhausted assignment limit, then the
/// gate's hold, then the budget, then the assignment. A caller asks the gate
/// only when its answer could change the decision
/// (`WorkQuestion::could_matter`), with one exception: a
/// [`AgentTaskEntityCommand::CreateUnlessHeld`] is asked about its creation
/// even when its agent is suspended, and step 1 then settles the decision
/// unless the gate held the creation. Otherwise the order matters only for a
/// write that lands between the ask and this decision. A hold on a pending
/// handoff or board claim resolves that transfer or claim refused
/// `work-held`; a hold on the task's own assignment is recorded as a refusal
/// with the gate's code, spends no generation, opens no escrow, and never
/// consults the goal's exhaustion policy. A gate fault decides nothing: both
/// callers skip the decision on one (the command's transition and the settle
/// pass), so none reaches here, and one that did would return at once,
/// never taken for a start.
///
/// The transition is idempotent on the task's own state: a task that already has
/// an assignment is not assignable, so a replay produces no second generation.
fn decide_assignment(
    state: &mut AgentTaskState,
    readiness: &AgentAssignmentReadiness,
    work: &AgentWorkAnswer,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let scope = state.scope.clone();
    let task = state.task_mut()?;
    if !task.awaits_assignment() {
        return Ok(Vec::new());
    }
    if work.is_fault() {
        // Every caller skips the decision on a fault (issue #305); one that
        // forgot would decide nothing, and never take the fault for a start.
        debug_assert!(
            false,
            "a work gate fault reached the assignment decision: {work:?}"
        );
        return Ok(Vec::new());
    }

    // The handoff single-attempt rule ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)):
    // the transfer's target gets exactly one assignment-generation attempt,
    // and every definitive refusal of it resolves the handoff — restoring the
    // stashed source — rather than parking the task in a refusal loop or
    // terminalizing it over a source run that is fenced-alive awaiting the
    // resolution.
    let handoff_pending = task_handoff_pending(task);
    // The claim single-attempt rule mirrors the handoff's: the claimant gets
    // exactly one assignment-generation attempt, and every definitive
    // refusal of it resolves the claim — reopening the board entry through
    // the owed claim result — rather than parking the task in a refusal
    // loop.
    let team_claim_pending = task_team_claim_pending(task);
    if let Some((reason, detail)) = readiness.refusal() {
        if handoff_pending {
            return resolve_handoff_refusal(state, reason.code(), now);
        }
        if team_claim_pending {
            return resolve_team_claim_refusal(state, reason.code(), now);
        }
        if readiness.agent_terminated() {
            // Final: no later decision could succeed, so a refusal would
            // only repeat on every settle. The task asks for its own
            // cancellation, under the reason and the derived operation id
            // the settle pass's terminated-agent step uses (issue #231).
            let operation_id = agent_terminated_operation_id(&scope)?;
            return request_task_cancellation(
                state,
                &operation_id,
                AgentTaskTerminalReason::CancellationRequested {
                    reason: AGENT_TERMINATED_CODE.to_string(),
                },
                now,
            );
        }
        return Ok(refuse_assignment(state, readiness, reason, detail, now)?
            .into_iter()
            .collect());
    }

    // The board claim's own authority door
    // ([specification 8.8](../../../docs/plans/rakka-agent/spec.md)): a claim
    // spends the `Team` coordination capability, so a member whose *definition*
    // never granted it may not buy an assignment generation off a shared board
    // — however the board's membership was wired. Membership is trusted
    // application data and deliberately not an authority source of its own; the
    // envelope is, and this is the door it is read at, the same door the task
    // definition and operation class are read at.
    //
    // It is checked only for a claim. A direct assignment of the same task to
    // the same agent is untouched, because it spends no coordination capability.
    if team_claim_pending && !readiness.permits_team_coordination {
        // Definitive by construction: no re-drive can produce a different
        // answer while the definition stands, so the claim resolves — reopening
        // the entry for a member that *is* authorized — instead of parking the
        // task in a refusal loop.
        return resolve_team_claim_refusal(state, "team-coordination-unauthorized", now);
    }

    if task.assignments >= task.definition.limits.max_assignments {
        if handoff_pending {
            return resolve_handoff_refusal(state, "handoff-assignments-exhausted", now);
        }
        if team_claim_pending {
            // The claim resolves rather than the task terminating: the
            // board's members decide what an unassignable entry means, and
            // the claim ceiling bounds how often they may ask.
            return resolve_team_claim_refusal(state, "team-claim-assignments-exhausted", now);
        }
        let assignments = task.assignments;
        let operation_id = assignment_operation_id(&scope, task.assignment_generation)?;
        terminate(
            state,
            &operation_id,
            AgentTaskTerminalReason::AssignmentsExhausted { assignments },
            now,
        )?;
        // The exhaustion closed this task's ledger — every refused
        // generation's escrow was released at its settle, so nothing is
        // outstanding — and a delegated child's parent is parked awaiting
        // exactly this outcome: the reports the terminal task owes upward
        // are accurate now, and owed from this same compare-and-set.
        return owed_child_reports(state, now, 0);
    }

    // The deployment's hold (issue #305). It comes after the exhausted limit,
    // which ends the task whatever the gate said, and before the budget, so
    // a held task neither escrows nor consults its goal's exhaustion policy.
    // A pending handoff or claim resolves refused, under the single-attempt
    // rule its other refusals follow.
    if let AgentWorkAnswer::Hold(code) = work {
        if handoff_pending {
            return resolve_handoff_refusal(state, AGENT_WORK_HELD_CODE, now);
        }
        if team_claim_pending {
            return resolve_team_claim_refusal(state, AGENT_WORK_HELD_CODE, now);
        }
        return Ok(refuse_assignment(
            state,
            readiness,
            AgentAssignmentRefusalReason::WorkHeld,
            code.as_str(),
            now,
        )?
        .into_iter()
        .collect());
    }

    let (agent_definition_revision, agent_settings_revision) =
        match (readiness.definition_revision, readiness.settings_revision) {
            (Some(definition), Some(settings)) => (definition, settings),
            _ => return Err(AgentTaskError::NotReady),
        };

    let generation = task.assignment_generation.next();
    let run = run_id_for_assignment(scope.task(), generation)?;
    let run_scope =
        AgentRunScope::new(scope.tenant().clone(), readiness.agent.clone(), run.clone())?;
    let operation_id = assignment_operation_id(&scope, generation)?;

    // The escrow debit, inside the creating transition
    // ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)). It is
    // decided against the same record it is written to, which is what makes
    // oversubscription impossible without any distributed transaction: the task
    // is the ledger's only writer, and the assignment that carries the grant
    // commits with the debit.
    //
    // Affordability is settled before anything is debited, so the refusal path
    // leaves the ledger exactly as it found it. Refusing is not failing: the
    // task stays assignable, and an earlier generation's settlement may restore
    // the headroom, so this takes the same path a suspended agent's refusal
    // takes.
    //
    // The request is bound to the agent the run is assigned to (issue #257),
    // and to the deployment's cap when its work gate said start (issue #305):
    // derived once, it is what the refusal checks, what the settle pass
    // predicts, and what the ledger is debited.
    let ceilings = run_ceilings(readiness, work);
    let request = agent_bound_request(task, &ceilings);
    if let Some((reason, detail)) = task_budget_refusal(task, &request) {
        if handoff_pending {
            // The source's escrow child is still open — settlement travels
            // only post-terminal, and the source is fenced non-terminal — so
            // an exact-fit budget cannot afford the target's generation. Fail
            // closed: the handoff resolves refused and the source resumes
            // with the failed tool result, rather than the task parking over
            // a fenced-alive source (the user-approved posture; a reserved
            // handoff allowance is a recorded policy hook, not this slice).
            return resolve_handoff_refusal(state, "handoff-budget-unaffordable", now);
        }
        if team_claim_pending {
            // Fail closed exactly as the handoff does: the claim resolves
            // refused and the board reopens, rather than the task parking a
            // claim over headroom that may never return.
            return resolve_team_claim_refusal(state, "team-claim-budget-unaffordable", now);
        }
        // A refusal no settlement can relieve — zero headroom and nothing
        // outstanding to return — is the goal scope's own exhaustion, and the
        // goal's persisted policy decides what it does about it.
        let permanent = permanent_budget_exhaustion(task, &request);
        let refusal = refuse_assignment(state, readiness, reason, detail, now)?;
        if let Some(dimension) = permanent {
            apply_goal_exhaustion(state, &operation_id, dimension, now)?;
        }
        return Ok(refusal.into_iter().collect());
    }
    // The cap holds the run's top-ups to the smaller of its agent's figures
    // and the deployment's, on the task's own record: a top-up is applied
    // where neither can be read. The escrow records whose figure each
    // dimension's cap is, for a stop at it to say (issue #305).
    let (cap, bound_by) = agent_run_cap(task, &readiness.budgets, work.deployment_ceilings())
        .map_or((None, AgentRunCapBinders::new()), |(cap, bound_by)| {
            (Some(cap), bound_by)
        });
    let allocation = task.escrow.open_child_with_attributed_cap(
        AgentEscrowChildId::for_run(&run)?,
        &request,
        cap,
        bound_by,
    )?;
    let budget = AgentBudgetGrant::new(allocation, agent_bound_limits(task, &ceilings));

    let assignment = AgentTaskAssignment {
        generation,
        agent: readiness.agent.clone(),
        run,
        status: AgentAssignmentStatus::Offered,
        agent_definition_revision,
        agent_settings_revision,
        operation_id: operation_id.clone(),
        assigned_at: now,
    };

    let command = AgentRunAssignment {
        task: scope.clone(),
        run: run_scope.clone(),
        generation,
        definition: task.definition.clone(),
        input: task.input.clone(),
        goal: task.goal.clone(),
        budget,
        agent_definition_revision,
        agent_settings_revision,
        delegation: delegation_envelope_for(task),
        assigned_at: now,
    };
    // The payload is bounded by the substrate. A definition and input that do
    // not fit belong behind an artifact reference, and the decision fails closed
    // rather than persisting an assignment whose command can never be delivered.
    let payload = AgentExchangePayload::encode(AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE, &command)?;
    // The assignment carries the ingress's causal chain onward: the segment
    // that created the task is the cause of the assignment it decided
    // ([specification 17.5]). Stamping the empty context is stamping nothing.
    let envelope = AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::Assignment,
        AgentEntityAddress::Task(scope),
        AgentEntityAddress::Run(run_scope),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        now,
    )?
    .with_telemetry(task.telemetry.clone());

    task.assignment_generation = generation;
    task.assignments += 1;
    task.status = AgentTaskStatus::Assigned;
    task.last_refusal = None;
    task.assignment = Some(assignment.clone());
    // A pending handoff records the generation it minted, in this same
    // compare-and-set: the provenance's target generation is what the
    // acceptance flip and the result notice key on.
    if let Some(handoff) = task.handoff.as_deref_mut() {
        if !handoff.is_settled()
            && handoff.target == assignment.agent
            && handoff.target_generation.is_none()
        {
            handoff.target_generation = Some(generation);
        }
    }
    // A pending board claim records the generation it minted the same way:
    // the claim's target generation is what the acceptance flip and the
    // claim-result notice key on.
    if let Some(claim) = task.team_claim.as_deref_mut() {
        if !claim.is_settled()
            && claim.member == assignment.agent
            && claim.target_generation.is_none()
        {
            claim.target_generation = Some(generation);
        }
    }
    // The assignment spends growth headroom admission reserved, so it checks
    // the full bound: it cannot fail for a record admission accepted.
    task.check_bounds(0)?;

    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::AssignmentDecided,
            operation_id.clone(),
            AgentTaskStatus::Assigned,
            now,
        )
        .with_assignment(&assignment)
    });
    Ok(vec![envelope])
}

/// Validates one proposed result by deterministic rules alone, and records the
/// durable decision.
///
/// Nothing here performs I/O: a model-assisted or external evaluator is a
/// durable effect that returns evidence to the task, never a call from inside
/// this transition ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
fn apply_result_proposal(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let proposal: AgentTaskResultProposal = match envelope
        .payload()
        .decode(AGENT_TASK_RESULT_PROPOSAL_PAYLOAD_TYPE)
    {
        Ok(proposal) => proposal,
        Err(error) => return refuse(state, error.code(), error.to_string()),
    };

    if proposal.causation_id.as_str().len() > AGENT_IDENTITY_MAX_LENGTH {
        // The causation id is the one externally supplied field a rejection
        // persists whose type does not bound itself, and the admission-time
        // growth reserve is sized against bounded fields only. Refusing costs
        // the run nothing; a corrected proposal is a new decision.
        return refuse(
            state,
            "proposal-causation-too-long",
            format!(
                "the proposal's causation id is {} bytes, and the task persists at most \
                 {AGENT_IDENTITY_MAX_LENGTH}",
                proposal.causation_id.as_str().len()
            ),
        );
    }

    let Some(task) = state.task.as_ref() else {
        return refuse(
            state,
            "task-not-created",
            "the task does not exist".to_string(),
        );
    };

    if task.status.is_terminal() {
        return refuse(
            state,
            "task-terminal",
            format!("the task is already {}", task.status),
        );
    }

    // The assignment fence. A run of a superseded generation may not complete the
    // public task, and its proposal must not consume the live run's rejection
    // budget ([specification 9.3](../../../docs/plans/rakka-agent/spec.md)).
    let Some(assignment) = task.assignment.as_ref() else {
        return refuse(
            state,
            "task-not-assigned",
            "the task has no current assignment".to_string(),
        );
    };
    if assignment.generation != proposal.generation || assignment.run != proposal.run {
        return refuse(
            state,
            AGENT_TASK_REFUSAL_STALE_GENERATION,
            format!(
                "generation {} is not the current generation {}",
                proposal.generation, assignment.generation
            ),
        );
    }

    // The cancellation fence ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)):
    // a requested cancellation immediately stops new validation, so a run
    // racing its proposal against the run-cancel exchange converges on the
    // wind-down whichever message arrives first. Definitive — the run's
    // settle rule winds it down exactly as a terminal task's refusal would.
    if task.cancellation.is_some() {
        return refuse(
            state,
            AGENT_TASK_REFUSAL_CANCEL_REQUESTED,
            "the task's cancellation is propagating; no proposal can be validated".to_string(),
        );
    }

    let digest = proposal.content.digest();
    let proposal_id = proposal.proposal_id.clone();
    let status_before = task.status;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::ResultProposed,
            proposal_id.clone(),
            status_before,
            now,
        )
        .with_digest(digest.clone())
        .with_detail(proposal.run.to_string())
    });

    let task = state.task.as_ref().expect("the task exists on this path");
    match task
        .definition
        .validate_result(&AgentResultClaim::from_proposal(&proposal))
    {
        Ok(()) => accept_result(state, &proposal, digest, now),
        Err(cause) => reject_result(state, &proposal, digest, cause, now),
    }
}

/// How the origin-neutral acceptance core resolved.
enum ResultAcceptanceCore {
    /// The result committed and the task terminalized `Completed`.
    Accepted,
    /// The accepted result would push the materialized record past its
    /// bound; the write was rolled back and nothing committed.
    Bounds(AgentTaskError),
    /// The task turned terminal under the acceptance — a defensive shield
    /// the fence ladders make unreachable.
    AlreadyTerminal,
}

/// Commits one validated result: the accepted-result cell, the `Completed`
/// terminal, and the `ResultAccepted` history row.
///
/// Origin-neutral — the run's proposal wrapper passes no principal and the
/// human submission passes its authenticated one — so both commit the
/// identical transition. The caller ensures the task exists.
fn accept_result_core(
    state: &mut AgentTaskState,
    accepted: &AgentAcceptedResult,
    principal: Option<&str>,
    now: AgentTimestampMillis,
) -> ResultAcceptanceCore {
    let bounded = {
        let task = state.task.as_mut().expect("the task exists on this path");
        task.accepted_result = Some(Box::new(accepted.clone()));
        // An accepted result is not covered by the admission reserve: unlike
        // an assignment or a rejection, an oversized one has a graceful retry
        // — the submitter resubmits it behind an artifact reference.
        task.check_bounds(0)
    };
    if let Err(error) = bounded {
        // The accepted result would push the materialized record past its bound.
        // Refusing is the only safe answer: a task must never persist a record it
        // cannot bound, and the submitter must resubmit the result behind an
        // artifact reference.
        state
            .task
            .as_mut()
            .expect("the task exists on this path")
            .accepted_result = None;
        return ResultAcceptanceCore::Bounds(error);
    }

    let proposal_id = accepted.proposal_id.clone();
    if terminate(
        state,
        &proposal_id,
        AgentTaskTerminalReason::ResultAccepted,
        now,
    )
    .is_err()
    {
        return ResultAcceptanceCore::AlreadyTerminal;
    }

    let digest = accepted.digest.clone();
    let principal = principal.map(str::to_string);
    state.record_history(|sequence| {
        let entry = AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::ResultAccepted,
            proposal_id.clone(),
            AgentTaskStatus::Completed,
            now,
        )
        .with_digest(digest.clone());
        match &principal {
            Some(principal) => entry.with_principal(principal.clone()),
            None => entry,
        }
    });
    state.updated_at = now;
    ResultAcceptanceCore::Accepted
}

fn accept_result(
    state: &mut AgentTaskState,
    proposal: &AgentTaskResultProposal,
    digest: AgentContentDigest,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let accepted = AgentAcceptedResult {
        proposal_id: proposal.proposal_id.clone(),
        run: Some(proposal.run.clone()),
        principal: None,
        definition_id: proposal.definition_id.clone(),
        definition_version: proposal.definition_version,
        result_schema: proposal.result_schema.clone(),
        content: proposal.content.clone(),
        digest,
        evidence: proposal.evidence.clone(),
        accepted_at: now,
    };

    if state.task.is_none() {
        return refuse(
            state,
            "task-not-created",
            "the task does not exist".to_string(),
        );
    }

    match accept_result_core(state, &accepted, None, now) {
        ResultAcceptanceCore::Accepted => decision(AgentTaskDecision::Accepted {
            result: Box::new(accepted),
        }),
        ResultAcceptanceCore::Bounds(error) => refuse(state, error.code(), error.to_string()),
        ResultAcceptanceCore::AlreadyTerminal => refuse(
            state,
            "task-terminal",
            "the task is already terminal".to_string(),
        ),
    }
}

/// What the origin-neutral rejection core committed.
struct ResultRejectionCore {
    /// The durable rejection decision.
    rejection: AgentTaskRejection,
    /// How many further proposals the task will still consider.
    remaining: u32,
    /// The task's status after the decision: unchanged, or `Failed` when
    /// this rejection exhausted the budget.
    status_after: AgentTaskStatus,
}

/// Commits one validation rejection: the counter, the materialized
/// `last_rejection`, the exhaustion terminal when the budget is spent, and
/// the `ResultRejected` history row.
///
/// Origin-neutral exactly like [`accept_result_core`]. The caller ensures
/// the task exists.
fn reject_result_core(
    state: &mut AgentTaskState,
    proposal_id: &AgentOperationId,
    causation_id: &AgentCausationId,
    digest: AgentContentDigest,
    cause: &AgentTaskRejectionCause,
    principal: Option<&str>,
    now: AgentTimestampMillis,
) -> ResultRejectionCore {
    let task = state.task.as_mut().expect("the task exists on this path");

    task.rejection_count += 1;
    let rejection = AgentTaskRejection {
        proposal_id: proposal_id.clone(),
        digest: digest.clone(),
        cause: cause.clone(),
        rejection_count: task.rejection_count,
        causation_id: causation_id.clone(),
        rejected_at: now,
    };
    task.last_rejection = Some(Box::new(rejection.clone()));

    let exhausted = task.rejection_count >= task.definition.limits.max_result_rejections;
    let remaining = task
        .definition
        .limits
        .max_result_rejections
        .saturating_sub(task.rejection_count);
    let rejections = task.rejection_count;

    let status_after = if exhausted {
        // The rejection budget is spent. The task fails; it never silently
        // accepts the proposal it just refused
        // ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
        let _ = terminate(
            state,
            proposal_id,
            AgentTaskTerminalReason::ResultRejectionsExhausted { rejections },
            now,
        );
        AgentTaskStatus::Failed
    } else {
        state
            .task
            .as_ref()
            .map_or(AgentTaskStatus::Failed, |task| task.status)
    };

    let cause_reason = cause.reason.clone();
    let cause_detail = cause.detail.clone();
    let proposal_id = proposal_id.clone();
    let principal = principal.map(str::to_string);
    state.record_history(|sequence| {
        let entry = AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::ResultRejected,
            proposal_id.clone(),
            status_after,
            now,
        )
        .with_digest(digest.clone())
        .with_detail(format!("{cause_reason}: {cause_detail}"));
        match &principal {
            Some(principal) => entry.with_principal(principal.clone()),
            None => entry,
        }
    });
    state.updated_at = now;

    ResultRejectionCore {
        rejection,
        remaining,
        status_after,
    }
}

fn reject_result(
    state: &mut AgentTaskState,
    proposal: &AgentTaskResultProposal,
    digest: AgentContentDigest,
    cause: AgentTaskRejectionCause,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    if state.task.is_none() {
        return refuse(
            state,
            "task-not-created",
            "the task does not exist".to_string(),
        );
    }

    let committed = reject_result_core(
        state,
        &proposal.proposal_id,
        &proposal.causation_id,
        digest,
        &cause,
        None,
        now,
    );

    let feedback = bounded_detail(format!("{}: {}", cause.reason, cause.detail));
    let code = cause.reason.clone();
    let payload = decision_payload(&AgentTaskDecision::Rejected {
        rejection: Box::new(committed.rejection),
        feedback,
        remaining_iterations: committed.remaining,
        status: committed.status_after,
    });
    // A rule rejection is a durable *decision*, not a failure: it travels home as
    // the exchange's result, is returned unchanged on replay, and the run settles
    // on it.
    AgentExchangeResult::rejected(code, "the proposed result was refused", payload)
}

/// The bounded fingerprint under which a rejected submission's operation id
/// enters the task's echo ring.
fn submission_fingerprint(operation_id: &AgentOperationId) -> String {
    AgentContentDigest::of_bytes(operation_id.as_str().as_bytes()).value
}

/// The decision a human submission's operation id already has on record, as a
/// pure read over durable state — `None` when it has none and must be decided.
///
/// This is the whole echo ladder, lifted out of the transition so the entity
/// can answer it *before* it takes any lock on the world: the accepted result
/// and the latest rejection replay idempotently past the operation log's
/// bounded window, and an older rejection is recognized from the bounded
/// fingerprint ring. First-writer-wins — the replay's content is never
/// re-read, so the probe needs only the operation id.
///
/// It is probed before any transition, so a replay is recognized as one and
/// never decided again. Its answer then stands behind the settle pass, as
/// every `Duplicate` does (issue #277), headroom fence included: while the
/// *history sink* is down, or the history outbox is full and cannot drain, the
/// echo answers that error. See the call in [`AgentTaskEntityStore::apply`].
fn probe_human_submission_echo(
    state: &AgentTaskState,
    operation_id: &AgentOperationId,
) -> Option<AgentTaskResult<AgentTaskSubmissionDecision>> {
    let task = state.task.as_ref()?;
    let remaining = task
        .definition
        .limits
        .max_result_rejections
        .saturating_sub(task.rejection_count);
    if let Some(accepted) = task.accepted_result.as_deref() {
        if accepted.proposal_id == *operation_id {
            return Some(Ok(AgentTaskSubmissionDecision {
                disposition: AgentTaskSubmissionDisposition::Accepted,
                code: None,
                feedback: String::new(),
                remaining_attempts: remaining,
                digest: accepted.digest.clone(),
            }));
        }
    }
    if let Some(last) = task.last_rejection.as_deref() {
        if last.proposal_id == *operation_id {
            return Some(Ok(AgentTaskSubmissionDecision {
                disposition: AgentTaskSubmissionDisposition::Rejected,
                code: Some(last.cause.reason.clone()),
                feedback: bounded_detail(format!("{}: {}", last.cause.reason, last.cause.detail)),
                remaining_attempts: remaining,
                digest: last.digest.clone(),
            }));
        }
    }
    if task
        .rejected_submissions
        .contains(&submission_fingerprint(operation_id))
    {
        // An older rejection evicted from the materialized record: the
        // decision stands, the budget is not re-spent, and the caller
        // resubmits corrected content under a new discriminator.
        return Some(Err(AgentTaskError::SubmissionRefused {
            code: "submission-already-rejected",
            message: "this submission was already rejected; a corrected resubmission \
                      carries a new deduplication key"
                .to_string(),
        }));
    }
    None
}

/// Applies one authenticated human-result submission
/// ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
///
/// The ladder answers every durable echo *before* any guard, the terminal
/// one included — see [`probe_human_submission_echo`] — and every refusal is
/// non-committing: a rejected transition never reaches the store, so a
/// corrected retry under the same operation id is still accepted.
fn submit_human_result(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    submission: &AgentHumanResultSubmission,
    now: AgentTimestampMillis,
) -> AgentTaskResult<(AgentTaskOutcomeExtras, Vec<AgentExchangeEnvelope>)> {
    if submission.principal.is_empty() {
        return Err(AgentTaskError::SubmissionRefused {
            code: "submission-principal-missing",
            message: "a human-result submission requires an authenticated principal".to_string(),
        });
    }
    if submission.principal.len() > AGENT_IDENTITY_MAX_LENGTH {
        return Err(AgentTaskError::SubmissionRefused {
            code: "submission-principal-too-long",
            message: format!(
                "the submission's principal is {} bytes, and the task persists at most \
                 {AGENT_IDENTITY_MAX_LENGTH}",
                submission.principal.len()
            ),
        });
    }
    if submission.causation_id.as_str().len() > AGENT_IDENTITY_MAX_LENGTH {
        // The same rationale as the run proposal's causation guard: a
        // rejection persists the id, and the growth reserve is sized against
        // bounded fields only.
        return Err(AgentTaskError::SubmissionRefused {
            code: "submission-causation-too-long",
            message: format!(
                "the submission's causation id is {} bytes, and the task persists at most \
                 {AGENT_IDENTITY_MAX_LENGTH}",
                submission.causation_id.as_str().len()
            ),
        });
    }

    // The durable echoes, before every guard including the terminal one (the
    // handoff-provenance ordering): a past-window replay of a decided
    // submission converges on its recorded decision instead of refusing.
    if let Some(echo) = probe_human_submission_echo(state, operation_id) {
        return echo.map(|decision| (AgentTaskOutcomeExtras::submission(decision), Vec::new()));
    }

    let Some(task) = state.task.as_ref() else {
        return Err(AgentTaskError::NotCreated {
            scope: state.scope.clone(),
        });
    };
    if task.definition.is_agent_owned() {
        return Err(AgentTaskError::SubmissionRefused {
            code: "task-not-human-owned",
            message: "the task is agent-owned; its result arrives from its assigned run"
                .to_string(),
        });
    }
    if task.status.is_terminal() {
        return Err(AgentTaskError::Terminal {
            status: task.status,
        });
    }
    if !task.dependencies_satisfied() {
        // Status-independent, exactly as `awaits_assignment` re-tests it on
        // the agent-owned path. The status is a projection of the graph, and
        // a projection is the wrong thing to gate determinism on: any path
        // that leaves a demoted status behind — a record persisted before a
        // late declaration demoted it, a future transition that forgets to —
        // would otherwise let a human complete a task whose declared inputs
        // have not resolved
        // ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
        return Err(AgentTaskError::SubmissionRefused {
            code: "task-dependencies-unresolved",
            message: "the task's declared dependencies have not all resolved".to_string(),
        });
    }
    if !matches!(task.status, AgentTaskStatus::WaitingForInput) {
        return Err(AgentTaskError::SubmissionRefused {
            code: "task-not-awaiting-input",
            message: format!("the task is {}, not waiting for input", task.status),
        });
    }
    if task.cancellation.is_some() {
        return Err(AgentTaskError::SubmissionRefused {
            code: AGENT_TASK_REFUSAL_CANCEL_REQUESTED,
            message: "the task's cancellation is propagating; no submission can be validated"
                .to_string(),
        });
    }

    let digest = submission.content.digest();
    let status_before = task.status;
    let principal = submission.principal.clone();
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::ResultProposed,
            operation_id.clone(),
            status_before,
            now,
        )
        .with_digest(digest.clone())
        .with_principal(principal.clone())
    });

    let task = state.task.as_ref().expect("the task exists on this path");
    match task
        .definition
        .validate_result(&AgentResultClaim::from_submission(submission))
    {
        Ok(()) => {
            let accepted = AgentAcceptedResult {
                proposal_id: operation_id.clone(),
                run: None,
                principal: Some(submission.principal.clone()),
                definition_id: submission.definition_id.clone(),
                definition_version: submission.definition_version,
                result_schema: submission.result_schema.clone(),
                content: submission.content.clone(),
                digest: digest.clone(),
                evidence: submission.evidence.clone(),
                accepted_at: now,
            };
            match accept_result_core(state, &accepted, Some(&submission.principal), now) {
                ResultAcceptanceCore::Accepted => {
                    let remaining = state.task.as_ref().map_or(0, |task| {
                        task.definition
                            .limits
                            .max_result_rejections
                            .saturating_sub(task.rejection_count)
                    });
                    let decision = AgentTaskSubmissionDecision {
                        disposition: AgentTaskSubmissionDisposition::Accepted,
                        code: None,
                        feedback: String::new(),
                        remaining_attempts: remaining,
                        digest,
                    };
                    let owed = owed_child_reports(state, now, 0)?;
                    Ok((AgentTaskOutcomeExtras::submission(decision), owed))
                }
                ResultAcceptanceCore::Bounds(error) => Err(error),
                ResultAcceptanceCore::AlreadyTerminal => {
                    let status = state
                        .task
                        .as_ref()
                        .map_or(AgentTaskStatus::Completed, |task| task.status);
                    Err(AgentTaskError::Terminal { status })
                }
            }
        }
        Err(cause) => {
            let committed = reject_result_core(
                state,
                operation_id,
                &submission.causation_id,
                digest.clone(),
                &cause,
                Some(&submission.principal),
                now,
            );
            // The rejection's fingerprint enters the bounded echo ring, so a
            // replay that outlives both the operation log and the
            // materialized `last_rejection` still cannot re-spend the budget.
            let task = state.task.as_mut().expect("the task exists on this path");
            let fingerprint = submission_fingerprint(operation_id);
            if !task.rejected_submissions.contains(&fingerprint) {
                task.rejected_submissions.push(fingerprint);
                if task.rejected_submissions.len() > AGENT_TASK_REJECTED_SUBMISSION_ECHO_CAPACITY {
                    task.rejected_submissions.remove(0);
                }
            }
            let decision = AgentTaskSubmissionDecision {
                disposition: AgentTaskSubmissionDisposition::Rejected,
                code: Some(committed.rejection.cause.reason.clone()),
                feedback: bounded_detail(format!("{}: {}", cause.reason, cause.detail)),
                remaining_attempts: committed.remaining,
                digest,
            };
            let owed = owed_child_reports(state, now, 0)?;
            Ok((AgentTaskOutcomeExtras::submission(decision), owed))
        }
    }
}

/// The task's half of the three ledger exchanges
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// Each is idempotent on the task's own escrow record rather than on the
/// journal's bounded ring, which is what makes a replay that has outlived the
/// window still safe: the ledger answers from what it already holds
/// ([specification 18](../../../docs/plans/rakka-agent/spec.md) scenario 61).
fn apply_ledger_exchange(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let kind = envelope.kind();
    let outcome = match kind {
        AgentExchangeKind::BudgetSettlement => {
            match envelope
                .payload()
                .decode::<AgentBudgetSettlement>(AGENT_BUDGET_SETTLEMENT_PAYLOAD_TYPE)
            {
                Ok(settlement) => apply_settlement(state, &settlement),
                Err(error) => return refuse(state, error.code(), error.to_string()),
            }
        }
        AgentExchangeKind::BudgetReturn => {
            match envelope
                .payload()
                .decode::<AgentBudgetReturn>(AGENT_BUDGET_RETURN_PAYLOAD_TYPE)
            {
                Ok(release) => apply_return(state, &release),
                Err(error) => return refuse(state, error.code(), error.to_string()),
            }
        }
        AgentExchangeKind::BudgetAllocation => {
            match envelope
                .payload()
                .decode::<AgentBudgetTopUpRequest>(AGENT_BUDGET_TOP_UP_PAYLOAD_TYPE)
            {
                Ok(request) => apply_top_up(state, envelope.operation_id(), &request, now),
                Err(error) => return refuse(state, error.code(), error.to_string()),
            }
        }
        other => Err(AgentTaskError::InvalidDefinition {
            detail: format!("{other} is not a ledger exchange"),
        }),
    };

    match outcome {
        Ok(granted) => {
            state.updated_at = now;
            ledger_outcome(granted)
        }
        Err(error) => refuse(state, error.code(), error.to_string()),
    }
}

fn apply_settlement(
    state: &mut AgentTaskState,
    settlement: &AgentBudgetSettlement,
) -> AgentTaskResult<Option<AgentBudgetAllocation>> {
    let child = AgentEscrowChildId::for_run(settlement.run.run())?;
    let task = state.task_mut()?;
    task.escrow.settle_child(&child, &settlement.consumed)?;
    Ok(None)
}

fn apply_return(
    state: &mut AgentTaskState,
    release: &AgentBudgetReturn,
) -> AgentTaskResult<Option<AgentBudgetAllocation>> {
    let child = AgentEscrowChildId::for_run(release.run.run())?;
    let task = state.task_mut()?;
    // The ledger refuses a return the settlement has not preceded, so a lost or
    // reordered settlement can never release headroom that was already spent.
    task.escrow.return_child(&child)?;
    Ok(None)
}

fn apply_top_up(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    request: &AgentBudgetTopUpRequest,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentBudgetAllocation>> {
    let child = AgentEscrowChildId::for_run(request.run.run())?;
    let task = state.task_mut()?;
    // The grant is the parent-local decision of specification 9.7: what the run
    // asks for, narrowed to what this task can still afford under its own
    // ceilings, and to the run's cap. Nothing here reads another scope's ledger.
    let wanted = task.definition.run_allocation_request();
    let dimension = request.exhaustion.dimension;
    // Read before the grant debits it: whether the ledger itself had anything
    // left to give in the dimension the run ran out of.
    let held = task.escrow.available(dimension);
    // Read before the grant too: a sequence the escrow has already granted is
    // a re-delivery. The escrow answers the sequence it last granted with the
    // original grant, and refuses an older one before anything below runs.
    let replay = task
        .escrow
        .child(&child)
        .is_some_and(|escrow| request.sequence <= escrow.granted_through());
    let granted = task
        .escrow
        .top_up_child(&child, request.sequence, &wanted)?;
    // The run still receives the honest zero grant and stops with its original
    // exhaustion. What it stopped on decides what the task does about it.
    if dimension.is_conserved() && granted.get(dimension) == Some(0) {
        let capped = task
            .escrow
            .child(&child)
            .and_then(AgentChildEscrow::cap)
            .is_some_and(|cap| cap.get(dimension).is_some());
        // Whose figure that cap is, read while the escrow is still out
        // (issue #305).
        let bound_by = task
            .escrow
            .child(&child)
            .map_or(AgentRunCapBinder::Agent, |escrow| {
                escrow.cap_bound_by(dimension)
            });
        if replay {
            // What the original grant caused, the goal's exhaustion policy or
            // the cap-stop record below, committed in the same compare-and-set
            // as the grant, so a re-delivery owes nothing. The ledger may have
            // emptied or refilled since, and reading it again would misjudge
            // what that zero was: a resumed goal parked again, or an empty
            // ledger's stop recorded as the cap's.
        } else if task.agent_cap_stop == Some(request.generation) {
            // The request that stopped this generation at its cap, again. The
            // ledger may be empty by now, but the record says what the zero
            // was.
        } else if held != Some(0) && capped {
            // The ledger had more, so the run's cap gave it nothing: a
            // per-run limit, not the goal's budget (issue #257). The goal's
            // policy is not asked, and the task records the stop, so that
            // when it acts on the run's end it does not take the run for one
            // waiting for a person's top-up. It records whose cap it was
            // when that was not the agent's alone (issue #305), so a stop at
            // the agent's figure is the record it was before.
            task.agent_cap_stop = Some(request.generation);
            task.cap_stop_bound_by = (bound_by != AgentRunCapBinder::Agent).then_some(bound_by);
        } else {
            // Slice 4.1: the *goal* consults its exhaustion policy instead of
            // silently idling. The empty grant in the dimension the run ran
            // out of is the goal scope observing its own ceiling, and that
            // holds when the cap would have given nothing as well: the empty
            // ledger wins.
            apply_goal_exhaustion(state, operation_id, dimension, now)?;
        }
    }
    Ok(Some(granted))
}

fn ledger_outcome(granted: Option<AgentBudgetAllocation>) -> AgentExchangeResult {
    let outcome = AgentBudgetLedgerOutcome { granted };
    let payload = AgentExchangePayload::encode(AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE, &outcome)
        .unwrap_or_else(|_| AgentExchangePayload::empty(AGENT_BUDGET_LEDGER_OUTCOME_PAYLOAD_TYPE));
    AgentExchangeResult::accepted(payload)
}

/// Applies a parent run's [`AgentExchangeKind::DelegationCancel`] request
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)): the
/// receiving half of the parent → child propagation leg, and the recursion
/// point — the accepted request owes the child's own run-cancel onward in
/// the same compare-and-set, so the machinery re-enters unchanged at every
/// depth.
///
/// The sender must be the very parent run this task's delegation provenance
/// records, naming the very delegation that created it; anything else is a
/// forgery refused definitively. A terminal task, or one whose marker is
/// already set, answers idempotently: its own durable record is the fence
/// past the journal's bounded deduplication window.
fn apply_delegation_cancel(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeTransition {
    let request: AgentDelegationCancelRequest = match envelope
        .payload()
        .decode(AGENT_DELEGATION_CANCEL_PAYLOAD_TYPE)
    {
        Ok(request) => request,
        // Version skew, not the receiver answering: the parent's settle rule
        // leaves the exchange outstanding, and it converges after upgrade.
        Err(error) => {
            return AgentExchangeTransition::new(refuse(
                state,
                "delegation-cancel-undecodable",
                error.to_string(),
            ))
        }
    };
    let Some(task) = state.task.as_ref() else {
        return AgentExchangeTransition::new(refuse(
            state,
            "delegation-cancel-not-delegated",
            "the addressed task does not exist".to_string(),
        ));
    };
    let Some(provenance) = task.delegation.as_deref() else {
        return AgentExchangeTransition::new(refuse(
            state,
            "delegation-cancel-not-delegated",
            "the task carries no delegation provenance".to_string(),
        ));
    };
    if provenance.delegation != request.delegation {
        return AgentExchangeTransition::new(refuse(
            state,
            "delegation-cancel-forged",
            format!(
                "the task was created by delegation {}, not {}",
                provenance.delegation, request.delegation
            ),
        ));
    }
    let sender = match envelope.initiator() {
        AgentEntityAddress::Run(scope) => scope,
        other => {
            return AgentExchangeTransition::new(refuse(
                state,
                "delegation-cancel-forged",
                format!("a delegation-cancel cannot originate from {other}"),
            ))
        }
    };
    if *sender != provenance.parent_run {
        return AgentExchangeTransition::new(refuse(
            state,
            "delegation-cancel-forged",
            format!(
                "the task's delegating run is {}, not {}",
                provenance.parent_run.run(),
                sender.run()
            ),
        ));
    }
    let receipt = |state: &AgentTaskState| {
        let status = state.status().unwrap_or(AgentTaskStatus::Created);
        let receipt = AgentDelegationCancelReceipt {
            child_task: state.scope.task().clone(),
            status,
        };
        AgentExchangeResult::accepted(
            AgentExchangePayload::encode(AGENT_DELEGATION_CANCEL_RECEIPT_PAYLOAD_TYPE, &receipt)
                .unwrap_or_else(|_| {
                    AgentExchangePayload::empty(AGENT_DELEGATION_CANCEL_RECEIPT_PAYLOAD_TYPE)
                }),
        )
    };
    if task.status.is_terminal() || task.cancellation.is_some() {
        return AgentExchangeTransition::new(receipt(state));
    }
    let reason = AgentTaskTerminalReason::CancellationRequested {
        reason: bounded_detail(request.reason),
    };
    match request_task_cancellation(state, envelope.operation_id(), reason, now) {
        Ok(owed) => {
            let mut transition = AgentExchangeTransition::new(receipt(state));
            for envelope in owed {
                transition = transition.owing(envelope);
            }
            transition
        }
        // The guards above exclude every refusal `request_task_cancellation`
        // can make; a failure here is a construction bug answered as a
        // definitive refusal rather than a silent drop.
        Err(error) => AgentExchangeTransition::new(refuse(
            state,
            "delegation-cancel-forged",
            error.to_string(),
        )),
    }
}

/// Records one dependent's registration in the upstream task's bounded
/// registry ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
///
/// The sender fence is the envelope's initiator matched against the claimed
/// dependent; the receiver's own registry entry is the durable echo past the
/// journal's bounded window. An already-terminal upstream accepts without
/// recording — the receipt carries the outcome directly, so a late
/// registration never waits for a notification the upstream will not owe.
fn apply_dependency_registration(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeTransition {
    let registration: AgentDependencyRegistration = match envelope
        .payload()
        .decode(AGENT_DEPENDENCY_REGISTRATION_PAYLOAD_TYPE)
    {
        Ok(registration) => registration,
        Err(error) => {
            // Non-settling, so a newer binary's payload converges after a
            // rolling upgrade instead of being refused for good.
            return AgentExchangeTransition::new(refuse(
                state,
                "dependency-registration-undecodable",
                error.to_string(),
            ));
        }
    };
    let sender = match envelope.initiator() {
        AgentEntityAddress::Task(scope) => scope,
        other => {
            return AgentExchangeTransition::new(refuse(
                state,
                "dependency-registration-forged",
                format!("a dependency registration cannot originate from {other}"),
            ))
        }
    };
    if *sender != registration.dependent
        || sender.tenant() != state.scope.tenant()
        || sender.task() == state.scope.task()
    {
        return AgentExchangeTransition::new(refuse(
            state,
            "dependency-registration-forged",
            format!(
                "the registration claims dependent {}, sent by {}",
                registration.dependent.task(),
                sender.task()
            ),
        ));
    }
    if registration.upstream != *state.scope.task() {
        return AgentExchangeTransition::new(refuse(
            state,
            "dependency-registration-forged",
            format!(
                "the registration names upstream {}, but this task is {}",
                registration.upstream,
                state.scope.task()
            ),
        ));
    }
    let Some(task) = state.task.as_ref() else {
        // Retryable by classification, and unmemoized because of it: the host
        // does not record an unsettleable refusal in the applied log, so the
        // next re-drive re-runs this arm rather than replaying the answer, and
        // a racing create converges. A never-created upstream leaves the
        // dependent durably `Blocked` — the documented stuck-dependency
        // posture.
        return AgentExchangeTransition::new(refuse(
            state,
            "task-not-created",
            "the upstream task does not exist yet".to_string(),
        ));
    };
    let receipt = |state: &AgentTaskState| {
        let (outcome, terminal_reason, result_digest) =
            state.task().map_or((None, None, None), |task| {
                (
                    AgentTaskDependencyOutcome::from_terminal_status(task.status),
                    task.terminal_reason
                        .as_ref()
                        .map(|reason| reason.code().to_string()),
                    task.accepted_result
                        .as_ref()
                        .map(|accepted| accepted.digest.clone()),
                )
            });
        let receipt = AgentDependencyRegistrationReceipt {
            upstream: state.scope.clone(),
            outcome,
            terminal_reason,
            result_digest,
        };
        AgentExchangeResult::accepted(
            AgentExchangePayload::encode(
                AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE,
                &receipt,
            )
            .unwrap_or_else(|_| {
                AgentExchangePayload::empty(AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE)
            }),
        )
    };
    if task.dependents.contains_key(sender.task()) {
        // The durable echo past the journal window: a replay finds the entry
        // recorded and accepts idempotently — carrying the outcome when the
        // task has since terminalized, which the dependent applies exactly
        // as it would the notification.
        return AgentExchangeTransition::new(receipt(state));
    }
    if task.status.is_terminal() {
        // A moot registration grows nothing: the receipt carries the outcome
        // directly, and no registry entry — hence no owed notification —
        // exists for it.
        return AgentExchangeTransition::new(receipt(state));
    }
    if task.dependents.len() >= AGENT_TASK_MAX_DEPENDENTS {
        return AgentExchangeTransition::new(refuse(
            state,
            "task-dependents-exhausted",
            format!("the task already registers {AGENT_TASK_MAX_DEPENDENTS} dependents"),
        ));
    }
    let dependent = sender.task().clone();
    let record = AgentTaskDependentRecord {
        dependent: dependent.clone(),
        registered_by: envelope.operation_id().clone(),
        registered_at: now,
        outcome_settled: false,
    };
    let bounded = {
        let task = state.task.as_mut().expect("the task exists on this path");
        task.dependents.insert(dependent.clone(), record);
        // A registration grows the admitted record, so it keeps the same
        // growth headroom a late dependency declaration does.
        task.check_bounds(AGENT_TASK_STATE_GROWTH_RESERVE_BYTES)
    };
    if let Err(error) = bounded {
        state
            .task
            .as_mut()
            .expect("the task exists on this path")
            .dependents
            .remove(&dependent);
        return AgentExchangeTransition::new(refuse(state, error.code(), error.to_string()));
    }
    let status = state
        .task
        .as_ref()
        .map_or(AgentTaskStatus::Created, |task| task.status);
    let operation_id = envelope.operation_id().clone();
    // `state.updated_at` is deliberately *not* advanced, for the same
    // load-bearing reason the conversation-terminal record below leaves it
    // alone: recording what a *peer* did is not a transition of this task —
    // its status, assignment, result, and goal are exactly where they were —
    // and that clock is the sole input to the board-governed unclaimed
    // horizon (`task_unclaimed_expired`). Advancing it here would let each
    // of up to [`AGENT_TASK_MAX_DEPENDENTS`] registrations re-arm the
    // horizon, so a never-claimed task and its delegated escrow could be
    // parked far past the bound by exactly the peers with an interest in
    // keeping it alive. The registry entry still changes and still
    // persists; it simply does not claim to be a transition.
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::DependentRegistered,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(dependent.to_string())
    });
    AgentExchangeTransition::new(receipt(state))
}

/// Applies an upstream's terminal outcome to this dependent's forward edge
/// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)), through
/// the same core the `RecordDependencyOutcome` relay command uses — which is
/// what guarantees a failing edge takes the cancellation *request* path over
/// a live run, never a direct terminalization.
fn apply_dependency_outcome(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeTransition {
    let notice: AgentDependencyOutcomeNotice = match envelope
        .payload()
        .decode(AGENT_DEPENDENCY_OUTCOME_PAYLOAD_TYPE)
    {
        Ok(notice) => notice,
        Err(error) => {
            // Non-settling: the rolling-upgrade posture.
            return AgentExchangeTransition::new(refuse(
                state,
                "dependency-outcome-undecodable",
                error.to_string(),
            ));
        }
    };
    let sender = match envelope.initiator() {
        AgentEntityAddress::Task(scope) => scope,
        other => {
            return AgentExchangeTransition::new(refuse(
                state,
                "dependency-outcome-forged",
                format!("a dependency outcome cannot originate from {other}"),
            ))
        }
    };
    if *sender != notice.upstream || sender.tenant() != state.scope.tenant() {
        return AgentExchangeTransition::new(refuse(
            state,
            "dependency-outcome-forged",
            format!(
                "the notice claims upstream {}, sent by {}",
                notice.upstream.task(),
                sender.task()
            ),
        ));
    }
    let receipt = |state: &AgentTaskState| {
        let status = state.status().unwrap_or(AgentTaskStatus::Created);
        let receipt = AgentDependencyOutcomeReceipt {
            dependent: state.scope.clone(),
            status,
        };
        AgentExchangeResult::accepted(
            AgentExchangePayload::encode(AGENT_DEPENDENCY_OUTCOME_RECEIPT_PAYLOAD_TYPE, &receipt)
                .unwrap_or_else(|_| {
                    AgentExchangePayload::empty(AGENT_DEPENDENCY_OUTCOME_RECEIPT_PAYLOAD_TYPE)
                }),
        )
    };
    let Some(task) = state.task.as_ref() else {
        // Definitive for this kind: a dependent that registered exists, so
        // absence is misroute-shaped and re-driving cannot repair it.
        return AgentExchangeTransition::new(refuse(
            state,
            "task-not-created",
            "the addressed dependent does not exist".to_string(),
        ));
    };
    // The forward edge is the durable record the sender is fenced against
    // *and* the echo past the journal window.
    let Some(edge) = task.dependencies.get(sender.task()) else {
        return AgentExchangeTransition::new(refuse(
            state,
            "task-unknown-dependency",
            format!("the task declares no dependency on {}", sender.task()),
        ));
    };
    match edge.outcome {
        Some(existing) if existing == notice.outcome => {
            return AgentExchangeTransition::new(receipt(state));
        }
        Some(_) => {
            return AgentExchangeTransition::new(refuse(
                state,
                "task-dependency-conflict",
                "the dependency already resolved with a different outcome; a conflict, not a \
                 correction"
                    .to_string(),
            ));
        }
        None => {}
    }
    if task.status.is_terminal() {
        // The dependent settled first — nothing left for the outcome to
        // move; the upstream just needs its settlement.
        return AgentExchangeTransition::new(receipt(state));
    }
    match record_dependency_outcome(
        state,
        envelope.operation_id(),
        sender.task(),
        notice.outcome,
        now,
    ) {
        Ok(mut owed) => {
            // The terminalization a cancelling edge may have finalized owes
            // its own child reports in this same compare-and-set — the
            // transitive-chain recursion point.
            match owed_child_reports(state, now, owed.len()) {
                Ok(reports) => owed.extend(reports),
                Err(error) => {
                    debug_assert!(false, "child-report construction failed: {error}");
                }
            }
            let mut transition = AgentExchangeTransition::new(receipt(state));
            for envelope in owed {
                transition = transition.owing(envelope);
            }
            transition
        }
        Err(error) => AgentExchangeTransition::new(refuse(state, error.code(), error.to_string())),
    }
}

/// Applies a conversation's terminal notice to its governing task
/// ([specification 8.11](../../../docs/plans/rakka-agent/spec.md)): records
/// the bounded conversation provenance cell, which is what makes the
/// terminated conversation observable from the task.
///
/// The cell is observational provenance, never new work, so — deliberately
/// unlike a dependency outcome — an already-terminal task still records it:
/// the common race is the conversation's completion landing beside the
/// task's own result acceptance, and skipping the record there would lose
/// exactly the observability this exchange exists to provide.
fn apply_conversation_terminal(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeTransition {
    let notice: crate::coordination::AgentConversationTerminalNotice = match envelope
        .payload()
        .decode(crate::coordination::AGENT_CONVERSATION_TERMINAL_NOTICE_PAYLOAD_TYPE)
    {
        Ok(notice) => notice,
        Err(error) => {
            // Non-settling, so a newer binary's payload converges after a
            // rolling upgrade instead of being refused for good.
            return AgentExchangeTransition::new(refuse(
                state,
                "conversation-terminal-notice-undecodable",
                error.to_string(),
            ));
        }
    };
    let sender = match envelope.initiator() {
        AgentEntityAddress::Conversation(scope) => scope,
        other => {
            return AgentExchangeTransition::new(refuse(
                state,
                "conversation-terminal-notice-forged",
                format!("a conversation terminal notice cannot originate from {other}"),
            ))
        }
    };
    if *sender != notice.conversation || sender.tenant() != state.scope.tenant() {
        return AgentExchangeTransition::new(refuse(
            state,
            "conversation-terminal-notice-forged",
            format!(
                "the notice claims conversation {}, sent by {}",
                notice.conversation.conversation(),
                sender.conversation()
            ),
        ));
    }
    if notice.task != *state.scope.task() {
        return AgentExchangeTransition::new(refuse(
            state,
            "conversation-terminal-notice-forged",
            format!(
                "the notice names governing task {}, but this task is {}",
                notice.task,
                state.scope.task()
            ),
        ));
    }
    let Some(task) = state.task.as_ref() else {
        // Retryable by classification, and unmemoized because of it — the
        // dependency-registration posture: a notice racing its task's
        // creation converges on a later re-drive instead of memoizing the
        // miss.
        return AgentExchangeTransition::new(refuse(
            state,
            "task-not-created",
            "the governing task does not exist yet".to_string(),
        ));
    };
    let receipt = || {
        AgentExchangeResult::accepted(AgentExchangePayload::empty(
            AGENT_CONVERSATION_TERMINAL_RECEIPT_PAYLOAD_TYPE,
        ))
    };
    let conversation = notice.conversation.conversation().clone();
    if task
        .conversation
        .as_deref()
        .is_some_and(|cell| cell.conversation == conversation)
    {
        // The durable echo past the journal window: a replay about the same
        // conversation finds the cell recorded and accepts idempotently. A
        // conversation terminalizes at most once, so a same-id notice never
        // carries a different resolution.
        return AgentExchangeTransition::new(receipt());
    }
    // A *different* conversation only takes the cell by being newer than the
    // one already in it. The cell is latest-only, and `ended_at` — stamped by
    // the conversation's owner when its terminal flip committed — is the only
    // ordering the task has, so making it strictly monotonic is what makes
    // "latest" mean latest rather than last-delivered.
    //
    // Without this, an older conversation's notice re-driven after its
    // operation rolled out of the bounded applied ring — its reply lost, and
    // 64 exchanges later on a task with dependents and board traffic — would
    // overwrite a newer conversation's cell and re-increment the lifetime
    // counter. `get_task` would then echo the older conversation's status,
    // reason, rounds, and turns, and `agent_metadata_from_snapshot` would
    // heal the projection to that wrong value on every read.
    //
    // The counter rides the same guard because it counts notices *recorded*,
    // and a notice this arm declines to record is not one. What that costs is
    // narrow and observational: a genuinely out-of-order first delivery of an
    // older conversation is accepted without being materialized, so it is
    // absent from the cell it could never have won and from the count. It
    // stays observable through its own conversation entity and the
    // coordination replay surface. Ties keep the cell they found, so a
    // re-drive can never disturb a settled one.
    if task
        .conversation
        .as_deref()
        .is_some_and(|cell| notice.ended_at.as_millis() <= cell.ended_at.as_millis())
    {
        return AgentExchangeTransition::new(receipt());
    }
    // A pre-terminal record keeps the growth headroom the task's own
    // lifecycle still needs — the cell must never eat the room reserved for
    // the assignment, result, and terminal reason. Once the task is
    // terminal that growth already happened, so the record only needs to
    // fit the bound itself.
    //
    // That asymmetry is what makes a bounds refusal here *transient*, and
    // `conversation_terminal_notice_refusal_settles` depends on it: the
    // refusal is neither settled at the conversation nor memoized here, so
    // the notice waits out the window this task is about to close.
    let reserve = if task.status.is_terminal() {
        0
    } else {
        AGENT_TASK_STATE_GROWTH_RESERVE_BYTES
    };
    let recorded = AgentTaskConversation {
        conversation: conversation.clone(),
        status: notice.status,
        terminal_reason: notice.terminal_reason,
        rounds_completed: notice.rounds_completed,
        turns: notice.turns_recorded,
        ended_at: notice.ended_at,
        recorded_at: now,
    };
    let bounded = {
        let task = state.task.as_mut().expect("the task exists on this path");
        let previous_cell = task.conversation.replace(Box::new(recorded));
        let previous_count = task.conversations;
        task.conversations = previous_count.saturating_add(1);
        task.check_bounds(reserve).map_err(|error| {
            // Validate-then-mutate must be literal: the accept path persists
            // state even under a refusal, and the conversation treats this
            // refusal as proof nothing was recorded.
            //
            // `check_bounds` has two exits and they classify opposite ways,
            // so the code is forwarded as the shared classifier's input
            // rather than as a single "too big" answer. The size bound is
            // transient (the reserve above relaxes when the task
            // terminalizes); the dependency ceiling is not, because the map
            // only grows and this arm never touches it — an unclassified
            // forever-refusal would re-run this write on every settle pass
            // for the life of both entities.
            (error, previous_cell, previous_count)
        })
    };
    if let Err((error, previous_cell, previous_count)) = bounded {
        let task = state.task.as_mut().expect("the task exists on this path");
        task.conversation = previous_cell;
        task.conversations = previous_count;
        return AgentExchangeTransition::new(refuse(state, error.code(), error.to_string()));
    }
    let status = state
        .task
        .as_ref()
        .map_or(AgentTaskStatus::Created, |task| task.status);
    let reason = notice.terminal_reason.code();
    let operation_id = envelope.operation_id().clone();
    // `state.updated_at` is deliberately *not* advanced. It means the time of
    // the last accepted transition, and recording what some other entity did
    // is not one — the task's status, assignment, result, and goal are all
    // exactly where they were. The distinction is load-bearing rather than
    // pedantic, because that clock is the sole input to the board-governed
    // unclaimed horizon (`task_unclaimed_expired`), which re-arms from the
    // task's last transition so a refused claim's reopened window starts
    // fresh. Advancing it here would let a conversation postpone an unrelated
    // task's expiry — and since a task keeps no registry of the conversations
    // it governs, it cannot tell one that legitimately names it from a series
    // minted to keep it alive, so a never-claimed task and its delegated
    // escrow could be parked indefinitely by exactly the wait this horizon
    // exists to bound. The record still changes and still persists; it simply
    // does not claim to be a transition. Any later echo about another entity
    // must do the same.
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::ConversationTerminalRecorded,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(format!("{conversation} {reason}"))
    });
    AgentExchangeTransition::new(receipt())
}

/// Settles the upstream's answer to a dependency registration at the
/// dependent: the edge's marker flips, and the answer resolves the edge when
/// it decides it — a receipt carrying an already-terminal upstream's outcome,
/// or a definitive refusal, which means no notification can ever arrive. Both
/// resolve through the same core the notification would.
///
/// An accepted receipt is decoded *before* the marker flips: the marker
/// quiesces both re-derivation sites, so settling first and reading second
/// would drop an undecodable receipt's carried outcome — the only answer a
/// moot registration ever gets — with nothing left to arrive. `check_settle`
/// already keeps such a reply outstanding, so the early return here is the
/// same decision enforced where the settle actually reads.
fn settle_dependency_registration_exchange(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    result: &AgentExchangeResult,
    now: AgentTimestampMillis,
) -> Vec<AgentExchangeEnvelope> {
    let upstream = match envelope.target() {
        AgentEntityAddress::Task(scope) => scope.task().clone(),
        _ => return Vec::new(),
    };
    let expected =
        dependency_registration_operation_id(state.scope.tenant(), &upstream, state.scope.task())
            .ok();
    if expected.as_ref() != Some(envelope.operation_id()) {
        return Vec::new();
    }
    {
        let Ok(task) = state.task_mut() else {
            return Vec::new();
        };
        let Some(edge) = task.dependencies.get_mut(&upstream) else {
            return Vec::new();
        };
        if edge.registration_settled {
            return Vec::new();
        }
    }
    let settle_marker = |state: &mut AgentTaskState| {
        if let Ok(task) = state.task_mut() {
            if let Some(edge) = task.dependencies.get_mut(&upstream) {
                edge.registration_settled = true;
            }
        }
        state.updated_at = now;
    };
    if result.is_accepted() {
        let receipt: Result<AgentDependencyRegistrationReceipt, _> = result
            .payload()
            .decode(AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE);
        let Ok(receipt) = receipt else {
            // Unreadable: the exchange stays unsettled — and the marker
            // unset — so the re-drive fetches a fresh receipt once a binary
            // that can read it is asking.
            return Vec::new();
        };
        settle_marker(state);
        if let Some(outcome) = receipt.outcome {
            return apply_registration_outcome(state, &upstream, outcome, now);
        }
        return Vec::new();
    }
    settle_marker(state);
    // A refusal `check_settle` classified definitive, which only a forged
    // registration is: no re-drive will ever be answered, so the notification
    // the forward edge waits on can never be sent. The refusal is recorded,
    // and then the edge resolves *failed* — through the same core an upstream
    // failure takes, so the policy the edge declared decides what that means:
    // cancellation under the default, evidence under `ContinueWithEvidence`.
    // Leaving the edge unresolved instead would hold the dependent `Blocked`
    // forever with no terminal status, no policy applied, and no signal beyond
    // the history row below.
    let code = result
        .status()
        .rejection_code()
        .unwrap_or("dependency-registration-refused")
        .to_string();
    let status = state.status().unwrap_or(AgentTaskStatus::Created);
    let operation_id = envelope.operation_id().clone();
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::DependentRegistrationRefused,
            operation_id.clone(),
            status,
            now,
        )
        .with_detail(code.clone())
    });
    apply_registration_outcome(state, &upstream, AgentTaskDependencyOutcome::Failed, now)
}

/// Resolves one forward edge from what its registration exchange returned —
/// an already-terminal upstream's carried outcome, or the failure a
/// definitively refused registration implies — and returns whatever the
/// resolution now owes.
///
/// It runs the relay command's own core, so a registration-derived resolution
/// and an application-relayed one are the same transition: the same conflict
/// fence, the same cancellation *request* over a live run, the same history
/// row, and the same durable counters the outcome metric is measured from.
fn apply_registration_outcome(
    state: &mut AgentTaskState,
    upstream: &AgentTaskId,
    outcome: AgentTaskDependencyOutcome,
    now: AgentTimestampMillis,
) -> Vec<AgentExchangeEnvelope> {
    let Ok(operation_id) =
        dependency_outcome_operation_id(state.scope.tenant(), upstream, state.scope.task())
    else {
        return Vec::new();
    };
    match record_dependency_outcome(state, &operation_id, upstream, outcome, now) {
        Ok(mut owed) => {
            match owed_child_reports(state, now, owed.len()) {
                Ok(reports) => owed.extend(reports),
                Err(error) => {
                    debug_assert!(false, "child-report construction failed: {error}");
                }
            }
            owed
        }
        // The dependent turned terminal meanwhile, or the relay resolved the
        // edge first — either way nothing is owed here, and the record that
        // already stands is the one that counts.
        Err(_) => Vec::new(),
    }
}

/// Settles the dependent's answer to an outcome notification at the
/// upstream: the registry entry's marker flips — the durable once-guard that
/// quiesces the owed derivation past the journal's bounded window.
fn settle_dependency_outcome_exchange(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) {
    let dependent = match envelope.target() {
        AgentEntityAddress::Task(scope) => scope.task().clone(),
        _ => return,
    };
    let expected =
        dependency_outcome_operation_id(state.scope.tenant(), state.scope.task(), &dependent).ok();
    if expected.as_ref() != Some(envelope.operation_id()) {
        return;
    }
    let mut settled = false;
    if let Ok(task) = state.task_mut() {
        if let Some(record) = task.dependents.get_mut(&dependent) {
            if !record.outcome_settled {
                record.outcome_settled = true;
                settled = true;
            }
        }
    }
    if settled {
        state.updated_at = now;
    }
}

/// Refuses an exchange without making a validation decision.
fn refuse(state: &AgentTaskState, code: &str, message: String) -> AgentExchangeResult {
    let status = state.status().unwrap_or(AgentTaskStatus::Created);
    let payload = decision_payload(&AgentTaskDecision::Refused {
        code: code.to_string(),
        status,
    });
    AgentExchangeResult::rejected(code, message, payload)
}

fn decision(decision: AgentTaskDecision) -> AgentExchangeResult {
    AgentExchangeResult::accepted(decision_payload(&decision))
}

fn decision_payload(decision: &AgentTaskDecision) -> AgentExchangePayload {
    AgentExchangePayload::encode(AGENT_TASK_DECISION_PAYLOAD_TYPE, decision)
        .unwrap_or_else(|_| AgentExchangePayload::empty(AGENT_TASK_DECISION_PAYLOAD_TYPE))
}

/// The domain half of the typed-task entity.
///
/// It supplies bounded, pure transitions and nothing else; the choreography
/// substrate owns durability, deduplication, re-drive, and routing.
#[derive(Debug, Clone, Copy, Default)]
pub struct AgentTaskParticipant;

impl AgentExchangeParticipant for AgentTaskParticipant {
    type State = AgentTaskState;

    fn initialize(&self, address: &AgentEntityAddress, now: AgentTimestampMillis) -> Self::State {
        let scope = match address {
            AgentEntityAddress::Task(scope) => scope.clone(),
            // The host builds a participant for the address it serves, and the
            // entity refuses an id that does not parse into a task scope, so this
            // is unreachable in practice. Panicking would take down a shard owner
            // over a routing bug; an uncreated task under an address that can
            // never receive a creation is inert instead.
            other => AgentTaskScope::new(other.tenant().clone(), unroutable_task_id())
                .expect("the unroutable task scope is well formed"),
        };
        AgentTaskState::uncreated(scope, now)
    }

    fn apply(
        &self,
        state: &mut Self::State,
        envelope: &AgentExchangeEnvelope,
        now: AgentTimestampMillis,
    ) -> AgentExchangeTransition {
        let result = match envelope.kind() {
            AgentExchangeKind::Creation => {
                let result = apply_creation_exchange(state, envelope, now);
                // The created task's forward edges register with their
                // upstreams in this same compare-and-set, exactly as the
                // command-path creation owes them.
                let mut transition = AgentExchangeTransition::new(result);
                match owed_dependency_registrations(state, now) {
                    Ok(owed) => {
                        for envelope in owed {
                            transition = transition.owing(envelope);
                        }
                    }
                    Err(error) => {
                        debug_assert!(false, "registration construction failed: {error}");
                    }
                }
                return transition;
            }
            AgentExchangeKind::ResultProposal => {
                let result = apply_result_proposal(state, envelope, now);
                // The decision may have terminalized the task — an accepted
                // result, or an exhausting rejection — and the reports the
                // terminal owes commit in this same compare-and-set. The
                // dependents' outcome notifications wait for no escrow;
                // the epoch and delegation reports self-gate on ledger
                // closure, so a surviving rejection owes nothing.
                let mut transition = AgentExchangeTransition::new(result);
                match owed_child_reports(state, now, 0) {
                    Ok(owed) => {
                        for envelope in owed {
                            transition = transition.owing(envelope);
                        }
                    }
                    Err(error) => {
                        debug_assert!(false, "child-report construction failed: {error}");
                    }
                }
                return transition;
            }
            AgentExchangeKind::BudgetAllocation
            | AgentExchangeKind::BudgetSettlement
            | AgentExchangeKind::BudgetReturn => {
                let result = apply_ledger_exchange(state, envelope, now);
                // A ledger exchange may have closed a terminal child's own
                // ledger: the run's settlement and return both applied, so
                // the reports this child owes upward — the epoch result to
                // its controller, the delegation result to its parent run —
                // are now accurate, and owed in this same compare-and-set.
                // The same closure is the gate a requested cancellation
                // finalizes behind ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)),
                // so the finalization commits here too; its own child
                // reports deduplicate against the consult below.
                let mut transition = AgentExchangeTransition::new(result);
                let mut reserved = 0;
                match finalize_task_cancellation(state, envelope.operation_id(), now) {
                    Ok(owed) => {
                        reserved = owed.len();
                        for envelope in owed {
                            transition = transition.owing(envelope);
                        }
                    }
                    Err(error) => {
                        debug_assert!(false, "cancellation finalization failed: {error}");
                    }
                }
                match owed_child_reports(state, now, reserved) {
                    Ok(owed) => {
                        for envelope in owed {
                            transition = transition.owing(envelope);
                        }
                    }
                    Err(error) => {
                        // Owing cannot fail for records this binary wrote; a
                        // failure is a bug. The settlement itself is applied
                        // and must commit — refusing it would record a
                        // durable refusal the run could never settle — so
                        // the owe is skipped loudly instead. The strict
                        // propagation on the cancellation paths catches
                        // systematic construction bugs in tests.
                        debug_assert!(false, "child-report construction failed: {error}");
                    }
                }
                return transition;
            }
            AgentExchangeKind::EpochResult => return apply_epoch_result(state, envelope, now),
            AgentExchangeKind::GoalEvaluation => {
                return apply_goal_evaluation(state, envelope, now)
            }
            AgentExchangeKind::DelegationCancel => {
                return apply_delegation_cancel(state, envelope, now)
            }
            AgentExchangeKind::DependencyRegistration => {
                return apply_dependency_registration(state, envelope, now)
            }
            AgentExchangeKind::DependencyOutcome => {
                return apply_dependency_outcome(state, envelope, now)
            }
            AgentExchangeKind::ConversationTerminalNotice => {
                return apply_conversation_terminal(state, envelope, now)
            }
            AgentExchangeKind::TeamClaim => apply_team_claim(state, envelope, now),
            kind => refuse(
                state,
                "unsupported-exchange",
                format!("a task entity does not receive a {kind} exchange"),
            ),
        };
        AgentExchangeTransition::new(result)
    }

    fn check_settle(
        &self,
        envelope: &AgentExchangeEnvelope,
        result: &AgentExchangeResult,
    ) -> Result<(), crate::choreography::AgentChoreographyError> {
        match envelope.kind() {
            AgentExchangeKind::DelegationResult if !result.is_accepted() => {
                // The initiator half of the shared classifier: a refused
                // delegation result settles only under the parent's
                // definitive answers — the delegation is unknown, forged, not
                // owned, or the run never existed — undeliverable however
                // often it is re-driven. Every other refusal is the
                // receiver's inability — a `delegation-result-early` receipt
                // race, an `unsupported-exchange` from an owner that predates
                // the kind, a payload it could not decode — and the exchange
                // stays outstanding for re-drive, which the run's receiver
                // half of the same classifier keeps answerable by declining
                // to memoize that class.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::delegation_result_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::DelegationResult,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::RunCancel if !result.is_accepted() => {
                // The initiator half of the shared classifier: a refused
                // run-cancel settles only under the run's definitive answers
                // — the sender was not its task, the run never received the
                // generation, or the generation is not the one it serves.
                // Every other refusal leaves the exchange outstanding for
                // re-drive (the rolling-upgrade rule), and the run's receiver
                // half keeps that class unmemoized so the re-drive actually
                // re-runs the arm.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::run_cancel_refusal_settles(code) => Ok(()),
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::RunCancel,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::DelegationCancel if !result.is_accepted() => {
                // The receiver half of the shared classifier: the task is
                // this exchange's receiver, and the host memoizes only the
                // refusals classified definitive here. This arm's own
                // version-skew refusal, `delegation-cancel-undecodable`,
                // therefore re-runs on the next drive instead of answering
                // every re-drive from the journal — which would quiesce the
                // parent's subtree cancellation against a child that never
                // learned it was cancelled.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::delegation_cancel_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::DelegationCancel,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            kind @ (AgentExchangeKind::BudgetSettlement | AgentExchangeKind::BudgetReturn)
                if !result.is_accepted() =>
            {
                // The receiver half of the shared classifier: the task is
                // this exchange's receiver, and the host memoizes only the
                // ledger's own replay answer. Every other refusal this arm
                // mints is an inability — a payload it could not decode, a
                // record too full to record the settlement right now — and
                // memoizing one would answer every re-drive from the journal
                // while the child run's escrow leaked, unsettleable at the
                // run because its initiator half keeps exactly this class
                // outstanding.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::escrow_settlement_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::HandoffResult if !result.is_accepted() => {
                // The initiator half of the shared classifier: a refused
                // handoff result settles only under the source run's
                // definitive answers — it holds no such handoff, or the
                // notice was forged — undeliverable however often it is
                // re-driven. Every other refusal — an `unsupported-exchange`
                // from an owner that predates the kind, a payload it could
                // not decode — leaves the exchange outstanding for re-drive
                // until an owner that can answer it does (the
                // rolling-upgrade rule), and the run's receiver half of the
                // same classifier keeps that class unmemoized so the
                // re-drive actually re-runs the arm.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::handoff_result_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::HandoffResult,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::TeamClaim if !result.is_accepted() => {
                // The receiver half of the shared classifier: the task is
                // this exchange's receiver, and the host memoizes only the
                // refusals classified definitive here. A claim command this
                // binary cannot decode therefore re-runs on the next drive
                // instead of answering every re-drive from the journal for
                // the whole applied window — which would leave the board's
                // decision unarbitrated forever while the entry waits on an
                // answer that can no longer change.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::team_claim_refusal_settles(code) => Ok(()),
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::TeamClaim,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::TeamClaimResult if !result.is_accepted() => {
                // The initiator half of the shared classifier: a refused
                // claim result settles only under the team's definitive
                // answers — no team exists, the board holds no such entry,
                // or the notice was forged — undeliverable however often it
                // is re-driven. Every other refusal leaves the exchange
                // outstanding for re-drive (the rolling-upgrade rule), and
                // the team's receiver half keeps that class unmemoized so
                // the re-drive actually re-runs the arm.
                match result.status().rejection_code() {
                    Some(code) if crate::coordination::team_claim_result_refusal_settles(code) => {
                        Ok(())
                    }
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::TeamClaimResult,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::DependencyRegistration if result.is_accepted() => {
                // An accepted receipt settles the edge's registration marker
                // and may carry an already-terminal upstream's outcome — the
                // only answer a moot registration will ever get, because the
                // upstream records no registry entry for it and so owes no
                // notification. A receipt this binary cannot decode (a newer
                // peer's payload mid rolling upgrade, or the upstream's
                // encode-failure fallback, whose empty bytes never decode)
                // must therefore leave the exchange outstanding instead of
                // settling into a durable guess that strands the dependent
                // `Blocked` with nothing left to arrive: the upstream
                // answers the re-drive idempotently from its registry echo
                // or its terminal-answer path, and a binary that can read
                // the receipt settles it — the same fail-closed rule this
                // hook applies to a refusal payload it cannot interpret.
                result
                    .payload()
                    .decode::<AgentDependencyRegistrationReceipt>(
                        AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE,
                    )
                    .map(|_| ())
                    .map_err(
                        |_| crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::DependencyRegistration,
                            code: "dependency-registration-receipt-undecodable".to_string(),
                        },
                    )
            }
            AgentExchangeKind::DependencyRegistration if !result.is_accepted() => {
                // A refused registration settles only under the upstream's
                // definitive answer, and the dependent then resolves the
                // edge itself on settlement. `dependency-registration-forged`
                // is identity — no re-drive changes it — and is the only
                // definitive refusal. Every other refusal stays outstanding,
                // because the upstream is saying *not yet*, never *never*.
                // `task-dependents-exhausted` is the registry ceiling. The
                // registry only grows, so while the upstream is open the
                // refusal repeats; but the terminal-answer path sits before
                // the ceiling check, so once the upstream ends a re-drive is
                // answered with its true outcome (issue #295). Settling on it
                // would fail the edge, and cancel the dependent under the
                // default policy, while the upstream may yet complete. The
                // dependent waits `Blocked` instead; a host's settle rule
                // re-drives it, and the stuck-dependency struggle signal
                // flags a long wait.
                // `task-not-created`: the upstream may yet be created, and
                // the receiver does not memoize this class of refusal, so a
                // racing create converges on the next re-drive.
                // `task-state-too-large`: the bound that refused is one the
                // upstream itself relaxes — a pre-terminal task charges a
                // registration the growth-reserve headroom its remaining
                // lifecycle still needs, the terminal-answer path sits
                // before the bounds check, and a terminal task charges
                // nothing — so the very registration that will not fit today
                // is answered once the upstream terminalizes, with an
                // accepted receipt carrying the true outcome. Settling on it
                // would fail the edge — and cancel the dependent under the
                // default policy — over a refusal the upstream is about to
                // stop making, when the upstream may yet complete. A
                // never-created or never-terminalizing upstream leaves the
                // dependent durably `Blocked`, the documented
                // stuck-dependency struggle signal.
                // `task-dependency-limit-exceeded` — the other exit of the
                // same bound check — stays outstanding here for the same
                // reason, and deliberately classifies the *opposite* way
                // from `team_claim_refusal_settles`: this arm answers a
                // terminal upstream with its outcome receipt *before* it
                // reaches the bound at all, so the upstream's own
                // terminalization turns the refusal into a real answer,
                // whereas the claim path answers a terminal task under
                // `team-claim-task-terminal` and can never reach past the
                // bound. Both ends of this exchange are this same
                // participant, so the arm is the receiver's classifier too:
                // an upstream over its ceiling declines to memoize, and the
                // no-op guard in the choreography host keeps that costing
                // nothing durable.
                match result.status().rejection_code() {
                    Some("dependency-registration-forged") => Ok(()),
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::DependencyRegistration,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::DependencyOutcome if !result.is_accepted() => {
                // A refused outcome settles only under the dependent's
                // definitive answers: forged, no such task, no such edge, or
                // a conflicting resolution — undeliverable however often it
                // is re-driven. An undecodable payload or a pre-slice
                // receiver stays outstanding (the rolling-upgrade rule).
                match result.status().rejection_code() {
                    Some(
                        "dependency-outcome-forged"
                        | "task-not-created"
                        | "task-unknown-dependency"
                        | "task-dependency-conflict",
                    ) => Ok(()),
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::DependencyOutcome,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::TeamTerminalNotice if !result.is_accepted() => {
                // A refused terminal notice settles only under the team's
                // definitive answers — no team, a closed team, or a payload
                // the board rejects on its face (forged, or reporting a task
                // that has not ended) — through the one classifier both ends
                // of the exchange share. Every other refusal, including an
                // `unsupported-exchange` from an owner that predates the
                // kind, leaves the exchange outstanding for re-drive (the
                // rolling-upgrade rule).
                match result.status().rejection_code() {
                    Some(code)
                        if crate::coordination::team_terminal_notice_refusal_settles(code) =>
                    {
                        Ok(())
                    }
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::TeamTerminalNotice,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            AgentExchangeKind::ConversationTerminalNotice if !result.is_accepted() => {
                // The receiver half of the shared classifier: the task is
                // this exchange's receiver, and the host memoizes only the
                // refusals classified definitive here. Both of this arm's
                // *not yet* answers therefore re-run on the next drive
                // instead of replaying the miss for the whole applied
                // window — a notice racing the task's creation, and one
                // refused on the bound, which this task's own terminal flip
                // relaxes by dropping the growth reserve to zero.
                match result.status().rejection_code() {
                    Some(code)
                        if crate::coordination::conversation_terminal_notice_refusal_settles(
                            code,
                        ) =>
                    {
                        Ok(())
                    }
                    code => Err(
                        crate::choreography::AgentChoreographyError::UnsettleableRefusal {
                            kind: AgentExchangeKind::ConversationTerminalNotice,
                            code: code.unwrap_or_default().to_string(),
                        },
                    ),
                }
            }
            _ => Ok(()),
        }
    }

    fn settle(
        &self,
        state: &mut Self::State,
        envelope: &AgentExchangeEnvelope,
        result: &AgentExchangeResult,
        now: AgentTimestampMillis,
    ) -> Vec<AgentExchangeEnvelope> {
        if envelope.kind() == AgentExchangeKind::Assignment {
            settle_assignment(state, envelope, result, now);
        }
        if envelope.kind() == AgentExchangeKind::HandoffResult {
            // The source run answered — accepted, or refused under a code
            // `check_settle` classified definitive. Either way the marker
            // settles on the provenance: the durable once-guard that
            // quiesces the owed derivation past the journal's bounded window.
            settle_handoff_result_exchange(state, envelope, now);
        }
        if envelope.kind() == AgentExchangeKind::TeamClaimResult {
            // The team answered — the board settlement applied, or refused
            // under a definitive code. The marker settles on the claim
            // provenance exactly as the handoff marker does.
            settle_team_claim_result_exchange(state, envelope, now);
        }
        if envelope.kind() == AgentExchangeKind::TeamTerminalNotice {
            // The team answered — the entry closed, was already closed or
            // gone, or the notice refused under a definitive code. The
            // task's marker settles either way: the durable once-guard that
            // quiesces the owed derivation past the journal's bounded
            // window.
            settle_team_terminal_notice_exchange(state, envelope, now);
        }
        if envelope.kind() == AgentExchangeKind::DependencyRegistration {
            // The upstream answered — recorded, answered with its terminal
            // outcome, or refused under a definitive code. The edge's marker
            // settles once the answer is readable — `check_settle` keeps an
            // unreadable receipt outstanding, and the hook re-checks before
            // it flips — and an outcome carried on the receipt applies here,
            // owing whatever the application owes.
            return settle_dependency_registration_exchange(state, envelope, result, now);
        }
        if envelope.kind() == AgentExchangeKind::DependencyOutcome {
            // The dependent answered — applied, echoed, or refused under a
            // definitive code. The registry entry's marker settles, so the
            // derivation quiesces past the journal's bounded window.
            settle_dependency_outcome_exchange(state, envelope, now);
            return Vec::new();
        }
        if !matches!(
            envelope.kind(),
            AgentExchangeKind::Assignment
                | AgentExchangeKind::RunCancel
                | AgentExchangeKind::HandoffResult
                | AgentExchangeKind::TeamClaimResult
        ) {
            return Vec::new();
        }
        // A settled assignment or run-cancel may have moved a requested
        // cancellation forward: an acceptance owes the run-cancel the request
        // deferred, a refusal released the generation's escrow, and a receipt
        // may have found the run already settled — so the propagation and the
        // finalization it permits are owed from this same compare-and-set.
        // A settled assignment may equally have resolved a pending handoff,
        // owing the source its handoff result. Settling may not fail; a
        // construction failure is a bug surfaced loudly in tests and skipped
        // here.
        let mut owed = Vec::new();
        match owed_run_cancel(state, now) {
            Ok(envelopes) => owed.extend(envelopes),
            Err(error) => {
                debug_assert!(false, "run-cancel construction failed: {error}");
            }
        }
        match owed_handoff_result(state, now) {
            Ok(envelopes) => owed.extend(envelopes),
            Err(error) => {
                debug_assert!(false, "handoff-result construction failed: {error}");
            }
        }
        match owed_team_claim_result(state, now) {
            Ok(envelopes) => owed.extend(envelopes),
            Err(error) => {
                debug_assert!(false, "team-claim-result construction failed: {error}");
            }
        }
        match finalize_task_cancellation(state, envelope.operation_id(), now) {
            Ok(envelopes) => owed.extend(envelopes),
            Err(error) => {
                debug_assert!(false, "cancellation finalization failed: {error}");
            }
        }
        owed
    }

    /// Stamps the record with the schema version its content needs (issue
    /// #254): version 2 once it holds a [`AgentTaskTerminalReason::RunFailed`],
    /// a retry count, or a definition that opts in to retries, its own or its
    /// continuous goal's epoch definition; version 3 once its `last_refusal`
    /// is a work-gate hold (issue #305). It never lowers a version.
    fn seal(&self, _before: &Self::State, after: &mut Self::State, _now: AgentTimestampMillis) {
        let Some(task) = after.task.as_ref() else {
            return;
        };
        let needed = if holds_version_3_content(task) {
            CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION
        } else if holds_version_2_content(task) {
            StateSchemaVersion::new(2)
        } else {
            return;
        };
        if after.schema_version < needed {
            after.schema_version = needed;
        }
    }
}

/// Whether `task` holds a work-gate hold, which a build that predates the
/// `work-held` reason cannot decode (issue #305).
fn holds_version_3_content(task: &AgentTask) -> bool {
    task.last_refusal
        .as_ref()
        .is_some_and(|refusal| refusal.reason == AgentAssignmentRefusalReason::WorkHeld)
}

/// Whether `task` holds anything an earlier build would drop or fail to read:
/// the run-failed terminal reason, a retry count, or a retry limit in its own
/// definition or in the epoch definition of its continuous goal (issue #254).
fn holds_version_2_content(task: &AgentTask) -> bool {
    let epoch_opts_in = task
        .goal_mode
        .continuous()
        .and_then(|spec| spec.epoch.as_deref())
        .is_some_and(|epoch| epoch.definition.limits.max_run_retries > 0);
    matches!(
        task.terminal_reason,
        Some(AgentTaskTerminalReason::RunFailed { .. })
    ) || task.run_retries > 0
        || task.definition.limits.max_run_retries > 0
        || epoch_opts_in
}

fn unroutable_task_id() -> AgentTaskId {
    AgentTaskId::new("unroutable").expect("the literal is a valid task id")
}

/// Creates a task from a delegating run's [`AgentExchangeKind::Creation`]
/// exchange.
fn apply_creation_exchange(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    now: AgentTimestampMillis,
) -> AgentExchangeResult {
    let creation: AgentTaskCreation =
        match envelope.payload().decode(AGENT_TASK_CREATION_PAYLOAD_TYPE) {
            Ok(creation) => creation,
            Err(error) => return refuse(state, error.code(), error.to_string()),
        };

    // Create-or-adopt by derived identity (issue #246). An epoch's creation
    // re-driven after this scope's exchange journal has forgotten the first
    // delivery reaches `create_task`, which refuses any replay that has aged
    // out of the deduplication window. When the task already here is this
    // root's epoch for this wake, the creation already happened: answering
    // `accepted` keeps the root from settling a refusal — releasing the slot
    // and returning the budget — while its epoch runs. A task that differs in
    // any of the three is someone else's, and is refused as before.
    if let Some(existing) = state.task.as_ref() {
        if creation.wake.is_some()
            && existing.parent == creation.parent
            && existing.goal == creation.goal
            && existing.wake == creation.wake
        {
            return AgentExchangeResult::accepted(
                AgentExchangePayload::encode(
                    AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE,
                    &state.outcome(),
                )
                .unwrap_or_else(|_| {
                    AgentExchangePayload::empty(AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE)
                }),
            );
        }
    }

    match create_task(state, envelope.operation_id(), creation, now) {
        Ok(outcome) => AgentExchangeResult::accepted(
            AgentExchangePayload::encode(AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE, &outcome)
                .unwrap_or_else(|_| {
                    AgentExchangePayload::empty(AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE)
                }),
        ),
        Err(error) => refuse(state, error.code(), error.to_string()),
    }
}

/// Settles the run's answer to an assignment.
///
/// An acceptance moves the task to `InProgress`. A refusal retires the
/// generation, releases its escrow — the run never accepted, so nothing was
/// consumed — and leaves the task assignable, so the next decision creates a
/// new run rather than reusing a run that refused.
fn settle_assignment(
    state: &mut AgentTaskState,
    envelope: &AgentExchangeEnvelope,
    result: &AgentExchangeResult,
    now: AgentTimestampMillis,
) {
    let operation_id = envelope.operation_id().clone();
    let Some(task) = state.task.as_mut() else {
        return;
    };
    let Some(assignment) = task.assignment.as_mut() else {
        return;
    };
    if assignment.operation_id != operation_id {
        // The reply belongs to a generation this task has already moved past.
        return;
    }

    if result.is_accepted() {
        assignment.status = AgentAssignmentStatus::Accepted;
        let assignment = assignment.clone();
        task.status = AgentTaskStatus::InProgress;
        // The handoff acceptance flip ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)):
        // when the accepted generation is the one a pending handoff minted,
        // responsibility has durably transferred — the provenance settles
        // `Accepted` in this same compare-and-set, and the settle pass owes
        // the source its handoff result.
        let mut handoff_accepted = None;
        if let Some(handoff) = task.handoff.as_deref_mut() {
            if !handoff.is_settled() && handoff.target_generation == Some(assignment.generation) {
                handoff.status = AgentTaskHandoffStatus::Accepted;
                handoff.settled_at = Some(now);
                handoff_accepted = Some(handoff.handoff.clone());
            }
        }
        // The claim acceptance flip ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)):
        // when the accepted generation is the one a pending board claim
        // minted, the claimant owns the task under the assignment fence —
        // the claim settles `Accepted` in this same compare-and-set, and the
        // settle pass owes the board its claim result.
        let mut claim_accepted = None;
        if let Some(claim) = task.team_claim.as_deref_mut() {
            if !claim.is_settled() && claim.target_generation == Some(assignment.generation) {
                claim.status = AgentTaskTeamClaimStatus::Accepted;
                claim.settled_at = Some(now);
                claim_accepted = Some(claim.claim.clone());
            }
        }
        state.updated_at = now;
        state.record_history(|sequence| {
            AgentTaskHistoryEntry::new(
                sequence,
                AgentTaskHistoryKind::AssignmentAccepted,
                operation_id.clone(),
                AgentTaskStatus::InProgress,
                now,
            )
            .with_assignment(&assignment)
        });
        if let Some(handoff_id) = handoff_accepted {
            state.record_history(|sequence| {
                AgentTaskHistoryEntry::new(
                    sequence,
                    AgentTaskHistoryKind::HandoffAccepted,
                    operation_id.clone(),
                    AgentTaskStatus::InProgress,
                    now,
                )
                .with_assignment(&assignment)
                .with_detail(handoff_id.to_string())
            });
        }
        if let Some(claim_id) = claim_accepted {
            state.record_history(|sequence| {
                AgentTaskHistoryEntry::new(
                    sequence,
                    AgentTaskHistoryKind::TeamClaimAccepted,
                    operation_id.clone(),
                    AgentTaskStatus::InProgress,
                    now,
                )
                .with_assignment(&assignment)
                .with_detail(claim_id.to_string())
            });
        }
        return;
    }

    let code = result
        .status()
        .rejection_code()
        .unwrap_or("run-refused-assignment")
        .to_string();
    let assignment = assignment.clone();
    task.assignment = None;
    // A dependency may have been declared while the assignment was
    // outstanding, so the retired task is only assignable again if the
    // dependency summary still permits it.
    task.status = if task.dependencies_satisfied() {
        AgentTaskStatus::Created
    } else {
        AgentTaskStatus::Blocked
    };
    let status = task.status;
    task.last_refusal = Some(AgentAssignmentRefusal {
        agent: assignment.agent.clone(),
        reason: AgentAssignmentRefusalReason::RunRefusedAssignment,
        detail: bounded_detail(code.clone()),
        refused_at: now,
    });
    // The refused generation's escrow debit is released in this same settle:
    // the run never accepted, so it consumed nothing, and a child left
    // outstanding would both shrink the headroom every later generation is
    // decided against and hold the ledger gate closed over the terminal
    // reports an exhausted child owes upward. Idempotent: a re-driven settle
    // finds the assignment already retired and never reaches here.
    if let Ok(child) = AgentEscrowChildId::for_run(&assignment.run) {
        if task
            .escrow
            .settle_child(&child, &AgentBudgetConsumption::default())
            .is_ok()
        {
            // Returning a child this transition just settled cannot fail for
            // records this binary wrote; a failure is a construction bug.
            let returned = task.escrow.return_child(&child);
            debug_assert!(
                returned.is_ok(),
                "refused-generation escrow return failed: {returned:?}"
            );
        }
    }
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::AssignmentReleased,
            operation_id.clone(),
            status,
            now,
        )
        .with_assignment(&assignment)
        .with_detail(code.clone())
    });
    // The handoff single-attempt rule: a refused handoff generation resolves
    // the transfer — restoring the stashed source — rather than re-offering
    // toward a target that just refused. The refused generation's escrow was
    // released above; the restored source's child was never touched. The
    // owed handoff-result exchange is collected by the participant's settle
    // pass, which runs right after this.
    let refused_handoff_generation = state.task.as_ref().is_some_and(|task| {
        task.handoff.as_deref().is_some_and(|handoff| {
            !handoff.is_settled() && handoff.target_generation == Some(assignment.generation)
        })
    });
    if refused_handoff_generation {
        let resolved = resolve_handoff_refusal(state, &code, now);
        debug_assert!(
            resolved.is_ok(),
            "handoff refusal resolution failed: {resolved:?}"
        );
    }
    // The claim single-attempt rule, the handoff precedent: a refused claim
    // generation resolves the claim — clearing the assignee back to the
    // board-pending posture — rather than re-offering toward a member whose
    // run just refused. The owed claim-result exchange is collected by the
    // participant's settle pass, which runs right after this.
    let refused_claim_generation = state.task.as_ref().is_some_and(|task| {
        task.team_claim.as_deref().is_some_and(|claim| {
            !claim.is_settled() && claim.target_generation == Some(assignment.generation)
        })
    });
    if refused_claim_generation {
        let resolved = resolve_team_claim_refusal(state, &code, now);
        debug_assert!(
            resolved.is_ok(),
            "team-claim refusal resolution failed: {resolved:?}"
        );
    }
}

/// The durable facade over one typed-task entity.
///
/// It owns what a bounded transition cannot do for itself: the durable reads
/// of agent state — the admission state an assignment decision needs, the
/// lifecycle the settle pass reads to cancel a task whose agent is
/// terminated, and the lifecycle of its epoch agent that a continuous root
/// reads on accepting a cancelled epoch's result (issue #231) and on a settle
/// pass while no epoch runs (issue #236) — the flush of
/// the history the task owes its sink, and the courier that drives the
/// exchanges it owes. Every decision is still a pure transition, and the
/// actor is a thin shell over this type.
pub struct AgentTaskEntityStore<Store, Agents, History>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    scope: AgentTaskScope,
    host: AgentExchangeHost<AgentTaskParticipant, Store>,
    agents: Agents,
    history: History,
    policy: AgentSchemaPolicy,
    rewake_parker: Option<Arc<dyn AgentWakeRewakeParker>>,
    metrics: Arc<dyn MetricsRecorder>,
    segments: Option<Arc<dyn AgentSegmentSink>>,
    work_gate: Option<(Arc<dyn AgentWorkGate>, Arc<AgentWorkGateFaultLog>)>,
    recovered: bool,
}

impl<Store, Agents, History> Debug for AgentTaskEntityStore<Store, Agents, History>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentTaskEntityStore")
            .field("scope", &self.scope)
            .field("history", &self.history.backend_name())
            .field("recovered", &self.recovered)
            .finish_non_exhaustive()
    }
}

impl<Store, Agents, History> AgentTaskEntityStore<Store, Agents, History>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    /// Creates a durable facade for one task scope.
    #[must_use]
    pub fn new(scope: AgentTaskScope, store: Store, agents: Agents, history: History) -> Self {
        let host = AgentExchangeHost::new(
            AgentEntityAddress::Task(scope.clone()),
            AgentTaskParticipant,
            store,
        );
        Self {
            scope,
            host,
            agents,
            history,
            policy: AgentSchemaPolicy::default(),
            rewake_parker: None,
            metrics: Arc::new(NoopMetricsRecorder),
            segments: None,
            work_gate: None,
            recovered: false,
        }
    }

    /// Wires a metrics recorder for the bounded wake, epoch, and lifecycle
    /// counters this entity emits after its durable transitions commit.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Wires a bounded-segment sink for the segments this entity closes
    /// ([specification 17.4](../../../docs/plans/rakka-agent/spec.md)): a
    /// continuous goal's `wake-admit` on every committed wake delivery, and
    /// the `wait` and `wait-resolve` of its root's wait between epochs
    /// (issue #225).
    ///
    /// A segment is closed after the transition it describes has committed
    /// and is never held open across a durable wait, so a passivating task
    /// leaves nothing in flight. The sink may neither block nor fail:
    /// telemetry is not a correctness input. Every driver of a task — this
    /// facade, the sharded actor, and any other caller that commits a task
    /// transition — must carry the same wiring, or the transitions it commits
    /// close nothing. An unwired store closes nothing.
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn AgentSegmentSink>) -> Self {
        self.segments = Some(sink);
        self
    }

    /// Uses an explicit schema-compatibility policy.
    #[must_use]
    pub fn with_schema_policy(mut self, policy: AgentSchemaPolicy) -> Self {
        self.policy = policy;
        self.host = self.host.with_schema_policy(policy);
        self
    }

    /// Wires the durable wake-timer parker the settle pass parks
    /// controller-originated re-wakes through.
    ///
    /// Without one, owed re-wakes stay durably owed on the controller state —
    /// visible through the operational query — and are parked by whichever
    /// wiring later supplies the parker: an honest degraded mode, never a
    /// silent loss.
    #[must_use]
    pub fn with_wake_timers(mut self, parker: Arc<dyn AgentWakeRewakeParker>) -> Self {
        self.rewake_parker = Some(parker);
        self
    }

    /// Wires the deployment's work gate, asked before an assignment decision
    /// (issue #305).
    ///
    /// The gate is asked on the command path and on every settle pass, only
    /// when its answer could change the decision: the agent's own facts admit
    /// the work, the task has an assignment left, and a pending board claim's
    /// member may coordinate a team. A decision an earlier step settles
    /// whatever the gate says (an exhausted limit ending the task or
    /// resolving a pending handoff or claim, or a claim refused at the team
    /// door) is made without asking, so a gate that cannot answer never
    /// delays it. A command judges this from the record before its
    /// transition, so it can ask about work the transition leaves waiting,
    /// such as a creation that waits on its dependencies; that answer is not
    /// used. [`AgentTaskEntityCommand::CreateUnlessHeld`] is asked
    /// about the creation itself (see its documentation). It may be asked any
    /// number of times about the same work, and an answer decides one
    /// attempt only ([`AgentWorkGate`]). A hold records the refusal
    /// `work-held` with the gate's code and spends nothing; a pending
    /// handoff or board claim it holds resolves refused `work-held`. The task
    /// waits on the gate inside its command and settle paths, so the gate
    /// must bound its own latency.
    ///
    /// Every driver of a task — this facade, the sharded actor, and any other
    /// caller that commits a task transition — must carry the same wiring: a
    /// driver without it decides as if no gate existed. An unwired store asks
    /// nothing.
    ///
    /// Every store wired with the same gate value shares one record of which
    /// tasks were warned about, however the stores are built: a task's first
    /// fault logs a warning and its later faults log at debug, until the gate
    /// gives a usable answer about that task, or for 15 minutes, after which
    /// its next fault warns again (issue #315). Every fault counts once on
    /// [`METRIC_AGENT_WORK_GATE_FAULTS`].
    #[must_use]
    pub fn with_work_gate(mut self, gate: Arc<dyn AgentWorkGate>) -> Self {
        let faults = AgentWorkGateFaultLog::for_gate(&gate);
        self.work_gate = Some((gate, faults));
        self
    }

    /// The scope this facade addresses.
    #[must_use]
    pub const fn scope(&self) -> &AgentTaskScope {
        &self.scope
    }

    /// The durable persistence id of this task's state.
    #[must_use]
    pub fn persistence_id(&self) -> PersistenceId {
        self.scope.persistence_id()
    }

    /// Loads the task's durable state, failing closed on an unsupported schema
    /// version.
    pub async fn recover(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<&AgentTaskState> {
        let state = self.host.recover(now).await?;
        self.recovered = true;
        Ok(state)
    }

    /// The currently recovered state.
    pub fn state(&self) -> AgentTaskResult<&AgentTaskState> {
        Ok(self.host.state()?)
    }

    /// The bounded projection of the task, once it has been created.
    pub fn snapshot(&self) -> AgentTaskResult<Option<AgentTaskSnapshot>> {
        Ok(self.state()?.snapshot())
    }

    /// Applies one command, then settles whatever it made possible: the
    /// assignment decision, the history the transition owes, and the exchanges it
    /// owes.
    ///
    /// A command answered [`AgentTaskEntityReply::Duplicate`], and a command an
    /// ended task refuses, run the same settle pass before they answer (issue
    /// #277). Nothing else reaches an ended task, so a caller's retry is what
    /// finishes the work a failed pass left: the history it had not published
    /// and the exchanges it had not sent.
    ///
    /// # Errors
    ///
    /// An error does not prove the command was not applied. The transition
    /// commits before the settle pass, so a settlement failure — a history-sink
    /// outage, a store write that fails or loses its compare-and-set — surfaces
    /// here after the command has durably applied. Retrying with the same
    /// operation id is always safe: a command that committed answers
    /// `Duplicate` with its original outcome rather than transitioning twice,
    /// once that retry's settle pass succeeds, and the fault's own error while
    /// the fault lasts. A delivery the transport loses does not fail the pass:
    /// the exchange stays owed, and the next pass, a retry's included, sends it
    /// again.
    pub async fn apply(
        &mut self,
        command: AgentTaskEntityCommand,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentTaskEntityReply> {
        // Boxed. A caller holds a future it awaits inline, and a debug
        // build keeps stack for it at each await, about twice its size. A
        // command's future is a few kilobytes of what the command holds
        // across its awaits, so a function that sends many commands would
        // carry every one of them (issue #162; `AgentExchangeHost::accept`
        // has the measurements). The entity's state is not in this future:
        // the choreography host's operations hold it, and box it themselves.
        Box::pin(self.apply_unboxed(command, router, now)).await
    }

    /// The work of [`Self::apply`], as the one future it boxes.
    async fn apply_unboxed(
        &mut self,
        command: AgentTaskEntityCommand,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentTaskEntityReply> {
        let reverify = command.clone();
        let answer = match self.apply_once(command, router, now).await {
            // A command that *commits* is fenced by its own compare-and-set:
            // it is written at the cached record's revision, so a second
            // writer that moved the durable record first makes the write
            // lose, drops the cache, and the retry re-reads. A command that
            // is *refused* writes nothing, so that fence never engages — and
            // a task has two writers by construction, this resident facade
            // and the A2A service's own store handle. An assignment
            // generation, claim epoch, or submission fence answered from a
            // cache the other writer has already moved past is a
            // definitive-looking refusal that, writing nothing, would never
            // correct itself for the whole residency. So a refusal is
            // re-answered against a re-materialized record — bounded to one
            // extra pass, whose verdict is authoritative whatever it says.
            // The happy path pays nothing, which is the point of a resident
            // entity at all.
            Err(error) if task_refusal_may_be_stale(&error) => {
                self.recover(now).await?;
                self.apply_once(reverify, router, now).await
            }
            other => other,
        };
        self.settle_after_answer(answer, router, now).await
    }

    /// Settles what the task still owes after an answer that ran no settle
    /// pass of its own: a [`AgentTaskEntityReply::Duplicate`], or a refusal by
    /// a task that has ended (issue #277).
    ///
    /// A settle pass can end a task and then fail before it has published the
    /// history it recorded or sent the exchanges it owes. The command reaches
    /// its caller as an error, and the caller retries under the same operation
    /// id. Nothing else comes to an ended task on its own: a delivery makes
    /// local progress only and Rakka sweeps no tasks. So the retry runs the
    /// pass, and so does any command the ended task refuses. A refusal by an
    /// open task runs none, since a host's sweep or the next command that
    /// commits reaches an open task.
    ///
    /// When the pass fails, its error is returned in place of the answer, so
    /// the caller's retry loop keeps going until the work is done. When it
    /// succeeds, the answer is returned unchanged: a `Duplicate` still carries
    /// the command's original outcome. After a pass that succeeds, every
    /// history row is published, and every exchange owed at the drive has been
    /// sent once, and so has what the task's end owes; a delivery the
    /// transport lost stays owed for the next pass.
    ///
    /// It runs after the stale-refusal re-check, so one command runs at most
    /// one extra pass.
    async fn settle_after_answer(
        &mut self,
        answer: AgentTaskResult<AgentTaskEntityReply>,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentTaskEntityReply> {
        let settle = match &answer {
            Ok(AgentTaskEntityReply::Duplicate { .. }) => true,
            // A cache that cannot be read counts as an open task, so a
            // refusal is never masked by the read.
            Err(error) => {
                task_refusal_settles_an_ended_task(error)
                    && self
                        .state()
                        .ok()
                        .and_then(AgentTaskState::task)
                        .is_some_and(|task| task.status.is_terminal())
            }
            Ok(_) => false,
        };
        if settle {
            // The pass reports progress the answer does not carry.
            let _ = self.settle_side_effects(router, now).await?;
        }
        answer
    }

    async fn apply_once(
        &mut self,
        command: AgentTaskEntityCommand,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentTaskEntityReply> {
        self.ensure_recovered(now).await?;

        if let Some(operation_id) = command.operation_id() {
            // The window answers a replay, and past it the decision ledger
            // answers a decision's — before every guard below, so a replayed
            // creation or cancellation converges rather than being refused
            // `task-already-created` or `task-terminal`.
            if let Some(outcome) = self.state()?.replayed_outcome(operation_id).cloned() {
                // The command already ran. Its original outcome is returned, and
                // no second transition happens — which is what makes a replayed
                // creation, dependency, or cancellation converge on one task, one
                // edge, and one decision. The settle pass still runs before the
                // answer leaves (`settle_after_answer`, issue #277).
                return Ok(AgentTaskEntityReply::Duplicate { outcome });
            }
        }

        if matches!(command, AgentTaskEntityCommand::Describe) {
            return Ok(AgentTaskEntityReply::Snapshot(
                self.snapshot()?.map(Box::new),
            ));
        }

        // The past-window submission echo is probed before every other
        // guard: it commits nothing, and a replay must be recognized as one,
        // never decided again. Like every `Duplicate`, it then runs the
        // settle pass before it answers (`settle_after_answer`, issue #277),
        // headroom fence included, so the history and exchanges the task
        // still owes are settled. While the history sink is down, or the
        // history outbox is full and cannot drain, the echo answers that
        // error, not the decision. That reverses slice 5.4's rule that the
        // echo converges whatever the sink does, and the task's echo no
        // longer matches the conversation ledger's: an ended task has no
        // other way to finish what it owes.
        if let AgentTaskEntityCommand::SubmitHumanResult { operation_id, .. } = &command {
            if let Some(echo) = probe_human_submission_echo(self.state()?, operation_id) {
                return match echo {
                    Ok(decision) => {
                        let mut outcome = self.state()?.outcome();
                        outcome.submission = Some(Box::new(decision));
                        Ok(AgentTaskEntityReply::Duplicate { outcome })
                    }
                    Err(error) => Err(error),
                };
            }
        }

        // The command path reports no progress, so the fence's count goes unused.
        let _ = self.require_history_headroom(now).await?;

        // The agent's durable admission state is read *before* the transition, so
        // a command that makes the task eligible can create it, decide its
        // assignment, and record the run-creation command it owes in one
        // compare-and-set. Reading it is I/O, and a transition may not do I/O
        // ([specification 9.5](../../../docs/plans/rakka-agent/spec.md)); deciding
        // on what was read is pure. The deployment's work gate is asked beside
        // it, for the same reason (issue #305).
        let inputs = self.resolve_readiness(&command, now).await?;

        // Bounded metric labels captured before the command moves. Renewal is
        // the one lifecycle transition the status difference across the
        // committed transition cannot see — it extends the goal without
        // changing the status — so it alone is counted from its command;
        // every status-changing transition, commanded or observed, is counted
        // by the difference. The disposition does not carry the trigger that
        // delivered it, so that too is captured here.
        let lifecycle_transition = match &command {
            AgentTaskEntityCommand::RenewContinuousGoal { .. } => Some("renewed"),
            _ => None,
        };
        let wake_trigger = match &command {
            AgentTaskEntityCommand::AdmitWake { binding, .. } => Some(binding.trigger().as_label()),
            _ => None,
        };
        // The request that sent the command, for the `resume-request` link of
        // the segments its committed transition closes (issue #225), and the
        // timer the `wake-admit` segment measures the call with.
        let trigger = command.trigger_telemetry();
        let timer = AgentSegmentTimer::start(now);
        // Every arm below commits through one `transition`, so one comparison
        // around the match covers every command (issue #225).
        let wait_timer = AgentSegmentTimer::start(now);
        let wait_before = self.read_wake_wait();

        let records_decision = command.records_decision();
        let unless_held = matches!(command, AgentTaskEntityCommand::CreateUnlessHeld { .. });
        let reply = match command {
            AgentTaskEntityCommand::Describe => unreachable!("handled above"),
            AgentTaskEntityCommand::Create {
                operation_id,
                creation,
            }
            | AgentTaskEntityCommand::CreateUnlessHeld {
                operation_id,
                creation,
            } => {
                // A terminated assignee could never be assigned, so the
                // creation is refused rather than committed (issue #231). It
                // is refused after the replay probe above and after the
                // already-created check in `create_task`, so a replay and an
                // existing task answer as they always have, and the refusal
                // writes nothing.
                let terminated = inputs
                    .as_ref()
                    .map(|inputs| &inputs.readiness)
                    .filter(|readiness| readiness.agent_terminated())
                    .map(|readiness| readiness.agent.clone());
                // `CreateUnlessHeld` is refused at the same point when the
                // deployment's work gate holds it, and fails there when the
                // gate gave no usable answer (issue #305), so neither writes
                // anything either.
                let unstarted = inputs
                    .as_ref()
                    .filter(|_| unless_held)
                    .and_then(unstarted_creation_error);
                self.transition(now, inputs, records_decision, move |state| {
                    create_task(state, &operation_id, *creation, now)?;
                    if let Some(agent) = terminated {
                        return Err(AgentTaskError::AgentTerminated { agent });
                    }
                    if let Some(error) = unstarted {
                        return Err(error);
                    }
                    // The declared forward edges register with their
                    // upstreams in this same compare-and-set.
                    let owed = owed_dependency_registrations(state, now)?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, owed))
                })
                .await?
            }
            AgentTaskEntityCommand::DeclareDependency {
                operation_id,
                declaration,
            } => {
                self.transition(now, inputs, records_decision, move |state| {
                    declare_dependency(state, &operation_id, &declaration, now)?;
                    // The late edge registers with its upstream in this same
                    // compare-and-set, exactly as a creation-time edge does.
                    let owed = owed_dependency_registrations(state, now)?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, owed))
                })
                .await?
            }
            AgentTaskEntityCommand::RecordDependencyOutcome {
                operation_id,
                dependency,
                outcome,
            } => {
                let resolved_before = self.dependency_outcome_totals();
                let reply = self
                    .transition(now, inputs, records_decision, move |state| {
                        // A failed dependency requests the dependent's
                        // cancellation rather than terminalizing it: with no live
                        // generation that finalizes here, owing the terminal
                        // reports upward in this same transition; with an
                        // accepted run it owes the run-cancel exchange and stays
                        // nonterminal until its ledger closes.
                        let mut owed = record_dependency_outcome(
                            state,
                            &operation_id,
                            &dependency,
                            outcome,
                            now,
                        )?;
                        owed.extend(owed_child_reports(state, now, owed.len())?);
                        Ok((operation_id, AgentTaskOutcomeExtras::NONE, owed))
                    })
                    .await?;
                self.record_dependency_outcomes(resolved_before);
                reply
            }
            AgentTaskEntityCommand::Cancel {
                operation_id,
                reason,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    // The request is absorbing and nonterminal: a task with no
                    // live generation finalizes in this same transition —
                    // owing its terminal reports upward — while a task whose
                    // run has durably accepted owes the run-cancel exchange
                    // instead and stays nonterminal until its ledger closes
                    // ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
                    let owed = request_task_cancellation(
                        state,
                        &operation_id,
                        AgentTaskTerminalReason::CancellationRequested {
                            reason: bounded_detail(reason),
                        },
                        now,
                    )?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, owed))
                })
                .await?
            }
            AgentTaskEntityCommand::RecordHandoff {
                operation_id,
                request,
            } => {
                self.transition(now, inputs, records_decision, move |state| {
                    // The transfer records, and — with the target's readiness
                    // read before the transition — the wrapper's inline
                    // assignment decision mints the target's generation in
                    // this same compare-and-set. A refused readiness resolves
                    // the handoff refused through the same inline decision
                    // ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
                    record_handoff(state, &operation_id, &request, now)?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, Vec::new()))
                })
                .await?
            }
            AgentTaskEntityCommand::SubmitHumanResult {
                operation_id,
                submission,
            } => {
                let decided_before = self.submission_decision_snapshot();
                let reply = self
                    .transition(now, None, records_decision, move |state| {
                        // A terminal decision — acceptance, or an exhausting
                        // rejection — owes its child reports in this same
                        // compare-and-set; the derivations self-gate, so a
                        // surviving rejection owes nothing.
                        let (extras, owed) =
                            submit_human_result(state, &operation_id, &submission, now)?;
                        Ok((operation_id, extras, owed))
                    })
                    .await?;
                self.record_submission_decision(decided_before);
                reply
            }
            AgentTaskEntityCommand::AdmitWake {
                operation_id,
                binding,
                ..
            } => {
                self.transition(now, None, records_decision, move |state| {
                    let (wake, owed) = admit_wake(state, &operation_id, *binding, now)?;
                    Ok((operation_id, AgentTaskOutcomeExtras::wake(wake), owed))
                })
                .await?
            }
            AgentTaskEntityCommand::CompleteWakeOccurrence { operation_id, wake } => {
                self.transition(now, None, records_decision, move |state| {
                    let (outcome, owed) =
                        complete_wake_occurrence(state, &operation_id, &wake, now)?;
                    Ok((operation_id, AgentTaskOutcomeExtras::wake(outcome), owed))
                })
                .await?
            }
            AgentTaskEntityCommand::UpdateContinuousSchedule {
                operation_id,
                schedule_revision,
                wake_policy,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    let outcome = update_continuous_schedule(
                        state,
                        &operation_id,
                        schedule_revision,
                        wake_policy.map(|policy| *policy),
                        now,
                    )?;
                    Ok((
                        operation_id,
                        AgentTaskOutcomeExtras::wake(outcome),
                        Vec::new(),
                    ))
                })
                .await?
            }
            AgentTaskEntityCommand::SuspendContinuousGoal {
                operation_id,
                expected_lifecycle_revision,
                reason,
                provenance,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    let outcome = suspend_continuous_goal(
                        state,
                        &operation_id,
                        expected_lifecycle_revision,
                        reason,
                        *provenance,
                        now,
                    )?;
                    Ok((
                        operation_id,
                        AgentTaskOutcomeExtras::wake(outcome),
                        Vec::new(),
                    ))
                })
                .await?
            }
            AgentTaskEntityCommand::ResumeContinuousGoal {
                operation_id,
                expected_lifecycle_revision,
                provenance,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    let (outcome, owed) = resume_continuous_goal(
                        state,
                        &operation_id,
                        expected_lifecycle_revision,
                        *provenance,
                        now,
                    )?;
                    Ok((operation_id, AgentTaskOutcomeExtras::wake(outcome), owed))
                })
                .await?
            }
            AgentTaskEntityCommand::RenewContinuousGoal {
                operation_id,
                expected_lifecycle_revision,
                new_expires_at,
                provenance,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    let outcome = renew_continuous_goal(
                        state,
                        &operation_id,
                        expected_lifecycle_revision,
                        new_expires_at,
                        *provenance,
                        now,
                    )?;
                    Ok((
                        operation_id,
                        AgentTaskOutcomeExtras::wake(outcome),
                        Vec::new(),
                    ))
                })
                .await?
            }
            AgentTaskEntityCommand::RetireContinuousGoal {
                operation_id,
                expected_lifecycle_revision,
                provenance,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    let outcome = retire_continuous_goal(
                        state,
                        &operation_id,
                        expected_lifecycle_revision,
                        *provenance,
                        now,
                    )?;
                    Ok((
                        operation_id,
                        AgentTaskOutcomeExtras::wake(outcome),
                        Vec::new(),
                    ))
                })
                .await?
            }
            AgentTaskEntityCommand::ActivateGoal {
                operation_id,
                expected_status_revision,
                provenance,
            } => {
                // Activation may make the task assignable, so the readiness
                // read rides along and the assignment commits with it.
                self.transition(now, inputs, records_decision, move |state| {
                    let owed = activate_goal(
                        state,
                        &operation_id,
                        expected_status_revision,
                        *provenance,
                        now,
                    )?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, owed))
                })
                .await?
            }
            AgentTaskEntityCommand::RecordGoalDecision {
                operation_id,
                decision,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    record_goal_decision(state, &operation_id, *decision, now)?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, Vec::new()))
                })
                .await?
            }
            AgentTaskEntityCommand::ReviseGoalCriteria {
                operation_id,
                expected_criteria_revision,
                source,
                digest,
                provenance,
            } => {
                self.transition(now, None, records_decision, move |state| {
                    revise_goal_criteria(
                        state,
                        &operation_id,
                        expected_criteria_revision,
                        source,
                        digest,
                        *provenance,
                        now,
                    )?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, Vec::new()))
                })
                .await?
            }
            AgentTaskEntityCommand::ResumeGoal {
                operation_id,
                expected_status_revision,
                top_up,
                provenance,
            } => {
                // Reactivation may make the task assignable again, so the
                // readiness read rides along exactly as activation's does.
                self.transition(now, inputs, records_decision, move |state| {
                    let owed = resume_goal(
                        state,
                        &operation_id,
                        expected_status_revision,
                        top_up.map(|allocation| *allocation),
                        *provenance,
                        now,
                    )?;
                    Ok((operation_id, AgentTaskOutcomeExtras::NONE, owed))
                })
                .await?
            }
        };

        self.record_command_metrics(&reply, lifecycle_transition, wake_trigger);
        self.close_wake_admit(&reply, wake_trigger, trigger.as_ref(), timer);
        if matches!(reply, AgentTaskEntityReply::Applied { .. }) {
            self.close_wake_wait(wait_before, trigger.as_ref(), wait_timer, now);
        }
        self.settle_side_effects(router, now).await?;
        Ok(reply)
    }

    /// Closes the `wake-admit` segment of a committed wake delivery
    /// ([specification 17.6](../../../docs/plans/rakka-agent/spec.md), issue
    /// #225): one per disposition [`Self::record_command_metrics`] counts,
    /// including a committed `duplicate`, and none for a duplicate reply or a
    /// refusal, which commit nothing.
    ///
    /// It closes here, before the settle pass, so a settle pass that fails
    /// after the commit cannot lose it, and a re-drive answers from the
    /// journal and closes none. It links the request that delivered the
    /// occurrence when the command carried a valid trace context.
    fn close_wake_admit(
        &self,
        reply: &AgentTaskEntityReply,
        wake_trigger: Option<&'static str>,
        trigger: Option<&AgentTelemetryContext>,
        timer: AgentSegmentTimer,
    ) {
        if self.segments.is_none() {
            return;
        }
        let (Some(wake_trigger), AgentTaskEntityReply::Applied { outcome }) = (wake_trigger, reply)
        else {
            return;
        };
        let Some(AgentWakeOutcome::Disposition(disposition)) = &outcome.wake else {
            return;
        };
        let segment = timer
            .close(AgentSegmentOperation::WakeAdmit)
            .ok()
            .attribute(SEGMENT_ATTR_WAKE_TRIGGER, wake_trigger)
            .attribute(SEGMENT_ATTR_WAKE_DISPOSITION, disposition.as_label());
        let links = trigger
            .and_then(|trigger| require_agent_trace_context(trigger).ok())
            .map(|request| agent_span_link(&request, LINK_KIND_RESUME_REQUEST))
            .into_iter()
            .collect();
        self.close_task_segment(segment, links);
    }

    /// Closes one segment into the wired sink as a child of the task's own
    /// trace context — the context its creation recorded, never rewritten —
    /// with `links` naming what else caused it, and the task's and goal's
    /// identities attached ([specification 17.3](../../../docs/plans/rakka-agent/spec.md)).
    /// An unwired store closes nothing.
    fn close_task_segment(&self, segment: AgentTelemetrySegment, links: Vec<AgentSpanLink>) {
        let Some(sink) = self.segments.as_ref() else {
            return;
        };
        let task = self.state().ok().and_then(AgentTaskState::task);
        let telemetry = task.map(|task| task.telemetry.clone()).unwrap_or_default();
        let mut identity = AgentSegmentIdentity::of_task(&self.scope);
        identity.goal = task
            .and_then(|task| task.goal.as_ref())
            .map(|goal| goal.as_str().to_string());
        let telemetry = if links.is_empty() {
            telemetry
        } else {
            agent_linked_telemetry_context(&telemetry, links)
        };
        sink.record(&segment.identity(identity).telemetry(telemetry));
    }

    /// What the wake wait comparison reads from the cached record (issue
    /// #225), or `None` when there is nothing to compare: no sink is wired, or
    /// the record is not readable because a lost compare-and-set dropped it.
    /// A write that fails any other way leaves the cached record as it was, so
    /// a reading after it equals the reading before.
    fn read_wake_wait(&self) -> Option<WakeWaitReading> {
        self.segments.as_ref()?;
        let state = self.host.state().ok()?;
        Some(state.task.as_ref().map_or(
            WakeWaitReading {
                marker: None,
                admitted: 0,
            },
            |task| {
                WakeWaitReading {
                    marker: wake_wait_marker(task),
                    admitted: task
                        .wake_controller
                        .as_ref()
                        .map_or(0, |controller| controller.counters().admitted),
                }
            },
        ))
    }

    /// Closes what one committed transition did to the root's wake wait
    /// (issue #225), from the reading taken before it and the cached record
    /// after it:
    ///
    /// - `wait-resolve`, when the root was waiting before and is not waiting on
    ///   the same count after. It is measured by `timer`, the call that
    ///   committed the transition. Its resolution is `admitted` when the count
    ///   moved (an epoch was admitted) and `ended` otherwise (the root can no
    ///   longer admit one). It links the park and, when `trigger` holds a valid
    ///   context, the request that ended the wait.
    /// - `wait`, when the root is waiting after and was not waiting on that
    ///   count before: zero-width at `now`, exported under the park's derived
    ///   identity.
    ///
    /// A transition that leaves the marker as it was closes nothing.
    fn close_wake_wait(
        &self,
        before: Option<WakeWaitReading>,
        trigger: Option<&AgentTelemetryContext>,
        timer: AgentSegmentTimer,
        now: AgentTimestampMillis,
    ) {
        let (Some(before), Some(after)) = (before, self.read_wake_wait()) else {
            return;
        };
        if let Some(waited) = before.marker.filter(|waited| after.marker != Some(*waited)) {
            let resolution = if after.admitted > waited {
                AGENT_WAIT_RESOLUTION_ADMITTED
            } else {
                AGENT_WAIT_RESOLUTION_ENDED
            };
            let segment = timer
                .close(AgentSegmentOperation::WaitResolve {
                    kind: AGENT_WAIT_KIND_WAKE,
                })
                .attribute(SEGMENT_ATTR_WAIT_KIND, AGENT_WAIT_KIND_WAKE)
                .attribute(SEGMENT_ATTR_WAIT_RESOLUTION, resolution);
            let mut links = Vec::new();
            if let Some(parked) = self.wake_wait_identity(waited) {
                links.push(agent_span_link(&parked, LINK_KIND_PARKED_WAIT));
            }
            if let Some(request) =
                trigger.and_then(|trigger| require_agent_trace_context(trigger).ok())
            {
                links.push(agent_span_link(&request, LINK_KIND_RESUME_REQUEST));
            }
            self.close_task_segment(segment.ok(), links);
        }
        if let Some(parked) = after.marker.filter(|parked| before.marker != Some(*parked)) {
            let mut segment = AgentSegmentTimer::start(now)
                .close(AgentSegmentOperation::Wait {
                    kind: AGENT_WAIT_KIND_WAKE,
                })
                .attribute(SEGMENT_ATTR_WAIT_KIND, AGENT_WAIT_KIND_WAKE);
            if let Some(identity) = self.wake_wait_identity(parked) {
                segment = segment.span_id(identity.span_id);
            }
            self.close_task_segment(segment.ok(), Vec::new());
        }
    }

    /// [`wake_wait_span_identity`] of this root's wait at `admitted`, under
    /// the trace context its creation recorded.
    fn wake_wait_identity(&self, admitted: u64) -> Option<AgentTraceContext> {
        let task = self.state().ok().and_then(AgentTaskState::task)?;
        wake_wait_span_identity(&self.scope, &task.telemetry, admitted)
    }

    /// One settle-pass commit through the choreography host, with the wake
    /// wait compared around it (issue #225): a deadline or expiry observation,
    /// a cancellation step, an assignment decision, a parked re-wake, a history
    /// flush, a handoff, team or dependency settlement. Each runs on the
    /// task's own clock and carries no request, so its resolution links only
    /// the park. A command's own transition is compared in
    /// [`Self::apply_once`] instead, where its trigger is known.
    async fn initiate_observing_wait<F>(
        &mut self,
        now: AgentTimestampMillis,
        transition: F,
    ) -> AgentChoreographyResult<Vec<AgentExchangeInitiation>>
    where
        F: FnOnce(&mut AgentTaskState) -> AgentChoreographyResult<Vec<AgentExchangeEnvelope>>,
    {
        let timer = AgentSegmentTimer::start(now);
        let before = self.read_wake_wait();
        let committed = self.host.initiate(now, transition).await;
        self.close_wake_wait(before, None, timer, now);
        committed
    }

    /// Emits the bounded wake-disposition and lifecycle counters for a command
    /// reply. Only `Applied` replies count — a `Duplicate` answers from the
    /// dedup record without a new transition, so counting it would break the
    /// once-per-transition rule ([specification 17.13](../../../docs/plans/rakka-agent/spec.md)).
    fn record_command_metrics(
        &self,
        reply: &AgentTaskEntityReply,
        lifecycle_transition: Option<&'static str>,
        wake_trigger: Option<&'static str>,
    ) {
        let AgentTaskEntityReply::Applied { outcome } = reply else {
            return;
        };
        match &outcome.wake {
            Some(AgentWakeOutcome::Disposition(disposition)) => {
                let trigger = wake_trigger.unwrap_or("controller");
                record_agent_domain_counter(
                    self.metrics.as_ref(),
                    METRIC_AGENT_WAKE_DISPOSITIONS,
                    1,
                    &[("outcome", disposition.as_label()), ("trigger", trigger)],
                )
                .ok();
            }
            Some(AgentWakeOutcome::Lifecycle { .. }) => {
                if let Some(transition) = lifecycle_transition {
                    record_agent_domain_counter(
                        self.metrics.as_ref(),
                        METRIC_AGENT_GOAL_LIFECYCLE,
                        1,
                        &[("transition", transition)],
                    )
                    .ok();
                }
            }
            _ => {}
        }
    }

    /// Emits the settled-epoch counter for a freshly accepted epoch-result
    /// exchange. A replayed delivery answers from the journal without a new
    /// transition, so it emits nothing.
    fn record_epoch_settlement(
        &self,
        envelope: &AgentExchangeEnvelope,
        reply: &AgentExchangeReply,
    ) {
        if envelope.kind() != AgentExchangeKind::EpochResult
            || reply.is_replayed()
            || !reply.result().is_accepted()
        {
            return;
        }
        let Ok((result, _)) = decode_epoch_result(envelope.payload()) else {
            return;
        };
        let class = match result.status {
            AgentTaskStatus::Completed => AgentEpochOutcomeClass::Completed,
            AgentTaskStatus::Failed => AgentEpochOutcomeClass::Failed,
            _ => AgentEpochOutcomeClass::Cancelled,
        };
        record_agent_domain_counter(
            self.metrics.as_ref(),
            METRIC_AGENT_EPOCHS,
            1,
            &[("outcome", class.as_label())],
        )
        .ok();
    }

    /// The controller's monotone admission count, read from the durable state.
    ///
    /// Epoch-admission metrics are a difference of this count across a
    /// committed transition — the one source that sees a promotion made in
    /// the same breath as a fresh delivery, a release, or a resume.
    fn wake_admitted_total(&self) -> u64 {
        self.state()
            .ok()
            .and_then(|state| state.task())
            .and_then(|task| task.wake_controller.as_ref())
            .map_or(0, |controller| controller.counters().admitted)
    }

    /// The goal's lifecycle status, read from the durable state.
    ///
    /// Lifecycle metrics are a difference of this status across a committed
    /// transition — the one source that sees an observed flip (expiry,
    /// retirement by policy, escalation) made inside whatever transition
    /// first saw it true, alongside the commanded ones.
    fn goal_lifecycle_status(&self) -> Option<AgentGoalLifecycleStatus> {
        self.state()
            .ok()
            .and_then(|state| state.task())
            .and_then(|task| task.wake_controller.as_ref())
            .map(|controller| controller.lifecycle().status())
    }

    /// Reads the agent facts an assignment decision would need, when this command
    /// could make the task assignable, and asks the deployment's work gate
    /// beside them (issue #305).
    ///
    /// A task that is human-owned, already assigned, or terminal can never be
    /// assigned by this command, so its agent is not read at all. A
    /// creation's read also answers whether its assignee is terminated, which
    /// refuses the creation (issue #231).
    ///
    /// The gate is asked about the work as it stands before the transition:
    /// a creation's origin comes from the creation, a handoff's is its
    /// target, and any other command's comes from the task. It is asked only
    /// when its answer could change the decision
    /// ([`WorkQuestion::could_matter`]): the agent's own facts admit the
    /// work, a pending claim's member may coordinate a team, and the task
    /// has an assignment left (a creation always has). A
    /// [`AgentTaskEntityCommand::CreateUnlessHeld`] is asked about the
    /// creation itself, so it is asked when the agent's own facts refuse
    /// too, unless the assignee is terminated: that creation is refused
    /// `agent-terminated` whatever the gate would say.
    async fn resolve_readiness(
        &self,
        command: &AgentTaskEntityCommand,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<Option<AssignmentInputs>> {
        let (assignee, definition, question) = match command {
            AgentTaskEntityCommand::Create { creation, .. }
            | AgentTaskEntityCommand::CreateUnlessHeld { creation, .. } => (
                creation.assignee.clone(),
                creation
                    .definition
                    .is_agent_owned()
                    .then(|| creation.definition.clone()),
                WorkQuestion::about_creation(creation),
            ),
            // A handoff reads the *target's* readiness — the request names
            // it — so the transfer and the generation it offers the target
            // commit in one compare-and-set. The current assignment (the
            // source's) does not block the read: the transition clears it.
            AgentTaskEntityCommand::RecordHandoff { request, .. } => {
                let Some(task) = self.state()?.task() else {
                    return Ok(None);
                };
                if task.status.is_terminal() {
                    return Ok(None);
                }
                (
                    Some(request.target.clone()),
                    task.definition
                        .is_agent_owned()
                        .then(|| task.definition.clone()),
                    WorkQuestion::about_handoff_target(task),
                )
            }
            // Wake transitions never change assignability, so they read no
            // agent state before the transition: a scanner delivering to a
            // passivated controller costs one entity transition and no read
            // before it. The settle pass that ends the command reads a
            // root's epoch agent only while no epoch runs
            // (`observe_idle_continuous_root`, issue #236), so a wake that
            // admits one, or coalesces or pends behind a running one, reads
            // none there either; one that commits while none runs, a paused
            // gate's say, reads that agent once. An
            // agent-owned root's settle reads its own agent, as any
            // agent-owned task's does (`observe_agent_termination`, issue
            // #231), and a root reads its epoch agent when it accepts a
            // cancelled epoch's result (`observe_cancelled_epoch`).
            // A human-owned task never assigns, so its submission reads no
            // agent state either; the ownership refusal for an agent-owned
            // target needs no readiness to answer.
            AgentTaskEntityCommand::Describe
            | AgentTaskEntityCommand::Cancel { .. }
            | AgentTaskEntityCommand::SubmitHumanResult { .. }
            | AgentTaskEntityCommand::AdmitWake { .. }
            | AgentTaskEntityCommand::CompleteWakeOccurrence { .. }
            | AgentTaskEntityCommand::UpdateContinuousSchedule { .. }
            | AgentTaskEntityCommand::SuspendContinuousGoal { .. }
            | AgentTaskEntityCommand::ResumeContinuousGoal { .. }
            | AgentTaskEntityCommand::RenewContinuousGoal { .. }
            | AgentTaskEntityCommand::RetireContinuousGoal { .. }
            | AgentTaskEntityCommand::RecordGoalDecision { .. }
            | AgentTaskEntityCommand::ReviseGoalCriteria { .. } => return Ok(None),
            _ => {
                let Some(task) = self.state()?.task() else {
                    return Ok(None);
                };
                if task.assignment.is_some() || task.status.is_terminal() {
                    return Ok(None);
                }
                (
                    task.assignee.clone(),
                    task.definition
                        .is_agent_owned()
                        .then(|| task.definition.clone()),
                    WorkQuestion::about_task(task),
                )
            }
        };

        let (Some(assignee), Some(definition)) = (assignee, definition) else {
            return Ok(None);
        };
        let readiness = self.read_readiness(&assignee, &definition, now).await?;
        let asked_about_the_creation =
            matches!(command, AgentTaskEntityCommand::CreateUnlessHeld { .. })
                && !readiness.agent_terminated();
        let work = if asked_about_the_creation || question.could_matter(&readiness) {
            self.ask_work_gate(&readiness.agent, question.origin, now)
                .await
        } else {
            AgentWorkAnswer::NotAsked
        };
        Ok(Some(AssignmentInputs { readiness, work }))
    }

    /// Asks the deployment's work gate about one piece of work on this task
    /// (issue #305), or answers [`AgentWorkAnswer::NotAsked`] when none is
    /// wired.
    ///
    /// The request names the task, the agent and the origin, and nothing of
    /// the task's content. A hold whose code
    /// [`validate_work_hold_code`] refuses is the gate's fault, not a hold:
    /// the task never stores an unbounded string it was handed.
    ///
    /// A fault is reported here: one count on
    /// [`METRIC_AGENT_WORK_GATE_FAULTS`] for every fault, and a tracing event
    /// naming the tenant, the task, the agent and the origin (never the
    /// gate's message, which is the deployment's text). The event is a
    /// warning for the task's first fault and debug after it, until the gate
    /// answers about this task or the warning's 15-minute window passes
    /// (issue #315, [`AgentWorkGateFaultLog`]). The caller decides nothing on a fault: a
    /// decision is skipped and asked again on the next settle pass, and a
    /// [`AgentTaskEntityCommand::CreateUnlessHeld`] creation fails and
    /// commits nothing.
    async fn ask_work_gate(
        &self,
        agent: &AgentId,
        origin: AgentWorkOrigin,
        now: AgentTimestampMillis,
    ) -> AgentWorkAnswer {
        let Some((gate, faults)) = self.work_gate.as_ref() else {
            return AgentWorkAnswer::NotAsked;
        };
        let request = AgentWorkRequest::new(self.scope.clone(), agent.clone(), origin);
        let answer = match gate.admit(&request).await {
            Ok(AgentWorkAdmission::Start { ceilings }) => AgentWorkAnswer::Start(ceilings),
            Ok(AgentWorkAdmission::Hold { code }) => match validate_work_hold_code(&code) {
                Ok(()) => AgentWorkAnswer::Hold(code),
                Err(error) => AgentWorkAnswer::Fault(error.message().to_string()),
            },
            Err(error) => AgentWorkAnswer::Fault(error.message().to_string()),
        };
        if answer.is_fault() {
            if faults.first_fault(&self.scope, now) {
                tracing::warn!(
                    tenant = self.scope.tenant().as_str(),
                    task = self.scope.task().as_str(),
                    agent = agent.as_str(),
                    origin = origin.as_label(),
                    "the deployment's work gate gave no usable answer, so nothing was decided \
                     on it; later faults on this task log at debug until the gate answers \
                     about it, for up to 15 minutes"
                );
            } else {
                tracing::debug!(
                    tenant = self.scope.tenant().as_str(),
                    task = self.scope.task().as_str(),
                    agent = agent.as_str(),
                    origin = origin.as_label(),
                    "the deployment's work gate gave no usable answer, so nothing was decided \
                     on it"
                );
            }
            record_agent_domain_counter(
                self.metrics.as_ref(),
                METRIC_AGENT_WORK_GATE_FAULTS,
                1,
                &[],
            )
            .ok();
        } else {
            faults.answered(&self.scope);
        }
        answer
    }

    /// The bounded durable read of [specification 9.8](../../../docs/plans/rakka-agent/spec.md):
    /// the assignment decision reads the agent's definition and admission state,
    /// and never round-trips through the agent entity's mailbox.
    async fn read_readiness(
        &self,
        assignee: &AgentId,
        definition: &AgentTaskDefinition,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentAssignmentReadiness> {
        let agent_scope = AgentScope::new(self.scope.tenant().clone(), assignee.clone())?;
        let agent_state = load_agent_entity_state(&self.agents, &agent_scope, &self.policy)
            .await
            .map_err(|error| AgentTaskError::AgentRead {
                agent: assignee.clone(),
                message: error.to_string(),
            })?;

        Ok(agent_state.as_ref().map_or_else(
            || AgentAssignmentReadiness::not_instantiated(assignee.clone()),
            |state| AgentAssignmentReadiness::from_agent_state(state, definition, now),
        ))
    }

    /// Accepts one delivered exchange, then settles what it made possible.
    pub async fn accept(
        &mut self,
        envelope: &AgentExchangeEnvelope,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentExchangeReply> {
        self.ensure_recovered(now).await?;
        // A transition the task cannot record the history of must not happen at
        // all — and it must not happen *as a rejection* either. Whatever a
        // participant returns for an exchange becomes the task's durable decision
        // and is replayed forever, so a transient sink outage answered with
        // "rejected" would refuse that proposal for good. Failing before the
        // transition leaves the exchange outstanding on its initiator instead,
        // which re-drives it once the sink is back.
        // The exchange path reports no progress, so the fence's count goes unused.
        let _ = self.require_history_headroom(now).await?;
        let admitted_before = self.wake_admitted_total();
        let stagnation_before = self.wake_stagnation_totals();
        let lifecycle_before = self.goal_lifecycle_status();
        let goal_before = self.goal_contract_status();
        let resolved_before = self.dependency_outcome_totals();
        let timer = AgentSegmentTimer::start(now);
        let wait_before = self.read_wake_wait();
        let reply = self.host.accept(envelope, now).await?;
        // An epoch's result releases its slot here (issue #225).
        self.close_wake_wait(wait_before, None, timer, now);
        self.record_admitted_epochs(admitted_before);
        self.record_stagnation_trips(stagnation_before);
        self.record_lifecycle_transition(lifecycle_before);
        self.record_goal_status_transition(goal_before);
        self.record_epoch_settlement(envelope, &reply);
        self.record_dependency_outcomes(resolved_before);
        // Accepting a delivered exchange makes *local* progress only: it may
        // cancel a continuous root whose cancelled epoch shows its epoch agent
        // terminated, decide an assignment freed escrow now permits, and flush
        // the history it owes, all of which write only the task's own state
        // and its history sink. It does **not** deliver the cross-entity
        // exchanges those decisions committed (the assignment to the run).
        // Those are drained by the courier — a command's settle pass, a
        // recovery sweep, `pump` — never synchronously from inside a delivery.
        //
        // The initiator of `envelope` is mid-delivery to this task right now, so
        // driving an owed exchange back to it here would re-enter its `accept`
        // before this reply settles. A run that owes this task a settlement, and
        // a task that re-drives that run's still-outstanding assignment, would
        // otherwise recurse without bound (see [`crate::run`]'s `accept`).
        let _ = router;
        self.make_local_progress(reply.result().is_accepted().then_some(envelope), now)
            .await?;
        Ok(reply)
    }

    /// Decides an assignment the task now permits and flushes owed history,
    /// without delivering any owed cross-entity exchange.
    ///
    /// This is the half of [`Self::settle_side_effects`] that touches only the
    /// task's own state and its history sink. It is what a delivered exchange is
    /// allowed to trigger; see [`Self::accept`] for why the drive half is not.
    ///
    /// `accepted` is the exchange the delivery accepted, when it was
    /// accepted. Its one use is [`Self::observe_cancelled_epoch`], which runs
    /// after the requested-cancellation settle, as the settle pass's
    /// terminated-agent step does: a goal the result's own transition decided
    /// (a retirement after its last occurrence), a deadline observed above,
    /// or a decision a crash left unmarked gets its own marker first and
    /// keeps its reason.
    async fn make_local_progress(
        &mut self,
        accepted: Option<&AgentExchangeEnvelope>,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        // This path reports no progress, so neither publish's count is used.
        let _ = self.require_history_headroom(now).await?;
        self.observe_goal_deadline(now).await?;
        self.observe_unclaimed_expiry(now).await?;
        self.settle_requested_cancellation(now).await?;
        if let Some(accepted) = accepted {
            self.observe_cancelled_epoch(accepted, now).await?;
        }
        self.owe_end_reports(now).await?;
        self.settle_dependency_registrations(now).await?;
        self.ask_ended_run(now).await?;
        self.decide_assignment(now).await?;
        let _ = self.flush_history(now).await?;
        self.park_owed_rewakes(now).await?;
        Ok(())
    }

    /// Works out the reports this task owes and has not recorded, and records
    /// them as owed: a settled handoff's result and a settled board claim's,
    /// which an open task can owe too, and, once the task has ended, its
    /// board's terminal notice and each dependent's outcome.
    ///
    /// Most ends record these in their own transition. A goal's exhaustion or
    /// stagnation policy ends a root without recording what its board and its
    /// dependents are owed, and a crash can come between an end and what it
    /// owes. So a settle pass runs this before its drive, and again when the
    /// task has ended by the end of the pass (issue #281). A task that owes
    /// nothing new writes nothing.
    async fn owe_end_reports(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()> {
        self.settle_handoff_resolution(now).await?;
        self.settle_team_claim_resolution(now).await?;
        self.settle_team_terminal_notice(now).await?;
        self.settle_dependent_notifications(now).await
    }

    /// Re-owes the handoff-result exchange a settled handoff still owes its
    /// source run ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// This is the courier half of the resolution machine: the transition
    /// that settled the provenance owed the exchange in its own
    /// compare-and-set, but a crash between that commit and the initiation —
    /// or a lost initiation — must not strand the fenced source forever. The
    /// derivation is pure over durable state, the journal's initiation
    /// record guards the bounded window, and the provenance's
    /// `result_settled` marker quiesces it past that window.
    async fn settle_handoff_resolution(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let would_advance = {
            let state = self.state()?;
            match state.task() {
                None => false,
                Some(task) => task.handoff.as_deref().is_some_and(|handoff| {
                    handoff.is_settled()
                        && !handoff.result_settled
                        && crate::coordination::handoff_result_operation_id(
                            state.scope.tenant(),
                            &handoff.handoff,
                        )
                        .is_ok_and(|operation| !state.journal.has_initiated(&operation))
                }),
            }
        };
        if !would_advance {
            return Ok(());
        }
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| match owed_handoff_result(state, now) {
                Ok(owed) => Ok(owed.into_iter().collect()),
                Err(error) => {
                    let carried = AgentChoreographyError::from(error.clone());
                    rejection = Some(error);
                    Err(carried)
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        Ok(())
    }

    /// Re-owes the claim-result exchange a settled board claim still owes
    /// its team ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The `settle_handoff_resolution` twin: the transition that settled the
    /// claim owed the exchange in its own compare-and-set, but a crash
    /// between that commit and the initiation must not strand the board's
    /// pending entry forever. The derivation is pure over durable state, the
    /// journal's initiation record guards the bounded window, and the
    /// claim's `result_settled` marker quiesces it past that window.
    async fn settle_team_claim_resolution(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let would_advance = {
            let state = self.state()?;
            match state.task() {
                None => false,
                Some(task) => task.team_claim.as_deref().is_some_and(|claim| {
                    claim.is_settled()
                        && !claim.result_settled
                        && crate::coordination::team_claim_result_operation_id(
                            state.scope.tenant(),
                            &claim.claim,
                        )
                        .is_ok_and(|operation| !state.journal.has_initiated(&operation))
                }),
            }
        };
        if !would_advance {
            return Ok(());
        }
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| match owed_team_claim_result(state, now) {
                Ok(owed) => Ok(owed.into_iter().collect()),
                Err(error) => {
                    let carried = AgentChoreographyError::from(error.clone());
                    rejection = Some(error);
                    Err(carried)
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        Ok(())
    }

    /// Re-owes the terminal notice a terminal board-governed task still owes
    /// its team ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The `settle_team_claim_resolution` twin, and the sole owing point for
    /// the terminal transitions that never consult the child reports — goal
    /// budget exhaustion, stagnation, and the human path's exhausted
    /// rejections — as well as the back-fill for a task that terminalized
    /// before this exchange existed. The derivation is pure over durable
    /// state, the journal's initiation record guards the bounded window,
    /// and the task's `team_terminal_notice_settled` marker quiesces it
    /// past that window.
    async fn settle_team_terminal_notice(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let would_advance = {
            let state = self.state()?;
            match state.task() {
                None => false,
                Some(task) => task.team.as_ref().is_some_and(|team| {
                    task.status.is_terminal()
                        && !task.team_terminal_notice_settled
                        && crate::coordination::team_terminal_notice_operation_id(
                            state.scope.tenant(),
                            team,
                            state.scope.task(),
                        )
                        .is_ok_and(|operation| !state.journal.has_initiated(&operation))
                }),
            }
        };
        if !would_advance {
            return Ok(());
        }
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| match owed_team_terminal_notice(state, now) {
                Ok(owed) => Ok(owed.into_iter().collect()),
                Err(error) => {
                    let carried = AgentChoreographyError::from(error.clone());
                    rejection = Some(error);
                    Err(carried)
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        Ok(())
    }

    /// Re-owes the dependency registrations this task's unresolved edges
    /// still owe their upstreams
    /// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The courier half of the registry: the declaring transition owed the
    /// exchange in its own compare-and-set, but a crash between that commit
    /// and the initiation — or an edge persisted before the registry
    /// existed — must not strand the dependent. The derivation is pure over
    /// durable state, the journal guards the bounded window, and the edge's
    /// `registration_settled` marker quiesces it past that window.
    async fn settle_dependency_registrations(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let would_advance = {
            let state = self.state()?;
            match state.task() {
                None => false,
                Some(task) => {
                    !task.status.is_terminal()
                        && task.cancellation.is_none()
                        && task.dependencies.values().any(|edge| {
                            edge.outcome.is_none()
                                && !edge.registration_settled
                                && dependency_registration_operation_id(
                                    state.scope.tenant(),
                                    &edge.dependency,
                                    state.scope.task(),
                                )
                                .is_ok_and(|operation| !state.journal.has_initiated(&operation))
                        })
                }
            }
        };
        if !would_advance {
            return Ok(());
        }
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| {
                match owed_dependency_registrations(state, now) {
                    Ok(owed) => Ok(owed),
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        Ok(())
    }

    /// Re-owes the outcome notifications a terminal task still owes its
    /// registered dependents
    /// ([specification 9.2](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The courier half of the notification: every terminal transition owes
    /// the exchanges through [`owed_child_reports`] in its own
    /// compare-and-set, but the goal-budget and stagnation terminals commit
    /// inside transitions that predate the registry's consult — and any
    /// crash between a terminal commit and the initiation lands here. The
    /// registry entry's `outcome_settled` marker quiesces the derivation
    /// past the journal's bounded window.
    ///
    /// It is also where a notification the terminal transition had no journal
    /// headroom for is finally owed: the pass first withdraws the forward-edge
    /// registrations the terminal task can no longer act on, which is what
    /// frees the slots for it.
    async fn settle_dependent_notifications(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let would_advance = {
            let state = self.state()?;
            match state.task() {
                None => false,
                Some(task) => {
                    task.status.is_terminal()
                        && task.dependents.values().any(|record| {
                            !record.outcome_settled
                                && dependency_outcome_operation_id(
                                    state.scope.tenant(),
                                    state.scope.task(),
                                    &record.dependent,
                                )
                                .is_ok_and(|operation| !state.journal.has_initiated(&operation))
                        })
                }
            }
        };
        if !would_advance {
            return Ok(());
        }
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| {
                // A task that terminalized under a binary predating the
                // withdrawal — or one whose registrations were still owed when
                // it terminalized — reclaims their slots here, before the
                // budget is measured.
                withdraw_moot_registrations(state);
                match owed_dependent_outcomes(state, now, owed_exchange_budget(state, 0)) {
                    Ok(owed) => Ok(owed),
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        Ok(())
    }

    /// Expires the goal contract when its own deadline has passed
    /// ([specification 8.1](../../../docs/plans/rakka-agent/spec.md)): the
    /// settle pass is the goal entry point that always commits, so a passed
    /// deadline lands durably here even when no command arrives — a command's
    /// own observation would be discarded with the command's refusal.
    ///
    /// The write is skipped entirely while nothing would flip, so a sweep over
    /// a healthy goal burns no revision.
    async fn observe_goal_deadline(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()> {
        let would_expire = self
            .state()?
            .task()
            .and_then(|task| task.goal_state.as_deref())
            .is_some_and(|goal| {
                !goal.status().is_terminal()
                    && goal
                        .spec()
                        .spec()
                        .deadline
                        .is_some_and(|deadline| now.as_millis() >= deadline.as_millis())
            });
        if !would_expire {
            return Ok(());
        }
        let operation_id = AgentOperationId::new(
            AgentOperationKind::Command,
            [
                self.scope.tenant().as_str(),
                self.scope.task().as_str(),
                "goal-deadline",
            ],
        )?;
        let goal_before = self.goal_contract_status();
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| {
                let observe = |state: &mut AgentTaskState| -> AgentTaskResult<()> {
                    let task = state.task_mut()?;
                    let Some(goal) = task.goal_state.as_deref_mut() else {
                        return Ok(());
                    };
                    if goal.observe_deadline(now).is_none() {
                        return Ok(());
                    }
                    if let Some(controller) = task.wake_controller.as_mut() {
                        controller.retire_by_policy();
                    }
                    state.updated_at = now;
                    record_wake_history(
                        state,
                        AgentTaskHistoryKind::GoalDecided,
                        &operation_id,
                        "expired deadline-expired".to_string(),
                        now,
                    );
                    Ok(())
                };
                match observe(state) {
                    Ok(()) => Ok(Vec::new()),
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        self.record_goal_status_transition(goal_before);
        Ok(())
    }

    /// Expires a board-governed task that has waited unclaimed past its
    /// definition's horizon ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)),
    /// observed lazily like every board expiry — no timer ever fires. The
    /// request rides the cancellation machinery whole: with no claim, no
    /// assignment, and no children, the marker finalizes in the same
    /// transition, the terminal report reaches a delegating parent, and the
    /// locked escrow settles home.
    ///
    /// The write is skipped entirely while nothing would expire, so a sweep
    /// over a healthy task burns no revision.
    async fn observe_unclaimed_expiry(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()> {
        let would_expire = {
            let state = self.state()?;
            let updated_at = state.updated_at;
            state
                .task()
                .is_some_and(|task| task_unclaimed_expired(task, updated_at, now))
        };
        if !would_expire {
            return Ok(());
        }
        let operation_id = AgentOperationId::new(
            AgentOperationKind::Command,
            [
                self.scope.tenant().as_str(),
                self.scope.task().as_str(),
                "unclaimed-expiry",
            ],
        )?;
        let goal_before = self.goal_contract_status();
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| {
                let step =
                    |state: &mut AgentTaskState| -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
                        let updated_at = state.updated_at;
                        let Some(task) = state.task.as_ref() else {
                            return Ok(Vec::new());
                        };
                        if !task_unclaimed_expired(task, updated_at, now) {
                            return Ok(Vec::new());
                        }
                        request_task_cancellation(
                            state,
                            &operation_id,
                            AgentTaskTerminalReason::CancellationRequested {
                                reason: "unclaimed-expired".to_string(),
                            },
                            now,
                        )
                    };
                match step(state) {
                    Ok(owed) => Ok(owed),
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        self.record_goal_status_transition(goal_before);
        Ok(())
    }

    /// Cancels a task whose agent is terminated (issue #231), observed on the
    /// settle pass the way [`Self::observe_unclaimed_expiry`] observes a
    /// board horizon: nothing tells the task, so the task reads its agent.
    ///
    /// The agent is the one [`task_lifecycle_agent`] names, read from durable
    /// state with [`load_agent_entity_state`] before the transition. Only a
    /// `Terminated` agent ends the task; a suspended one, or one that was
    /// never instantiated, does not. The request rides the cancellation
    /// machinery whole ([`request_task_cancellation`]): the marker carries
    /// `CancellationRequested { reason: "agent-terminated" }`, an accepted
    /// run is owed its run-cancel under that reason, and the task finalizes
    /// `Cancelled` once its escrow closes. It runs after
    /// [`Self::settle_requested_cancellation`], so a goal decision that is
    /// recorded but not yet marked gets its own marker first and keeps its
    /// reason.
    ///
    /// A task that awaits assignment is left to the assignment decision later
    /// in the same pass ([`Self::decide_assignment`]). That decision reads the
    /// same agent, the task's assignee, and a terminated one requests the same
    /// cancellation under the same operation id, so the pass reads the agent
    /// once. A failed read there fails the pass, as it always has for a task
    /// that awaits assignment.
    ///
    /// A failed read skips the step for this pass, with a warning: the settle
    /// pass read no agent for an assigned task before this step, and an
    /// outage of the agents store must not start failing it. The next pass
    /// reads again.
    ///
    /// A task whose agent is not terminated costs one read and no write.
    /// Nothing is read for a task the step does not apply to, one whose
    /// marker is set included, so a sweep over a cancelling task burns no
    /// revision. The step runs on the settle pass only — a command's or a
    /// sweep's — and not on the local progress a delivered exchange makes,
    /// so it adds no agent read to a delivery. A delivery whose local
    /// progress decides an assignment reads the assignee's readiness, as it
    /// always has. Besides that read, the one delivery that reads an agent's
    /// lifecycle is a continuous root's acceptance of a cancelled epoch's
    /// result, whose epoch agent [`Self::observe_cancelled_epoch`] reads.
    ///
    /// A continuous root's own agent is read here when the root is
    /// agent-owned, on every settle, a wake's included. A control root is
    /// not agent-owned, so this step reads none for it; its epoch agent is
    /// read by [`Self::observe_idle_continuous_root`] while no epoch runs.
    async fn observe_agent_termination(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let Some(agent) = self
            .state()?
            .task()
            .filter(|task| !task.awaits_assignment())
            .and_then(task_lifecycle_agent)
        else {
            return Ok(());
        };
        let terminated = self
            .agent_terminated(
                &agent,
                "the settle pass could not read the task's agent; it skips the \
                 terminated-agent check until the next pass",
            )
            .await?;
        if terminated != Some(true) {
            return Ok(());
        }
        self.request_agent_terminated_cancellation(&agent, task_lifecycle_agent, now)
            .await
    }

    /// Cancels an idle continuous root whose epoch agent is terminated
    /// (issue #236), on the settle pass. A root that admits no epoch, being
    /// paused, `Proposed`, or never woken again, receives no cancelled epoch
    /// result, so [`Self::observe_cancelled_epoch`] never runs for it; this
    /// step ends it on its next settle pass, which a host's sweep runs.
    ///
    /// It reads [`idle_continuous_epoch_agent`]'s agent: the epoch spec's
    /// assignee, while no epoch runs and unless it is the root's own agent,
    /// which [`Self::observe_agent_termination`] reads just before. So a
    /// wake that admits an epoch, or coalesces or pends behind a running
    /// one, reads nothing, because its command's settle finds an epoch
    /// active. A wake that commits while none runs, one a paused gate holds
    /// say, reads once there. A terminated agent
    /// requests the root's cancellation under the same operation id and
    /// reason as the other steps, and the request retires the wake gate.
    ///
    /// It runs after [`Self::settle_requested_cancellation`], so a goal
    /// decision recorded first keeps its reason. A failed read skips the
    /// step for this pass, with a warning, and the next pass reads again. An
    /// idle root whose agent is active costs one read and no write. The gate
    /// the request retires is not counted on the goal-lifecycle metric, as
    /// no request the settle pass makes is. The step runs on the settle pass
    /// only, never on a delivery's local progress.
    async fn observe_idle_continuous_root(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let Some(agent) = self.state()?.task().and_then(idle_continuous_epoch_agent) else {
            return Ok(());
        };
        let terminated = self
            .agent_terminated(
                &agent,
                "the settle pass could not read the idle continuous root's epoch agent; it \
                 skips the terminated-agent check until the next pass",
            )
            .await?;
        if terminated != Some(true) {
            return Ok(());
        }
        self.request_agent_terminated_cancellation(&agent, idle_continuous_epoch_agent, now)
            .await
    }

    /// Cancels a continuous root whose epoch agent is terminated (issue
    /// #231), observed when the root accepts an epoch's result that reports
    /// `Cancelled`. An epoch of a terminated agent is cancelled by its own
    /// assignment decision, so that result is how the root learns of it.
    ///
    /// Wakes stay read-free while an epoch runs. An admission reads no agent,
    /// and a control root's settle pass reads its epoch agent only while no
    /// epoch runs ([`Self::observe_idle_continuous_root`], issue #236). So
    /// every wake before the root's first idle settle or its acceptance of
    /// the first cancelled result admits an epoch as before. That includes
    /// an occurrence coalesced behind the active epoch, which the result's
    /// own release promotes before this step runs. Each such epoch is created for
    /// the terminated agent and cancels itself before it dispatches anything,
    /// and its result brings the root here. The root reads its epoch spec's
    /// assignee ([`continuous_epoch_agent`]) with
    /// [`load_agent_entity_state`]. A terminated one requests the root's
    /// cancellation under the settle step's operation id and reason, and the
    /// request retires the wake gate ([`close_admission_on_cancellation`]),
    /// so from then on no wake admits an epoch. A suspended agent, or one
    /// that was never instantiated, does not end the goal, and the goal goes
    /// on.
    ///
    /// A root whose gate admits nothing, because it is suspended or its
    /// triggers have stopped, receives no cancelled result, so this step
    /// never runs for it. Such a root is idle, and its settle pass ends it
    /// ([`Self::observe_idle_continuous_root`]).
    ///
    /// It runs on the delivery's local progress
    /// ([`Self::make_local_progress`]), after the exchange's own transition
    /// commits, and only for an accepted epoch result that reports
    /// `Cancelled`, so a completed or a failed epoch costs no read. It runs
    /// after the requested-cancellation settle, so a goal that the result's
    /// own transition decided (a retirement after its last occurrence, say)
    /// is marked first and keeps its reason, and the root reads nothing. The
    /// gate the request retires is counted on the goal-lifecycle metric, as
    /// the gate a cancel requested by a delivered exchange retires is.
    ///
    /// A replayed delivery reads too, unless the root is already marked: a
    /// crash between the result's commit and the read leaves the result
    /// unanswered, and its epoch delivers it again. The root is idle then
    /// unless the result's own release promoted an occurrence coalesced
    /// behind its epoch, or another epoch runs under `Parallel`. An idle
    /// root's next settle pass reads the agent as well
    /// ([`Self::observe_idle_continuous_root`]); a root that is not idle
    /// waits for the next cancelled result. Until one of them reads, a wake
    /// still admits an epoch, which ends the same way.
    ///
    /// A root whose gate is retired or expired reads nothing here
    /// ([`continuous_epoch_agent`]): no epoch can be admitted again, so a
    /// straggler's cancelled result does not by itself cancel a goal its
    /// criteria decided. When that result is the last budget out on an
    /// agent-owned root's ledger, the decided goal ends the root
    /// ([`goal_decision_ending_root`], issue #273).
    ///
    /// A failed read skips the step, with a warning, as the settle pass's
    /// [`Self::observe_agent_termination`] does: the result's settlement has
    /// committed, and an outage of the agents store must not fail its
    /// delivery. The next cancelled epoch's result reads again.
    async fn observe_cancelled_epoch(
        &mut self,
        accepted: &AgentExchangeEnvelope,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        if accepted.kind() != AgentExchangeKind::EpochResult {
            return Ok(());
        }
        let cancelled = decode_epoch_result(accepted.payload())
            .is_ok_and(|(result, _)| result.status == AgentTaskStatus::Cancelled);
        if !cancelled {
            return Ok(());
        }
        let Some(agent) = self.state()?.task().and_then(continuous_epoch_agent) else {
            return Ok(());
        };
        let terminated = self
            .agent_terminated(
                &agent,
                "the root could not read its epoch agent on accepting a cancelled epoch's \
                 result; it skips the terminated-agent check until the next cancelled epoch",
            )
            .await?;
        if terminated != Some(true) {
            return Ok(());
        }
        // The request retires the wake gate. It is counted, as the cancel a
        // delivered `DelegationCancel` requests is: this one, too, comes in
        // with an exchange.
        let lifecycle_before = self.goal_lifecycle_status();
        self.request_agent_terminated_cancellation(&agent, continuous_epoch_agent, now)
            .await?;
        self.record_lifecycle_transition(lifecycle_before);
        Ok(())
    }

    /// Whether `agent` is terminated, read from durable state with
    /// [`load_agent_entity_state`] (issue #231): the read of
    /// [`Self::observe_agent_termination`] and [`Self::observe_cancelled_epoch`]
    /// alike. An agent that was never instantiated is not terminated.
    ///
    /// `None` when the read failed. The step that asked then skips, and
    /// `skipped` is the warning it logs: neither the settle pass of an
    /// assigned task nor a delivery's local progress read an agent's
    /// lifecycle before issue #231, so an outage of the agents store must not
    /// start failing either. The warning carries the error's code and no
    /// tenant, task or agent id, as the crate's other warnings keep
    /// application identity out of logs: a host exports them, and it fires on
    /// every pass of every open task while the store fails.
    async fn agent_terminated(
        &self,
        agent: &AgentId,
        skipped: &str,
    ) -> AgentTaskResult<Option<bool>> {
        let agent_scope = AgentScope::new(self.scope.tenant().clone(), agent.clone())?;
        match load_agent_entity_state(&self.agents, &agent_scope, &self.policy).await {
            Ok(state) => Ok(Some(state.is_some_and(|state| {
                state.status() == AgentLifecycleStatus::Terminated
            }))),
            Err(error) => {
                tracing::warn!(code = error.code(), "{skipped}");
                Ok(None)
            }
        }
    }

    /// Requests the task's own cancellation because `agent` is terminated
    /// (issue #231): the commit of [`Self::observe_agent_termination`] and
    /// [`Self::observe_cancelled_epoch`] alike, under the derived
    /// [`agent_terminated_operation_id`] and the reason `agent-terminated`.
    ///
    /// The agent was read outside the transition, so `names` — the pure step
    /// that chose it — is asked again inside the commit: a task that no
    /// longer names that agent, because it ended, was marked, or moved on
    /// meanwhile, commits nothing.
    async fn request_agent_terminated_cancellation(
        &mut self,
        agent: &AgentId,
        names: fn(&AgentTask) -> Option<AgentId>,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let operation_id = agent_terminated_operation_id(&self.scope)?;
        let goal_before = self.goal_contract_status();
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| {
                let step =
                    |state: &mut AgentTaskState| -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
                        let Some(task) = state.task.as_ref() else {
                            return Ok(Vec::new());
                        };
                        if names(task).as_ref() != Some(agent) {
                            return Ok(Vec::new());
                        }
                        request_task_cancellation(
                            state,
                            &operation_id,
                            AgentTaskTerminalReason::CancellationRequested {
                                reason: AGENT_TERMINATED_CODE.to_string(),
                            },
                            now,
                        )
                    };
                match step(state) {
                    Ok(owed) => Ok(owed),
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        self.record_goal_status_transition(goal_before);
        Ok(())
    }

    /// Advances a requested cancellation from the settle pass
    /// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)): the
    /// settle pass is the goal entry point that always commits, so a terminal
    /// goal decision that ends the root task lands on it here even when no
    /// command arrives, the run-cancel a crash may have raced is re-owed under
    /// its derived operation id, and a closed ledger finalizes the marker. One
    /// chokepoint, so every goal-decision ingress — the operator command, the
    /// evaluation door, the deadline observation above — propagates
    /// identically without owning any of it.
    ///
    /// A decision in the cancel or expiry family always ends the root. Any
    /// other decision ends an agent-owned root that nothing else would end:
    /// a finite one that holds no assignment (issue #254), or a continuous
    /// one with nothing out on its ledger (issue #273).
    /// [`goal_decision_ending_root`] decides all three. The marker's reason is
    /// `goal-<code>` either way, and the goal keeps its own decision.
    ///
    /// A handoff the decision stranded is released before that rule is asked
    /// (issue #274, [`handoff_stranded_by_goal`]). Such a task holds no
    /// assignment, so the rule would cancel a finite one whose run can still
    /// finish it; the release gives the task its assignment back.
    ///
    /// The write is skipped entirely while nothing would advance, so a sweep
    /// over a healthy task burns no revision.
    async fn settle_requested_cancellation(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<()> {
        let would_advance = {
            let state = self.state()?;
            match state.task() {
                None => false,
                Some(task) if task.status.is_terminal() => false,
                Some(task) => match task.cancellation.as_deref() {
                    None => {
                        handoff_stranded_by_goal(task) || goal_decision_ending_root(task).is_some()
                    }
                    Some(_) => {
                        let owes_run_cancel = task.assignment.as_ref().is_some_and(|assignment| {
                            assignment.status == AgentAssignmentStatus::Accepted
                                && run_cancel_operation_id(&state.scope, assignment.generation)
                                    .is_ok_and(|operation| !state.journal.has_initiated(&operation))
                        });
                        owes_run_cancel || task.escrow.outstanding().count() == 0
                    }
                },
            }
        };
        if !would_advance {
            return Ok(());
        }
        let operation_id = AgentOperationId::new(
            AgentOperationKind::Command,
            [
                self.scope.tenant().as_str(),
                self.scope.task().as_str(),
                "goal-cancellation",
            ],
        )?;
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| {
                let step =
                    |state: &mut AgentTaskState| -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
                        let Some(task) = state.task.as_ref() else {
                            return Ok(Vec::new());
                        };
                        if task.status.is_terminal() {
                            return Ok(Vec::new());
                        }
                        if task.cancellation.is_none() {
                            if handoff_stranded_by_goal(task) {
                                return resolve_handoff_refusal(
                                    state,
                                    HANDOFF_GOAL_DECIDED_CODE,
                                    now,
                                );
                            }
                            let Some(code) = goal_decision_ending_root(task) else {
                                return Ok(Vec::new());
                            };
                            return request_task_cancellation(
                                state,
                                &operation_id,
                                AgentTaskTerminalReason::CancellationRequested {
                                    reason: format!("goal-{code}"),
                                },
                                now,
                            );
                        }
                        let mut owed: Vec<AgentExchangeEnvelope> =
                            owed_run_cancel(state, now)?.into_iter().collect();
                        owed.extend(finalize_task_cancellation(state, &operation_id, now)?);
                        Ok(owed)
                    };
                match step(state) {
                    Ok(owed) => Ok(owed),
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        Ok(())
    }

    /// Flushes whatever history the task owes, and fails closed if the outbox
    /// still cannot hold what the next transition may record.
    ///
    /// Returns how many rows it published, 0 when the outbox had room, so a
    /// settle pass can count them (issue #272).
    async fn require_history_headroom(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<PublishedRows> {
        if self.state()?.history_headroom() >= AGENT_TASK_MAX_HISTORY_PER_TRANSITION {
            return Ok(PublishedRows::default());
        }

        // The outbox is backed up, so try to drain it before refusing.
        let flushed = self.flush_history(now).await?;

        let state = self.state()?;
        if state.history_headroom() >= AGENT_TASK_MAX_HISTORY_PER_TRANSITION {
            return Ok(flushed);
        }
        Err(AgentTaskError::HistoryBacklog {
            pending: state.pending_history().len(),
            maximum: AGENT_TASK_PENDING_HISTORY_CAPACITY,
        })
    }

    /// Decides the assignment when the task awaits one, drives the exchanges
    /// the task owes, and publishes the task's history before the drive and
    /// again at its end. A pass that succeeds returns with nothing left to
    /// publish, and `history_flushed` counts every row it published.
    ///
    /// A pass that ends the task, or finds it ended, also sends what the end
    /// owes, each exchange once (issue #281). What a later step comes to owe
    /// on an open task waits for the next pass. [`AgentTaskProgress`] says when
    /// a host may stop settling a task that has ended.
    ///
    /// It is safe to call at any time and from any node: the pass
    /// re-materializes the durable record first, so every step reads what it
    /// needs from durable state — not from this facade's cache — and calling
    /// it after a transition, after recovery, or on a timer are the same
    /// operation.
    pub async fn settle_side_effects(
        &mut self,
        router: &AgentExchangeRouter,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentTaskProgress> {
        // Re-materialized unconditionally, not merely healed: a task has two
        // writers by construction — every wire command reaches it through
        // the A2A service's *own* store handle. The command path survives a
        // stale cache because its compare-and-set loses, drops the record,
        // and the retry re-reads — but a sweep that decides it owes nothing
        // from a stale cache performs zero writes, never conflicts, and so
        // would never re-read, leaving an owed decision stalled on an
        // otherwise idle task until an unrelated command happened to lose a
        // race. The durable-outbox re-drive guarantee is only as good as
        // this read.
        self.recover(now).await?;
        // The settle pass commits transitions of its own — an assignment
        // decision here, a settlement inside the drive — so it stands behind
        // the same headroom fence as every command and exchange: a backlog is
        // refused (after an attempt to drain it) rather than pushed past the
        // pending-history bound.
        let fenced = self.require_history_headroom(now).await?;
        self.observe_goal_deadline(now).await?;
        self.observe_unclaimed_expiry(now).await?;
        // After the requested-cancellation settle, so a goal decision that
        // is recorded but not yet marked — a passed deadline observed just
        // above, a recorded evaluation, a crash between the two — gets its
        // own marker first and keeps its reason.
        self.settle_requested_cancellation(now).await?;
        self.observe_agent_termination(now).await?;
        // After the requested-cancellation settle too, for the same reason.
        self.observe_idle_continuous_root(now).await?;
        self.owe_end_reports(now).await?;
        self.settle_dependency_registrations(now).await?;
        // After the steps that read a requested cancellation and a terminated
        // agent, so each of those keeps its own reason (issue #254).
        self.ask_ended_run(now).await?;
        let assigned = self.decide_assignment(now).await?;
        let mut flushed = fenced + self.flush_history(now).await?;
        let mut rewakes_parked = self.park_owed_rewakes(now).await?;
        let owed = self.host.outstanding()?;
        let tried: BTreeSet<AgentOperationId> = owed
            .iter()
            .map(|envelope| envelope.operation_id().clone())
            .collect();
        let mut report = self.drive_owed(router, owed, now).await?;
        // After the drive, which settles the replies (issues #246, #248).
        let (_settled, parked) = self.settle_owed_epoch_ends(now).await?;
        rewakes_parked += parked;
        // After the drive too, so an answer it fetched is acted on at once.
        flushed += self.act_on_ended_run(now).await?;
        // The drive's settlements, the epoch ends and the act all commit after
        // the publish above, and any of them may end the task. The pass
        // publishes once more, so it returns with nothing left to publish. It
        // does so before it sends anything, so a send that fails leaves the
        // end's rows published (issues #254, #272).
        flushed += self.flush_history(now).await?;
        // Any of those three may have ended the task after the drive, and a
        // host that sees a task ended may never settle it again. So the pass
        // also sends what the end owes (issue #281): only what it has not
        // tried yet, so one that just failed waits for the next pass. One more
        // round is enough, because an ended task cannot end again. An open
        // task's new debts wait for its next pass.
        if self
            .state()?
            .status()
            .is_some_and(AgentTaskStatus::is_terminal)
        {
            self.owe_end_reports(now).await?;
            let mut owed = self.host.outstanding()?;
            owed.retain(|envelope| !tried.contains(envelope.operation_id()));
            if !owed.is_empty() {
                let more = self.drive_owed(router, owed, now).await?;
                report.settled += more.settled;
                report.failed += more.failed;
                report.unsettleable.extend(more.unsettleable);
                flushed += self.flush_history(now).await?;
            }
        }
        Ok(AgentTaskProgress {
            assigned,
            history_flushed: flushed.0,
            settled: report.settled,
            failed: report.failed,
            unsettleable: report.unsettleable.len(),
            outstanding: self.host.outstanding()?.len(),
            rewakes_parked,
        })
    }

    /// Sends `owed` once, settles the replies, and counts what they changed.
    async fn drive_owed(
        &mut self,
        router: &AgentExchangeRouter,
        owed: Vec<AgentExchangeEnvelope>,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<AgentExchangeDriveReport> {
        let resolved_before = self.dependency_outcome_totals();
        // Settling a reply commits too (issue #225: #223's review found this
        // one missed). A drive that fails part-way leaves the cache at its
        // last commit, or drops it, so the comparison runs either way.
        let timer = AgentSegmentTimer::start(now);
        let wait_before = self.read_wake_wait();
        // Boxed: a settle pass sends in two places, and each would otherwise
        // hold a drive's whole future in the pass's own (issue #162).
        let report = Box::pin(drive_exchanges(&mut self.host, router, owed, now)).await;
        self.close_wake_wait(wait_before, None, timer, now);
        let report = report?;
        self.record_dependency_outcomes(resolved_before);
        record_unsettleable_exchanges(self.metrics.as_ref(), &report.unsettleable);
        Ok(report)
    }

    /// Settles the epoch ends this root owes because a refusal left them open
    /// ([`owed_epoch_ends`]): a creation its target refused (issue #246), as a
    /// failed epoch that consumed nothing, recording `creation-refused <wake>
    /// <code>` and counting toward the failure streak; and a result this root
    /// refused for its record's size before issue #248, as a cancelled epoch
    /// charged its whole allocation, recording `result-refused <wake>
    /// task-state-too-large`. Each releases its occurrence and returns its
    /// escrow.
    ///
    /// It runs after the reply drive, the only path that settles a reply, so
    /// a refusal this pass's drive settled is found too. A root with nothing
    /// to settle writes nothing. Returns how many epoch ends it settled and
    /// how many re-wakes it then parked.
    async fn settle_owed_epoch_ends(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<(usize, usize)> {
        let owed_ends = owed_epoch_ends(self.state()?);
        if owed_ends.is_empty() {
            return Ok((0, 0));
        }
        let admitted_before = self.wake_admitted_total();
        let lifecycle_before = self.goal_lifecycle_status();
        let goal_before = self.goal_contract_status();
        let mut settled = Vec::new();
        self.initiate_observing_wait(now, |state| {
            let (ends, owed) = settle_owed_epoch_ends_in(state, &owed_ends, now)?;
            settled = ends;
            Ok(owed)
        })
        .await?;
        // A settlement can promote a parked occurrence into the place it
        // frees (issue #297), escalate the goal into suspension, or observe
        // its expiry, and the gate's projection can move the goal contract:
        // each is counted from the transition that commits it, as on an
        // epoch's result.
        self.record_admitted_epochs(admitted_before);
        self.record_lifecycle_transition(lifecycle_before);
        self.record_goal_status_transition(goal_before);
        for end in &settled {
            record_agent_domain_counter(
                self.metrics.as_ref(),
                METRIC_AGENT_EPOCHS,
                1,
                &[("outcome", end.metric_label)],
            )
            .ok();
            tracing::warn!(code = end.code.as_str(), "{}", end.warning);
        }
        // A failed epoch owes a backoff re-wake, recorded unparked by the
        // settlement just committed; the pass parked its re-wakes before the
        // drive, so it parks this one now.
        let parked = if settled.is_empty() {
            0
        } else {
            self.park_owed_rewakes(now).await?
        };
        Ok((settled.len(), parked))
    }

    /// Asks the task's run how it ended, once the task's own record proves it
    /// has ([`ended_run`]), and only once per run (issue #254).
    ///
    /// It runs on the settle pass and in the local progress of a delivered
    /// exchange, because the exchange that closes the ledger, the run's
    /// budget return, is delivered. A task whose run is live, or that asked
    /// already, writes nothing.
    ///
    /// [`ended_run`]: ended_run::ended_run
    async fn ask_ended_run(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()> {
        if owed_run_outcome_ask(self.state()?, now)?.is_none() {
            return Ok(());
        }
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| match owed_run_outcome_ask(state, now) {
                Ok(owed) => Ok(owed.into_iter().collect()),
                Err(error) => {
                    let carried = AgentChoreographyError::from(error.clone());
                    rejection = Some(error);
                    Err(carried)
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        Ok(())
    }

    /// Acts on what the task's ended run answered: ends the task, or lets the
    /// run go, because the goal waits for budget or because another run is to
    /// replace it ([`settle_ended_run`], issue #254). This pass assigns no new
    /// run; a later one does.
    ///
    /// It runs after the reply drive, the only path that settles an answer,
    /// and reads the journal, so an answer settled by an earlier pass and not
    /// acted on is found too. A task with nothing to act on writes nothing.
    ///
    /// Returns how many rows its headroom fence published, for the pass to
    /// count; the pass's last publish carries what the act itself records.
    async fn act_on_ended_run(
        &mut self,
        now: AgentTimestampMillis,
    ) -> AgentTaskResult<PublishedRows> {
        if !owes_run_end(self.state()?) {
            return Ok(PublishedRows::default());
        }
        // The drive may have recorded history since the pass checked.
        let fenced = self.require_history_headroom(now).await?;
        let goal_before = self.goal_contract_status();
        let mut rejection = None;
        let committed = self
            .initiate_observing_wait(now, |state| match settle_ended_run(state, now) {
                Ok(owed) => Ok(owed),
                Err(error) => {
                    let carried = AgentChoreographyError::from(error.clone());
                    rejection = Some(error);
                    Err(carried)
                }
            })
            .await;
        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        self.record_goal_status_transition(goal_before);
        Ok(fenced)
    }

    /// Parks the controller-originated re-wakes the controller owes, when a
    /// wake-timer parker is wired.
    ///
    /// The transition that owed a re-wake recorded it unparked; this pass
    /// parks the derived retry occurrence idempotently and then marks the
    /// slot parked in its own small transition. A crash between the two
    /// re-parks the identical entry — answered as a duplicate — and marks;
    /// a schedule update in between leaves one fenced orphan entry, which a
    /// later delivery answers as fenced and the store marks terminal.
    async fn park_owed_rewakes(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<usize> {
        let Some(parker) = self.rewake_parker.clone() else {
            return Ok(0);
        };
        let owed: Vec<(crate::wake::AgentWakeRewakeCause, AgentTimestampMillis, u64)> = {
            let state = self.state()?;
            let Some(task) = state.task() else {
                return Ok(0);
            };
            let Some(controller) = task.wake_controller.as_ref() else {
                return Ok(0);
            };
            if !controller.lifecycle().rewakes().owes_parking() {
                return Ok(0);
            }
            let rewakes = controller.lifecycle().rewakes();
            [
                (crate::wake::AgentWakeRewakeCause::Backoff, rewakes.backoff),
                (
                    crate::wake::AgentWakeRewakeCause::WindowTurn,
                    rewakes.window_turn,
                ),
            ]
            .into_iter()
            .filter_map(|(cause, slot)| {
                slot.filter(|slot| !slot.parked)
                    .map(|slot| (cause, slot.due_at, slot.attempt))
            })
            .collect()
        };

        let (goal, schedule_revision, policy_revision) = {
            let state = self.state()?;
            let task = state.task().expect("checked above");
            let spec = task
                .goal_mode
                .continuous()
                .expect("a controller exists only on a continuous task");
            (
                task.goal.clone().expect("a continuous task binds its goal"),
                spec.schedule_revision,
                spec.wake_policy.revision(),
            )
        };

        let mut parked = 0;
        for (cause, due_at, attempt) in owed {
            let binding = AgentWakeBinding::new(
                self.scope.tenant().clone(),
                goal.clone(),
                schedule_revision,
                crate::wake::AgentWakeOccurrence::Retry {
                    due_at,
                    cause,
                    attempt,
                },
                crate::wake::AgentWakeTriggerKind::Controller,
                now,
                policy_revision,
            )?;
            let entry = crate::wake_timers::AgentWakeTimerEntry::new(
                binding,
                self.scope.task().clone(),
                now,
            );
            parker
                .park(entry)
                .await
                .map_err(AgentTaskError::WakeTimer)?;
            self.initiate_observing_wait(now, |state| {
                if let Some(controller) = state
                    .task
                    .as_mut()
                    .and_then(|task| task.wake_controller.as_mut())
                {
                    controller.mark_rewake_parked(cause, due_at, attempt);
                }
                state.updated_at = now;
                Ok(Vec::new())
            })
            .await?;
            parked += 1;
        }
        Ok(parked)
    }

    /// Reads the agent's durable admission state and, if the task awaits one,
    /// decides its assignment.
    ///
    /// This is the recovery path: a task whose earlier decision was refused —
    /// because its agent was suspended, or did not exist yet — is decided here
    /// when that changes, with no new command and no lost work.
    ///
    /// It is also where a task that awaits assignment is cancelled once its
    /// agent is terminated (issue #231). The skip below never holds such a
    /// task back, even under a refusal of that agent an earlier build
    /// recorded, because [`pending_assignment_refusal`] reports none for it.
    ///
    /// And it is where a task the deployment's work gate held is asked again
    /// (issue #305): while the gate holds under the same code the skip below
    /// writes nothing, and when it answers "start" this pass assigns the task.
    /// A gate that gives no usable answer decides nothing here: this step
    /// writes nothing and answers `false`, so the settle pass, and an
    /// exchange delivery's local progress, carry on past it.
    async fn decide_assignment(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<bool> {
        let Some((assignee, definition, question)) = self.pending_assignment()? else {
            return Ok(false);
        };
        let readiness = self.read_readiness(&assignee, &definition, now).await?;
        let work = if question.could_matter(&readiness) {
            self.ask_work_gate(&readiness.agent, question.origin, now)
                .await
        } else {
            AgentWorkAnswer::NotAsked
        };
        if work.is_fault() {
            // A work-gate fault decides nothing and is no error of the pass
            // (issue #305): nothing is recorded or cleared, every later step
            // runs, and the next pass asks again.
            return Ok(false);
        }
        if self.state()?.task().is_some_and(|task| {
            pending_assignment_refusal(task, &readiness, &work).is_some_and(|(reason, detail)| {
                assignment_refusal_is_current(
                    task,
                    &readiness.agent,
                    reason,
                    &bounded_detail(detail),
                )
            })
        }) {
            // Deciding would record nothing new, so the pass skips the write:
            // a settle sweep over a still-refused task must not burn a
            // revision per pass.
            return Ok(false);
        }

        let mut assigned = false;
        let mut rejection = None;
        // A settle-pass refusal may consult the goal's exhaustion policy, so
        // this commit path counts goal-status flips exactly as the command
        // path does.
        let goal_before = self.goal_contract_status();
        let committed = self
            .initiate_observing_wait(now, |state| {
                match decide_assignment(state, &readiness, &work, now) {
                    Ok(envelopes) => {
                        // The decision may instead have exhausted the task's
                        // assignments and owed its terminal reports; only a
                        // run-creation command counts as an assignment made.
                        assigned = envelopes
                            .iter()
                            .any(|envelope| envelope.kind() == AgentExchangeKind::Assignment);
                        Ok(envelopes)
                    }
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;

        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        self.record_goal_status_transition(goal_before);
        Ok(assigned)
    }

    /// Appends the history the task owes its sink, then drops the entries the
    /// sink durably accepted.
    ///
    /// A crash between the append and the clearing re-drives the append, which is
    /// idempotent on the entry's sequence; a crash before the append leaves the
    /// entry owed in durable state. Neither loses an entry, and neither writes one
    /// twice.
    async fn flush_history(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<PublishedRows> {
        let pending = self.state()?.pending_history().to_vec();
        if pending.is_empty() {
            return Ok(PublishedRows::default());
        }

        let mut flushed = Vec::with_capacity(pending.len());
        for entry in &pending {
            self.history.append(&self.scope, entry).await?;
            flushed.push(entry.sequence);
        }

        self.initiate_observing_wait(now, |state| {
            state.clear_flushed_history(&flushed);
            Ok(Vec::new())
        })
        .await?;
        Ok(PublishedRows(flushed.len()))
    }

    /// The agent and definition a pending assignment decision reads, with
    /// what the deployment's work gate would be asked about it.
    fn pending_assignment(
        &self,
    ) -> AgentTaskResult<Option<(AgentId, AgentTaskDefinition, WorkQuestion)>> {
        let Some(task) = self.state()?.task() else {
            return Ok(None);
        };
        if !task.awaits_assignment() {
            return Ok(None);
        }
        Ok(task.assignee.clone().map(|assignee| {
            (
                assignee,
                task.definition.clone(),
                WorkQuestion::about_task(task),
            )
        }))
    }

    /// Runs one bounded command transition and records its resolved operation id
    /// in the same compare-and-set.
    ///
    /// A rejected transition never reaches the store, so it leaves no trace in
    /// the operation log and a corrected retry under the same operation id is
    /// still accepted. The domain rejection is carried out of the substrate's
    /// closure unchanged, so a caller sees the task's own stable code rather than
    /// a choreography error that happened to transport it. A decision
    /// ([`AgentTaskEntityCommand::records_decision`]) is also recorded in the
    /// decision ledger, in the same compare-and-set.
    async fn transition<F>(
        &mut self,
        now: AgentTimestampMillis,
        inputs: Option<AssignmentInputs>,
        decision: bool,
        transition: F,
    ) -> AgentTaskResult<AgentTaskEntityReply>
    where
        F: FnOnce(
            &mut AgentTaskState,
        ) -> AgentTaskResult<(
            AgentOperationId,
            AgentTaskOutcomeExtras,
            Vec<AgentExchangeEnvelope>,
        )>,
    {
        let mut outcome = None;
        let mut rejection = None;
        let admitted_before = self.wake_admitted_total();
        let lifecycle_before = self.goal_lifecycle_status();
        let goal_before = self.goal_contract_status();
        let committed = self
            .host
            .initiate(now, |state| {
                let assign =
                    |state: &mut AgentTaskState| -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
                        let (operation_id, extras, mut owed) = transition(state)?;
                        // The command's own transition may have made the task
                        // eligible. Deciding here means the assignment, the run-creation
                        // command it owes, and the transition that caused it all commit
                        // together: the task can never be durably assigned and have
                        // forgotten to tell the run. A wake admission owes its epoch's
                        // creation exchange the same way.
                        //
                        // A work-gate fault decides nothing and fails nothing
                        // (issue #305): the command's own transition commits as
                        // if no answer had been read, and its settle pass asks
                        // again. It still commits only what that later decision
                        // has room for (issue #313).
                        if let Some(inputs) = inputs.as_ref() {
                            if inputs.work.is_fault() {
                                require_room_for_skipped_decision(state, &inputs.readiness, now)?;
                            } else {
                                owed.extend(decide_assignment(
                                    state,
                                    &inputs.readiness,
                                    &inputs.work,
                                    now,
                                )?);
                            }
                        }
                        let mut result = state.outcome();
                        result.wake = extras.wake;
                        result.submission = extras.submission;
                        if decision {
                            state
                                .decision_ledger
                                .record(operation_id.clone(), result.clone());
                        }
                        state
                            .applied_operations
                            .record(operation_id, result.clone());
                        state.updated_at = now;
                        outcome = Some(result);
                        Ok(owed)
                    };

                match assign(state) {
                    Ok(owed) => Ok(owed),
                    Err(error) => {
                        let carried = AgentChoreographyError::from(error.clone());
                        rejection = Some(error);
                        Err(carried)
                    }
                }
            })
            .await;

        if let Some(rejection) = rejection {
            return Err(rejection);
        }
        committed?;
        self.record_admitted_epochs(admitted_before);
        self.record_lifecycle_transition(lifecycle_before);
        self.record_goal_status_transition(goal_before);
        Ok(AgentTaskEntityReply::Applied {
            outcome: outcome.expect("an accepted transition produces an outcome"),
        })
    }

    /// Emits one `admitted` epoch count per admission the just-committed
    /// transition made, measured as the difference of the controller's
    /// monotone admission counter. A transition that did not commit never
    /// reaches this, so a replay or a lost compare-and-set emits nothing.
    fn record_admitted_epochs(&self, admitted_before: u64) {
        let admitted = self.wake_admitted_total().saturating_sub(admitted_before);
        if admitted > 0 {
            record_agent_domain_counter(
                self.metrics.as_ref(),
                METRIC_AGENT_EPOCHS,
                admitted,
                &[("outcome", "admitted")],
            )
            .ok();
        }
    }

    /// The task's durable result cells a human submission can move: whether a
    /// result is accepted, the rejection count, and whether the task failed.
    fn submission_decision_snapshot(&self) -> (bool, u32, bool) {
        self.state()
            .ok()
            .and_then(|state| state.task())
            .map_or((false, 0, false), |task| {
                (
                    task.accepted_result.is_some(),
                    task.rejection_count,
                    matches!(task.status, AgentTaskStatus::Failed),
                )
            })
    }

    /// Emits one human-result decision count as the difference of the task's
    /// durable result cells across the committed transition — so duplicates,
    /// durable echoes, and non-committing refusals emit nothing.
    fn record_submission_decision(&self, before: (bool, u32, bool)) {
        let (had_result, rejections_before, failed_before) = before;
        let (has_result, rejections, failed) = self.submission_decision_snapshot();
        let outcome = if !had_result && has_result {
            Some("accepted")
        } else if rejections > rejections_before {
            Some(if failed && !failed_before {
                "exhausted"
            } else {
                "rejected"
            })
        } else {
            None
        };
        if let Some(outcome) = outcome {
            record_agent_domain_counter(
                self.metrics.as_ref(),
                METRIC_AGENT_HUMAN_RESULTS,
                1,
                &[("outcome", outcome)],
            )
            .ok();
        }
    }

    /// The task's per-outcome resolved-dependency totals: completed, failed,
    /// cancelled.
    fn dependency_outcome_totals(&self) -> (usize, usize, usize) {
        self.state()
            .ok()
            .and_then(|state| state.task())
            .map_or((0, 0, 0), |task| {
                let mut totals = (0, 0, 0);
                for edge in task.dependencies.values() {
                    match edge.outcome {
                        Some(AgentTaskDependencyOutcome::Completed) => totals.0 += 1,
                        Some(AgentTaskDependencyOutcome::Failed) => totals.1 += 1,
                        Some(AgentTaskDependencyOutcome::Cancelled) => totals.2 += 1,
                        None => {}
                    }
                }
                totals
            })
    }

    /// Emits one dependency-outcome count per edge the just-committed work
    /// durably resolved, measured as the difference of the per-outcome
    /// totals — so a replayed or conflicting delivery emits nothing.
    fn record_dependency_outcomes(&self, before: (usize, usize, usize)) {
        let after = self.dependency_outcome_totals();
        for (count, outcome) in [
            (after.0.saturating_sub(before.0), "completed"),
            (after.1.saturating_sub(before.1), "failed"),
            (after.2.saturating_sub(before.2), "cancelled"),
        ] {
            if count > 0 {
                record_agent_domain_counter(
                    self.metrics.as_ref(),
                    METRIC_AGENT_DEPENDENCY_OUTCOMES,
                    count as u64,
                    &[("outcome", outcome)],
                )
                .ok();
            }
        }
    }

    /// The controller's durable stagnation-trip totals: repeated-result, then
    /// no-progress.
    fn wake_stagnation_totals(&self) -> (u64, u64) {
        self.state()
            .ok()
            .and_then(|state| state.task())
            .and_then(|task| task.wake_controller.as_ref())
            .map_or((0, 0), |controller| {
                let counters = controller.counters();
                (
                    counters.stagnation_repeated,
                    counters.stagnation_no_progress,
                )
            })
    }

    /// Emits stagnation-trip counts as the difference of the controller's
    /// durable counters across the committed transition, so a replayed
    /// settlement emits nothing — and a `Continue` trip, which flips no
    /// status, still counts.
    fn record_stagnation_trips(&self, before: (u64, u64)) {
        let (repeated_before, no_progress_before) = before;
        let (repeated, no_progress) = self.wake_stagnation_totals();
        for (count, trigger) in [
            (
                repeated.saturating_sub(repeated_before),
                AgentStagnationTrigger::RepeatedResult,
            ),
            (
                no_progress.saturating_sub(no_progress_before),
                AgentStagnationTrigger::NoProgress,
            ),
        ] {
            if count > 0 {
                record_agent_domain_counter(
                    self.metrics.as_ref(),
                    METRIC_AGENT_GOAL_STAGNATION,
                    count,
                    &[("trigger", trigger.code())],
                )
                .ok();
            }
        }
    }

    /// Emits one lifecycle-transition count when the just-committed
    /// transition changed the goal's lifecycle status — a command or an
    /// observed flip (expiry, retirement by policy, escalation) alike. The
    /// label is the status arrived at; a controller that first appears in
    /// the transition emits nothing, because creation is not a transition
    /// out of any prior status. Renewal leaves the status unchanged and is
    /// counted from its command instead.
    /// The goal contract's status, read from the durable state.
    ///
    /// Goal-status metrics are a difference of this status across a committed
    /// transition, exactly as the admission gate's are: the one source that
    /// sees a projected or policy-driven move — a budget park, a terminal
    /// projection, an observed expiry — alongside the commanded ones.
    fn goal_contract_status(&self) -> Option<AgentGoalStatus> {
        self.state()
            .ok()
            .and_then(|state| state.task())
            .and_then(|task| task.goal_state.as_deref())
            .map(AgentGoalState::status)
    }

    fn record_goal_status_transition(&self, before: Option<AgentGoalStatus>) {
        let after = self.goal_contract_status();
        if before == after {
            return;
        }
        let Some(after) = after else {
            return;
        };
        record_agent_domain_counter(
            self.metrics.as_ref(),
            METRIC_AGENT_GOAL_STATUS,
            1,
            &[("transition", after.as_label())],
        )
        .ok();
    }

    fn record_lifecycle_transition(&self, before: Option<AgentGoalLifecycleStatus>) {
        let (Some(before), Some(after)) = (before, self.goal_lifecycle_status()) else {
            return;
        };
        if before == after {
            return;
        }
        let transition = match after {
            AgentGoalLifecycleStatus::Active => "resumed",
            AgentGoalLifecycleStatus::Suspended => "suspended",
            AgentGoalLifecycleStatus::Expired => "expired",
            AgentGoalLifecycleStatus::Retired => "retired",
        };
        record_agent_domain_counter(
            self.metrics.as_ref(),
            METRIC_AGENT_GOAL_LIFECYCLE,
            1,
            &[("transition", transition)],
        )
        .ok();
    }

    async fn ensure_recovered(&mut self, now: AgentTimestampMillis) -> AgentTaskResult<()> {
        // Recovery is lazy and idempotent: the first message after activation
        // loads the authoritative state, which is exactly what an entity
        // re-materialized on a new shard owner must do before it transitions.
        if !self.recovered || self.host.state().is_err() {
            self.recover(now).await?;
        }
        Ok(())
    }
}

/// What one pass of the task entity's settlement did.
///
/// A pass with no assignment and nothing outstanding does not mean that an
/// open task has nothing left to do. A pass that lets an ended run go, to
/// replace it or because its goal was already topped up, reports exactly that,
/// and the next pass assigns the new run (issue #254). So a host settles an
/// open task again, whatever its last pass reported.
///
/// A host settles an ended task until a pass returns with the task ended,
/// [`outstanding`](Self::outstanding) at 0, and no budget out on the task's
/// ledger ([`AgentTaskSnapshot::outstanding_escrow`] at 0). The pass that ends
/// the task counts (issue #281). Four facts are behind the rule:
///
/// - A delivery can end a task, as a run's accepted result does, and a
///   delivery sends nothing. Such a task needs a pass after it.
/// - A command's reply carries no report. After a command ends a task, one
///   [`AgentTaskEntityMessage::Settle`] reads what is still owed.
/// - An epoch or a delegated task owes its report only once its run's budget
///   is home. Until then `outstanding` can be 0 with the report still to come.
///   The run's own settle pass brings the budget home, and no pass of the
///   ended task does, so a host settles the run and then the task.
/// - An `outstanding` that stays above 0 is a delivery that keeps failing, or
///   one of [`unsettleable`](Self::unsettleable). A ledger that stays open is
///   a run that has not ended, such as one parked on a call whose outcome is
///   unknown. So the loop needs a bound.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTaskProgress {
    /// Whether the pass decided an assignment.
    pub assigned: bool,
    /// How many history entries it appended to the sink.
    pub history_flushed: usize,
    /// How many exchanges it settled.
    pub settled: usize,
    /// How many delivery attempts failed, leaving their exchange outstanding.
    pub failed: usize,
    /// How many of those `failed` attempts were refusals no re-drive can
    /// settle — the task is durably wedged on them until something outside it
    /// changes, even though the pass itself succeeded. For a dependency
    /// registration refused because its upstream is full, too large or not
    /// created yet, that change is the upstream ending or being created, and
    /// only a later pass of this task then settles it: no delivery will.
    #[serde(default)]
    pub unsettleable: usize,
    /// How many exchanges the task still owes.
    pub outstanding: usize,
    /// How many controller-originated re-wakes it parked durably.
    #[serde(default)]
    pub rewakes_parked: usize,
}

/// The serializable command protocol of the typed-task entity.
///
/// Large payloads are boxed so the enum stays small enough to move cheaply
/// through mailboxes and remote envelopes, and nothing in it is an `Arc` or an
/// in-process reply channel: the protocol is serializable from this first commit,
/// so no later slice has to retrofit remoting into an entity whose commands
/// cannot cross a node boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskEntityCommand {
    /// Create the task. The operation id comes from the durable, deduplicated
    /// ingress that accepted the work
    /// ([specification 9.8](../../../docs/plans/rakka-agent/spec.md)); a
    /// delegating run creates a child task through the equivalent
    /// [`AgentExchangeKind::Creation`] exchange instead.
    ///
    /// A creation whose assignee is terminated is refused
    /// [`AgentTaskError::AgentTerminated`] and commits nothing (issue #231).
    /// The exchange reads no agent when it creates, so it is not refused; the
    /// task it creates is cancelled afterwards, as any task of a terminated
    /// agent is.
    ///
    /// A deployment's work gate (issue #305) never refuses it: a hold is
    /// recorded on the created task, and a gate that cannot answer leaves the
    /// task undecided. [`Self::CreateUnlessHeld`] refuses instead.
    Create {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// What to create.
        creation: Box<AgentTaskCreation>,
    },
    /// Create the task unless the deployment's work gate holds it (issue
    /// #305). In every other respect it is [`Self::Create`], a decision
    /// included.
    ///
    /// The gate is asked about the creation itself, so it is asked even when
    /// the agent's own facts would refuse the assignment (a suspended agent)
    /// or the task would wait on its dependencies. A hold refuses the
    /// creation [`AgentTaskError::WorkHeld`], with the gate's code, and a gate
    /// that gives no usable answer fails it [`AgentTaskError::WorkGate`];
    /// neither commits anything. Both are answered after the replay probe, so
    /// a creation that committed answers its first result, and after the
    /// already-created check, so an existing task answers
    /// `task-already-created`. A terminated assignee is refused
    /// [`AgentTaskError::AgentTerminated`] first and is not asked about.
    ///
    /// A task a person will do, or one with no assignee, reads no agent and
    /// is not asked about. With no gate wired, this is [`Self::Create`].
    CreateUnlessHeld {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// What to create.
        creation: Box<AgentTaskCreation>,
    },
    /// Declare one dependency edge after creation.
    DeclareDependency {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The edge to declare.
        declaration: Box<AgentTaskDependencyDeclaration>,
    },
    /// Record how one dependency resolved, applying its failure policy.
    RecordDependencyOutcome {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The dependency that resolved.
        dependency: AgentTaskId,
        /// How it resolved.
        outcome: AgentTaskDependencyOutcome,
    },
    /// Cancel the task.
    Cancel {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// A bounded, stable reason.
        reason: String,
    },
    /// Record one handoff: transfer responsibility for this same task from
    /// its current accepted assignment to a target agent
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)). The
    /// operation id comes from the A2A ingress, derived under
    /// [`crate::identity::AgentOperationKind::Handoff`] from the handoff's
    /// deduplication key.
    RecordHandoff {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The transfer to record, validated against durable state.
        request: Box<AgentTaskHandoffRequest>,
    },
    /// Submit an authenticated human or external service's typed result to a
    /// human-owned task, through the same validation core as a run's
    /// proposal ([specification 8.12](../../../docs/plans/rakka-agent/spec.md);
    /// scenario 41) — the ingress door slice 1.12 deferred. The operation id
    /// comes from the authenticated, deduplicated ingress, derived by
    /// [`human_result_operation_id`]: pure over
    /// `(tenant, task, discriminator)`, so a retried send converges on the
    /// original decision and a corrected resubmission after a rejection
    /// carries a new discriminator.
    ///
    /// A human task never substitutes for an effect-bound checkpoint
    /// ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)):
    /// approving, authorizing, or reconciling a specific effect stays bound
    /// to the exact effect intent through
    /// [`crate::checkpoints::AgentCheckpoint`].
    SubmitHumanResult {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The submission to validate.
        submission: Box<AgentHumanResultSubmission>,
    },
    /// Deliver one wake occurrence to the continuous goal's controller.
    ///
    /// Every trigger path — the shared scanner, an external event, an
    /// authenticated A2A command, a callback — injects this same command with
    /// the operation id the binding itself derives, so duplicate delivery is
    /// deduplicated by construction
    /// ([specification 8.2](../../../docs/plans/rakka-agent/spec.md)).
    AdmitWake {
        /// The stable operation id this command deduplicates on. It must be
        /// the binding's own derived admission operation id.
        operation_id: AgentOperationId,
        /// The wake to disposition.
        binding: Box<AgentWakeBinding>,
        /// The trace context of the request that delivered the occurrence,
        /// when the trigger path has one: an event's, an A2A command's, or a
        /// callback's ingress span (issue #225). The admission's
        /// `wake-admit` segment, and the `wait-resolve` of a wait it ends,
        /// link it as `resume-request`. Observability only: it is never
        /// persisted, it moves no state, and a command written without it
        /// decodes to an empty context. Set it with
        /// [`AgentTaskEntityCommand::with_telemetry`].
        #[serde(default)]
        telemetry: AgentTelemetryContext,
    },
    /// Release the active occurrence a completed execution owned.
    CompleteWakeOccurrence {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The active wake to release.
        wake: AgentWakeId,
    },
    /// Take a schedule update into force, fencing parked occurrences the old
    /// schedule created.
    UpdateContinuousSchedule {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The strictly newer schedule revision.
        schedule_revision: ScheduleRevision,
        /// A strictly newer wake-policy revision riding the same update, when
        /// the policy changes too.
        wake_policy: Option<Box<AgentWakePolicyRevision>>,
    },
    /// Suspend the continuous goal: triggers coalesce or drop per the
    /// suspension policy until an authorized resume. Fenced on the monotonic
    /// lifecycle revision, so a stale replay cannot reorder over a later
    /// transition.
    SuspendContinuousGoal {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The lifecycle revision this command expects to advance.
        expected_lifecycle_revision: AgentRevisionNumber,
        /// A bounded operator reason, when one is given.
        reason: Option<String>,
        /// Who commanded the transition.
        provenance: Box<AgentRevisionProvenance>,
    },
    /// Resume a suspended continuous goal, clearing its failure backoff and
    /// promoting whatever the suspension parked.
    ResumeContinuousGoal {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The lifecycle revision this command expects to advance.
        expected_lifecycle_revision: AgentRevisionNumber,
        /// Who commanded the transition.
        provenance: Box<AgentRevisionProvenance>,
    },
    /// Extend the continuous goal's effective expiry, inside the renewal
    /// window its policy requires.
    RenewContinuousGoal {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The lifecycle revision this command expects to advance.
        expected_lifecycle_revision: AgentRevisionNumber,
        /// The strictly later effective expiry.
        new_expires_at: AgentTimestampMillis,
        /// Who commanded the transition.
        provenance: Box<AgentRevisionProvenance>,
    },
    /// Retire the continuous goal. Absorbing: no further admission, ever.
    RetireContinuousGoal {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The lifecycle revision this command expects to advance.
        expected_lifecycle_revision: AgentRevisionNumber,
        /// Who commanded the transition.
        provenance: Box<AgentRevisionProvenance>,
    },
    /// Activate a `Proposed` goal contract
    /// ([specification 8.1](../../../docs/plans/rakka-agent/spec.md)). Fenced
    /// on the goal's monotonic status revision.
    ActivateGoal {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The status revision this command expects to advance.
        expected_status_revision: AgentRevisionNumber,
        /// Who commanded the transition.
        provenance: Box<AgentRevisionProvenance>,
    },
    /// Record a terminal goal decision — the entry point slice 4.2's
    /// evaluator, an administrative cancellation, and policy terminations
    /// drive. A criteria decision must carry the evaluation it rests on; the
    /// decision's own `expected_status_revision` fences it.
    RecordGoalDecision {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The decision to record.
        decision: Box<AgentGoalDecision>,
    },
    /// Reactivate a `Waiting` goal, optionally widening its ledger under the
    /// definition ceilings — the un-park door of the goal-scope
    /// budget-exhaustion policy
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// This door lifts only the admission park the goal's own policy made.
    /// When the gate is also suspended under a reason this command does not
    /// own — an operator's suspension, or the first reason of a mixed-reason
    /// park — the goal reactivates and immediately re-parks as
    /// `AdmissionSuspended`, and the reply honestly reads `Waiting`: resume
    /// converges in two commands, this one and the gate's own
    /// [`Self::ResumeContinuousGoal`].
    ResumeGoal {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The status revision this command expects to advance.
        expected_status_revision: AgentRevisionNumber,
        /// The allocation increase the owner grants, when one does.
        top_up: Option<Box<AgentBudgetAllocation>>,
        /// Who commanded the transition.
        provenance: Box<AgentRevisionProvenance>,
    },
    /// Revise the goal's success criteria
    /// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)):
    /// advances the criteria revision — and with it the spec revision — so
    /// evaluations against the old revision are refused stale at the decision
    /// door. Fenced on the criteria revision, not the status revision: the
    /// status does not move, and a concurrent park or resume must not refuse
    /// a criteria revision.
    ReviseGoalCriteria {
        /// The stable operation id this command deduplicates on.
        operation_id: AgentOperationId,
        /// The criteria revision this command expects to advance.
        expected_criteria_revision: AgentRevisionNumber,
        /// Where the revised criteria live.
        source: AgentGoalCriteriaSource,
        /// Content digest of the revised criteria, when fingerprinted.
        digest: Option<AgentContentDigest>,
        /// Who commanded the revision.
        provenance: Box<AgentRevisionProvenance>,
    },
    /// Read the task's bounded durable projection.
    Describe,
}

impl AgentTaskEntityCommand {
    /// This command with `telemetry` as the trace context it carries, when it
    /// is [`Self::AdmitWake`]: the one command whose trigger a continuous
    /// goal's `wake-admit` and `wait-resolve` segments link (issue #225).
    /// Every other command is returned unchanged. The context is admitted
    /// through [`crate::observability::sanitize_agent_telemetry_context`].
    #[must_use]
    pub fn with_telemetry(mut self, telemetry: AgentTelemetryContext) -> Self {
        if let Self::AdmitWake {
            telemetry: carried, ..
        } = &mut self
        {
            *carried = crate::observability::sanitize_agent_telemetry_context(telemetry);
        }
        self
    }

    /// The sanitized trace context of the request that sent this command,
    /// for the `resume-request` link of the segments it closes: an
    /// [`Self::AdmitWake`]'s own field, sanitized again here because a
    /// command decoded from the wire never passed through
    /// [`Self::with_telemetry`]. `None` for every other command.
    pub(crate) fn trigger_telemetry(&self) -> Option<AgentTelemetryContext> {
        match self {
            Self::AdmitWake { telemetry, .. } => Some(
                crate::observability::sanitize_agent_telemetry_context(telemetry.clone()),
            ),
            _ => None,
        }
    }

    /// Whether the command is a decision the task remembers past its
    /// operation window ([`AgentTaskState::decision_ledger`]): its creation
    /// and cancellation, and every command fenced on a goal status, criteria,
    /// wake-lifecycle, or schedule revision. A replay of one
    /// answers [`AgentTaskEntityReply::Duplicate`] with its original outcome
    /// after any number of later non-decision operations, and up to
    /// [`crate::AGENT_DECISION_LEDGER_CAPACITY`] `- 1` later decisions.
    #[must_use]
    pub const fn records_decision(&self) -> bool {
        matches!(
            self,
            Self::Create { .. }
                | Self::CreateUnlessHeld { .. }
                | Self::Cancel { .. }
                | Self::ActivateGoal { .. }
                | Self::RecordGoalDecision { .. }
                | Self::ResumeGoal { .. }
                | Self::ReviseGoalCriteria { .. }
                | Self::SuspendContinuousGoal { .. }
                | Self::ResumeContinuousGoal { .. }
                | Self::RenewContinuousGoal { .. }
                | Self::RetireContinuousGoal { .. }
                | Self::UpdateContinuousSchedule { .. }
        )
    }

    /// The operation id this command deduplicates on, when it mutates state.
    #[must_use]
    pub const fn operation_id(&self) -> Option<&AgentOperationId> {
        match self {
            Self::Create { operation_id, .. }
            | Self::CreateUnlessHeld { operation_id, .. }
            | Self::DeclareDependency { operation_id, .. }
            | Self::RecordDependencyOutcome { operation_id, .. }
            | Self::Cancel { operation_id, .. }
            | Self::RecordHandoff { operation_id, .. }
            | Self::SubmitHumanResult { operation_id, .. }
            | Self::AdmitWake { operation_id, .. }
            | Self::CompleteWakeOccurrence { operation_id, .. }
            | Self::UpdateContinuousSchedule { operation_id, .. }
            | Self::SuspendContinuousGoal { operation_id, .. }
            | Self::ResumeContinuousGoal { operation_id, .. }
            | Self::RenewContinuousGoal { operation_id, .. }
            | Self::RetireContinuousGoal { operation_id, .. }
            | Self::ActivateGoal { operation_id, .. }
            | Self::RecordGoalDecision { operation_id, .. }
            | Self::ResumeGoal { operation_id, .. }
            | Self::ReviseGoalCriteria { operation_id, .. } => Some(operation_id),
            Self::Describe => None,
        }
    }
}

/// The serializable reply protocol of the typed-task entity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentTaskEntityReply {
    /// The command transitioned the task.
    Applied {
        /// The outcome of the transition.
        outcome: AgentTaskOutcome,
    },
    /// The operation id was already applied; this is the original outcome, and
    /// no second transition happened.
    ///
    /// The task ran its settle pass before this answer left (issue #277): the
    /// history the original command's pass left unpublished is published, and
    /// each exchange it left owed has been sent again (one the transport loses
    /// stays owed for the next pass). The outcome is still the original one,
    /// not what that pass did.
    Duplicate {
        /// The outcome the original application produced.
        outcome: AgentTaskOutcome,
    },
    /// The task's bounded durable projection, absent if it was never created.
    Snapshot(Option<Box<AgentTaskSnapshot>>),
    /// What one settlement pass did.
    Progressed {
        /// The pass's report.
        progress: AgentTaskProgress,
    },
    /// The command was rejected.
    ///
    /// A rejection is not proof the command did not apply: a settlement
    /// failure after the transition committed — a history-sink outage, a
    /// store write that fails or loses its compare-and-set — reaches the
    /// caller as this reply too, with the fault's code. Retrying with the same
    /// operation id is always safe; a command that committed answers
    /// [`Self::Duplicate`] with its original outcome once the retry's settle
    /// pass succeeds, and the fault's code again while the fault lasts, since
    /// the task still owes what that pass would settle (issue #277). A task
    /// that has ended runs the pass before it refuses a command too, so a
    /// refusal by an ended task carries the fault's code in the same way.
    Rejected {
        /// Stable machine-readable error code.
        code: String,
        /// Human-readable detail.
        message: String,
    },
}

impl AgentTaskEntityReply {
    fn rejected(error: &AgentTaskError) -> Self {
        Self::Rejected {
            code: error.code().to_string(),
            message: error.to_string(),
        }
    }
}

/// The process-local message the typed-task entity accepts.
///
/// The reply channels never cross a node boundary:
/// [`init_agent_task_entity_remote_sharding`] reconstructs the exchange arm on
/// the owning node from the [`AgentExchangeEnvelope`] that arrived over
/// `rakka-remote`, which is the surface every cross-entity command travels.
pub enum AgentTaskEntityMessage {
    /// An ingress or administrative command.
    Command {
        /// The command to apply.
        command: Box<AgentTaskEntityCommand>,
        /// Where the reply goes.
        reply_to: ReplyTo<AgentTaskEntityReply>,
    },
    /// A cross-entity exchange: a delegating run's creation, or a run's result
    /// proposal.
    Exchange {
        /// The exchange to apply.
        envelope: Box<AgentExchangeEnvelope>,
        /// Where the reply goes.
        reply_to: ReplyTo<AgentExchangeReply>,
    },
    /// Decide a pending assignment, flush owed history, and drive owed
    /// exchanges.
    ///
    /// The entity does all of this itself after every command it commits. After
    /// a delivery it does all but drive the owed exchanges. The message exists
    /// so that a recovery sweep or a test can drive a task that was lost
    /// between persisting what it owed and delivering it, and so that a host
    /// can settle a task that a delivery ended, or read what a command that
    /// ended one left owed (issue #281). [`AgentTaskProgress`] says when to
    /// stop.
    Settle {
        /// Where the reply goes.
        reply_to: ReplyTo<AgentTaskEntityReply>,
    },
}

impl Debug for AgentTaskEntityMessage {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Command { command, .. } => f
                .debug_struct("AgentTaskEntityMessage::Command")
                .field("command", command)
                .finish_non_exhaustive(),
            Self::Exchange { envelope, .. } => f
                .debug_struct("AgentTaskEntityMessage::Exchange")
                .field("envelope", envelope)
                .finish_non_exhaustive(),
            Self::Settle { .. } => f
                .debug_struct("AgentTaskEntityMessage::Settle")
                .finish_non_exhaustive(),
        }
    }
}

/// The actor-backed host of one sharded typed-task entity.
///
/// The actor is a routing and recovery shell: every decision lives in
/// [`AgentTaskEntityStore`] and every durable fact lives in the state store, so
/// the entity can passivate after any message and recover on another pod
/// ([specification 15](../../../docs/plans/rakka-agent/spec.md)).
///
/// An entity id that does not parse into an [`AgentTaskScope`] cannot address a
/// durable record, so such an entity rejects every message instead of guessing a
/// scope.
pub struct AgentTaskEntity<Store, Agents, History>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    entity: Result<AgentTaskEntityStore<Store, Agents, History>, AgentIdentityError>,
    router: AgentExchangeRouter,
    clock: AgentTaskClock,
}

impl<Store, Agents, History> AgentTaskEntity<Store, Agents, History>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    /// Creates an entity for one sharded entity id.
    #[must_use]
    pub fn new(
        entity_id: &EntityId,
        store: Store,
        agents: Agents,
        history: History,
        router: AgentExchangeRouter,
        clock: AgentTaskClock,
        policy: AgentSchemaPolicy,
    ) -> Self {
        let entity = AgentTaskScope::from_entity_id(entity_id).map(|scope| {
            AgentTaskEntityStore::new(scope, store, agents, history).with_schema_policy(policy)
        });
        Self {
            entity,
            router,
            clock,
        }
    }

    /// Wires the durable wake-timer parker the hosted entity's settle passes
    /// park controller-originated re-wakes through.
    #[must_use]
    pub fn with_wake_timers(mut self, parker: Arc<dyn AgentWakeRewakeParker>) -> Self {
        self.entity = self.entity.map(|store| store.with_wake_timers(parker));
        self
    }

    /// Wires the deployment's work gate the hosted entity asks before it
    /// assigns a run ([`AgentTaskEntityStore::with_work_gate`]).
    #[must_use]
    pub fn with_work_gate(mut self, gate: Arc<dyn AgentWorkGate>) -> Self {
        self.entity = self.entity.map(|store| store.with_work_gate(gate));
        self
    }

    /// Wires a metrics recorder for the hosted entity's bounded wake, epoch,
    /// and lifecycle counters.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.entity = self.entity.map(|store| store.with_metrics(metrics));
        self
    }

    /// Wires a bounded-segment sink for the hosted entity's segments
    /// ([`AgentTaskEntityStore::with_segments`]).
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn AgentSegmentSink>) -> Self {
        self.entity = self.entity.map(|store| store.with_segments(sink));
        self
    }

    fn store(
        &mut self,
    ) -> Result<&mut AgentTaskEntityStore<Store, Agents, History>, AgentTaskError> {
        self.entity
            .as_mut()
            .map_err(|error| AgentTaskError::Identity(error.clone()))
    }
}

impl<Store, Agents, History> Actor for AgentTaskEntity<Store, Agents, History>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    type Msg = AgentTaskEntityMessage;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            // A transition is stamped where it commits, on the owner that wrote
            // it.
            let now = (self.clock)();
            let router = self.router.clone();

            match msg {
                AgentTaskEntityMessage::Command { command, reply_to } => {
                    let reply = match self.store() {
                        Err(error) => AgentTaskEntityReply::rejected(&error),
                        Ok(entity) => match entity.apply(*command, &router, now).await {
                            Ok(reply) => reply,
                            Err(error) => AgentTaskEntityReply::rejected(&error),
                        },
                    };
                    let _reply_dropped = reply_to.reply(reply);
                }
                AgentTaskEntityMessage::Exchange { envelope, reply_to } => {
                    let Ok(entity) = self.store() else {
                        // A misrouted entity cannot answer an exchange. Dropping
                        // the reply leaves the exchange outstanding on its
                        // initiator, which re-drives it — which is exactly what a
                        // lost delivery does, and what the substrate is built to
                        // converge from.
                        return Ok(ActorAction::Continue);
                    };
                    if let Ok(reply) = entity.accept(&envelope, &router, now).await {
                        let _reply_dropped = reply_to.reply(reply);
                    }
                }
                AgentTaskEntityMessage::Settle { reply_to } => {
                    let reply = match self.store() {
                        Err(error) => AgentTaskEntityReply::rejected(&error),
                        Ok(entity) => match entity.settle_side_effects(&router, now).await {
                            Ok(progress) => AgentTaskEntityReply::Progressed { progress },
                            Err(error) => AgentTaskEntityReply::rejected(&error),
                        },
                    };
                    let _reply_dropped = reply_to.reply(reply);
                }
            }
            Ok(ActorAction::Continue)
        })
    }
}

/// The entity type key of the typed-task entity.
pub type AgentTaskEntityTypeKey = EntityTypeKey<AgentTaskEntityMessage>;

/// The registration returned after initializing sharded task entities.
pub type AgentTaskEntityRegistration = EntityTypeRegistration<AgentTaskEntityMessage>;

/// A sharded reference to one typed-task entity.
pub type AgentTaskEntityRef = ShardedEntityRef<AgentTaskEntityMessage>;

/// The sharding settings of typed-task entities.
#[derive(Clone)]
pub struct AgentTaskEntityShardingSettings {
    key: AgentTaskEntityTypeKey,
    actor_options: ActorOptions,
    idle_passivation_timeout: Option<Duration>,
    buffer_config: Option<ShardBufferConfig>,
    passivation_buffer_duration: Duration,
    schema_policy: AgentSchemaPolicy,
    clock: AgentTaskClock,
    rewake_parker: Option<Arc<dyn AgentWakeRewakeParker>>,
    metrics: Arc<dyn MetricsRecorder>,
    segments: Option<Arc<dyn AgentSegmentSink>>,
    work_gate: Option<Arc<dyn AgentWorkGate>>,
}

impl Debug for AgentTaskEntityShardingSettings {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentTaskEntityShardingSettings")
            .field("entity_type", self.key.entity_type())
            .field("number_of_shards", &self.key.config().number_of_shards())
            .field("idle_passivation_timeout", &self.idle_passivation_timeout)
            .field("schema_policy", &self.schema_policy)
            .field("work_gate", &self.work_gate.is_some())
            .finish_non_exhaustive()
    }
}

impl AgentTaskEntityShardingSettings {
    /// Creates settings from an explicit entity type key.
    #[must_use]
    pub fn new(key: AgentTaskEntityTypeKey) -> Self {
        Self {
            key,
            actor_options: ActorOptions::default(),
            idle_passivation_timeout: None,
            buffer_config: Some(ShardBufferConfig::default()),
            passivation_buffer_duration: DEFAULT_AGENT_TASK_PASSIVATION_BUFFER_DURATION,
            schema_policy: AgentSchemaPolicy::default(),
            clock: system_task_clock(),
            rewake_parker: None,
            metrics: Arc::new(NoopMetricsRecorder),
            segments: None,
            work_gate: None,
        }
    }

    /// Wires the deployment's work gate every hosted entity asks before it
    /// assigns a run ([`AgentTaskEntityStore::with_work_gate`]).
    #[must_use]
    pub fn with_work_gate(mut self, gate: Arc<dyn AgentWorkGate>) -> Self {
        self.work_gate = Some(gate);
        self
    }

    /// Wires the durable wake-timer parker every hosted entity's settle
    /// passes park controller-originated re-wakes through.
    #[must_use]
    pub fn with_wake_timers(mut self, parker: Arc<dyn AgentWakeRewakeParker>) -> Self {
        self.rewake_parker = Some(parker);
        self
    }

    /// Wires a metrics recorder for every hosted entity's bounded wake,
    /// epoch, and lifecycle counters.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Wires a bounded-segment sink for every hosted entity's segments
    /// ([`AgentTaskEntityStore::with_segments`]).
    #[must_use]
    pub fn with_segments(mut self, sink: Arc<dyn AgentSegmentSink>) -> Self {
        self.segments = Some(sink);
        self
    }

    /// Uses an explicit clock for the timestamps hosted entities persist.
    #[must_use]
    pub fn with_clock(mut self, clock: AgentTaskClock) -> Self {
        self.clock = clock;
        self
    }

    /// The entity type key used for task entities.
    #[must_use]
    pub const fn key(&self) -> &AgentTaskEntityTypeKey {
        &self.key
    }

    /// Sets the options used when each task entity actor is spawned.
    #[must_use]
    pub fn with_actor_options(mut self, actor_options: ActorOptions) -> Self {
        self.actor_options = actor_options;
        self
    }

    /// Enables idle passivation for quiescent task entities.
    #[must_use]
    pub const fn with_idle_passivation(mut self, timeout: Duration) -> Self {
        self.idle_passivation_timeout = Some(timeout);
        self
    }

    /// Disables idle passivation.
    #[must_use]
    pub const fn without_idle_passivation(mut self) -> Self {
        self.idle_passivation_timeout = None;
        self
    }

    /// Configures bounded buffering during shard handoff and passivation.
    #[must_use]
    pub fn with_buffering(mut self, config: ShardBufferConfig) -> Self {
        self.buffer_config = Some(config);
        self
    }

    /// Disables shard-level buffering.
    #[must_use]
    pub const fn without_buffering(mut self) -> Self {
        self.buffer_config = None;
        self
    }

    /// Sets how long explicit passivation buffers incoming messages.
    #[must_use]
    pub const fn with_passivation_buffer_duration(mut self, duration: Duration) -> Self {
        self.passivation_buffer_duration = duration;
        self
    }

    /// Uses an explicit schema-compatibility policy for hosted entities.
    #[must_use]
    pub const fn with_schema_policy(mut self, policy: AgentSchemaPolicy) -> Self {
        self.schema_policy = policy;
        self
    }
}

impl Default for AgentTaskEntityShardingSettings {
    fn default() -> Self {
        Self::new(agent_task_entity_type_key())
    }
}

/// Creates the default sharded entity type key for task entities.
#[must_use]
pub fn agent_task_entity_type_key() -> AgentTaskEntityTypeKey {
    EntityTypeKey::new(DEFAULT_AGENT_TASK_ENTITY_TYPE)
}

/// Maps a task scope to its sharded entity id.
#[must_use]
pub fn agent_task_entity_id(scope: &AgentTaskScope) -> EntityId {
    scope.entity_id()
}

/// The durable persistence id of one task entity's state.
#[must_use]
pub fn agent_task_entity_persistence_id(scope: &AgentTaskScope) -> PersistenceId {
    scope.persistence_id()
}

/// Initializes node-local sharded typed-task entities.
pub fn init_agent_task_entity_sharding<Store, Agents, History>(
    sharding: &ClusterSharding,
    store: Store,
    agents: Agents,
    history: History,
    router: AgentExchangeRouter,
    settings: AgentTaskEntityShardingSettings,
) -> ClusterShardingResult<AgentTaskEntityRegistration>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    sharding.init(agent_task_entity(store, agents, history, router, &settings))
}

/// Initializes sharded typed-task entities that a non-owning node can reach over
/// `rakka-remote`.
///
/// The remote ask surface is the [`AgentExchangeEnvelope`], because that is what
/// every cross-entity command is: a run's result proposal and a delegating run's
/// task creation both arrive as exchanges, and
/// [`crate::choreography::ShardedExchangeRoute`] delivers them to the owning node
/// unchanged. The application registers the exchange codecs with the node
/// runtime's serialization registry through
/// [`crate::choreography::register_agent_exchange_codecs`].
pub fn init_agent_task_entity_remote_sharding<Store, Agents, History>(
    sharding: &ClusterSharding,
    runtime: &mut ClusterNodeRuntime,
    store: Store,
    agents: Agents,
    history: History,
    router: AgentExchangeRouter,
    settings: AgentTaskEntityShardingSettings,
) -> ClusterNodeRuntimeResult<AgentTaskEntityRegistration>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    let entity = agent_task_entity(store, agents, history, router, &settings);
    sharding.init_remote_with_ask(
        runtime,
        entity,
        |envelope: AgentExchangeEnvelope, reply_to: ReplyTo<AgentExchangeReply>| {
            AgentTaskEntityMessage::Exchange {
                envelope: Box::new(envelope),
                reply_to,
            }
        },
    )
}

// The task entity is generic over its three stores — its own state, the agent
// state it reads admission facts from, and its history sink — so the entity type
// it builds is unavoidably wide.
#[allow(clippy::type_complexity)]
fn agent_task_entity<Store, Agents, History>(
    store: Store,
    agents: Agents,
    history: History,
    router: AgentExchangeRouter,
    settings: &AgentTaskEntityShardingSettings,
) -> Entity<
    AgentTaskEntityMessage,
    AgentTaskEntity<Store, Agents, History>,
    impl Fn(EntityContext<AgentTaskEntityMessage>) -> AgentTaskEntity<Store, Agents, History>
        + Send
        + Sync
        + 'static,
>
where
    Store: DurableStateStore<AgentTaskState>,
    Agents: DurableStateStore<AgentEntityState>,
    History: AgentTaskHistoryStore,
{
    let schema_policy = settings.schema_policy;
    let clock = settings.clock.clone();
    let rewake_parker = settings.rewake_parker.clone();
    let metrics = settings.metrics.clone();
    let segments = settings.segments.clone();
    let work_gate = settings.work_gate.clone();
    let mut entity = Entity::of(settings.key.clone(), move |context: EntityContext<_>| {
        let mut entity = AgentTaskEntity::new(
            context.entity_id(),
            store.clone(),
            agents.clone(),
            history.clone(),
            router.clone(),
            clock.clone(),
            schema_policy,
        )
        .with_metrics(metrics.clone());
        if let Some(parker) = rewake_parker.clone() {
            entity = entity.with_wake_timers(parker);
        }
        if let Some(sink) = segments.clone() {
            entity = entity.with_segments(sink);
        }
        if let Some(gate) = work_gate.clone() {
            entity = entity.with_work_gate(gate);
        }
        entity
    })
    .with_actor_options(settings.actor_options.clone())
    .with_passivation_buffer_duration(settings.passivation_buffer_duration);

    if let Some(timeout) = settings.idle_passivation_timeout {
        entity = entity.with_idle_passivation(timeout);
    }
    if let Some(buffer_config) = settings.buffer_config.clone() {
        entity = entity.with_buffering(buffer_config);
    } else {
        entity = entity.without_buffering();
    }
    entity
}

/// Whether a refused command's verdict could have been computed from a stale
/// cached record, and so must be re-answered against durable state.
///
/// Infrastructure faults are excluded deliberately. Re-reading would not
/// change them, and a task's settlement runs *after* its transition commits,
/// so a post-commit history or persistence failure surfaces from a command
/// that already applied: re-driving it would answer `Duplicate` from the
/// operation log and run the same failing pass again in the same call. The
/// caller sees the fault and retries instead. Only a domain refusal — a
/// verdict derived from the record's own fences, which by construction wrote
/// nothing — is re-answered.
///
/// A work-gate fault (issue #305) is listed beside the agent read as the
/// fault it is, not a refusal: the gate could not answer, and a re-read of
/// the record would not make it. A `work-held` creation refusal is not
/// listed, like `agent-terminated`: a record another writer created under
/// the same operation id would answer `Duplicate`, and under another one
/// `task-already-created`, so it is re-answered, and the gate asked again.
///
/// A post-commit fault this list does not name, such as a history sequence
/// that already holds a different entry or a wake-timer store fault, is
/// still re-driven. Since issue #277 the `Duplicate` that answers the
/// re-drive runs the settle pass again
/// ([`AgentTaskEntityStore::settle_after_answer`]), so the caller sees that
/// pass's error, or a `Duplicate` once the pass succeeds, never a swallowed
/// fault.
fn task_refusal_may_be_stale(error: &AgentTaskError) -> bool {
    !matches!(
        error,
        AgentTaskError::Identity(_)
            | AgentTaskError::Schema(_)
            | AgentTaskError::Choreography(_)
            | AgentTaskError::Persistence(_)
            | AgentTaskError::AgentRead { .. }
            | AgentTaskError::WorkGate { .. }
    )
}

/// Whether an error is a refusal after which an ended task runs its settle
/// pass ([`AgentTaskEntityStore::settle_after_answer`], issue #277).
///
/// It is the refusal kinds of [`task_refusal_may_be_stale`] less the faults
/// that are not refusals of the command at all: a full history outbox, a
/// history sequence that already holds a different entry, a history read
/// past what the sink retains, an encoding fault, and the wake-timer store's
/// faults. A pass after one would meet the same fault, so
/// the refusal arm never runs one. (Such a fault can still reach a pass
/// through the stale re-check, as a `Duplicate`.)
fn task_refusal_settles_an_ended_task(error: &AgentTaskError) -> bool {
    task_refusal_may_be_stale(error)
        && !matches!(
            error,
            AgentTaskError::HistoryBacklog { .. }
                | AgentTaskError::HistoryConflict { .. }
                | AgentTaskError::HistoryWindowExpired { .. }
                | AgentTaskError::Encoding { .. }
                | AgentTaskError::Decoding { .. }
                | AgentTaskError::WakeTimer(_)
        )
}

/// Returns a sharded reference to one typed-task entity.
pub fn agent_task_entity_ref(
    sharding: &ClusterSharding,
    key: &AgentTaskEntityTypeKey,
    scope: &AgentTaskScope,
) -> ClusterShardingResult<AgentTaskEntityRef> {
    sharding.entity_ref_for(key, scope.key())
}

/// Returns a sharded reference to one typed-task entity from a registration.
#[must_use]
pub fn registered_agent_task_entity_ref(
    registration: &AgentTaskEntityRegistration,
    scope: &AgentTaskScope,
) -> AgentTaskEntityRef {
    registration.entity_ref_for(scope.key())
}

/// Explicitly passivates one local typed-task entity.
pub fn passivate_agent_task_entity(
    sharding: &ClusterSharding,
    key: &AgentTaskEntityTypeKey,
    scope: &AgentTaskScope,
) -> ClusterShardingResult<bool> {
    sharding.passivate_entity_id(key, &scope.entity_id())
}

/// The rejection of a typed-task operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentTaskError {
    /// An identifier or scope key was malformed.
    Identity(AgentIdentityError),
    /// A persisted record carried an unsupported schema version.
    Schema(AgentSchemaError),
    /// The choreography substrate rejected an exchange.
    Choreography(Box<AgentChoreographyError>),
    /// The task's escrow ledger rejected an allocation, settlement, or return.
    Escrow(AgentEscrowError),
    /// The durable store rejected a load or write.
    Persistence(DurableError),
    /// A task definition could not be bounded.
    InvalidDefinition {
        /// What was out of bounds.
        detail: String,
    },
    /// The task does not exist.
    NotCreated {
        /// The scope of the task.
        scope: AgentTaskScope,
    },
    /// The task already exists.
    AlreadyCreated {
        /// The scope of the task.
        scope: AgentTaskScope,
    },
    /// The task is terminal and accepts no further transition.
    Terminal {
        /// Its terminal status.
        status: AgentTaskStatus,
    },
    /// An agent-owned task was created without an assignee.
    MissingAssignee,
    /// A creation named an assignee that is terminated (issue #231): no
    /// assignment of it could ever be decided.
    ///
    /// Non-committing. It is answered after the replay probe, so a creation
    /// committed before the terminate still answers its original outcome, and
    /// after the already-created check, so an existing task still answers
    /// `task-already-created`. Its code is [`AGENT_TERMINATED_CODE`], the code
    /// the agent entity refuses a terminated agent's own commands with.
    AgentTerminated {
        /// The terminated assignee.
        agent: AgentId,
    },
    /// The deployment's work gate (issue #305) held the work a
    /// [`AgentTaskEntityCommand::CreateUnlessHeld`] creation would have
    /// assigned `agent`, so it was refused. Its code is
    /// [`crate::AGENT_WORK_HELD_CODE`].
    ///
    /// Non-committing, and answered where [`Self::AgentTerminated`] is: after
    /// the replay probe and the already-created check.
    WorkHeld {
        /// The assignee the work was held for.
        agent: AgentId,
        /// The gate's own hold code: 1 to
        /// [`crate::AGENT_WORK_HOLD_CODE_MAX_BYTES`] bytes of lowercase ASCII
        /// letters, digits and hyphens.
        code: String,
    },
    /// A human-owned creation carried a team binding: a board claim exists to
    /// name the *agent* that serves a task, so it can never resolve a
    /// human-owned one.
    TeamNotAgentOwned,
    /// A handoff command was refused without recording a transfer
    /// ([specification 8.9](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Non-committing: the transition validates before it mutates, so this
    /// refusal proves the task is exactly as the command found it — which is
    /// what lets the source run settle its cell failed and resume.
    HandoffRefused {
        /// The stable machine-readable refusal code.
        code: &'static str,
        /// Bounded human-readable detail.
        message: String,
    },
    /// A team board claim was refused by the task's arbitration
    /// ([specification 8.10](../../../docs/plans/rakka-agent/spec.md)).
    TeamClaimRefused {
        /// The stable machine-readable refusal code.
        code: &'static str,
        /// Bounded human-readable detail.
        message: String,
    },
    /// A human-result submission was refused without a validation decision
    /// ([specification 8.12](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Non-committing: the transition validates before it mutates, so this
    /// refusal proves the task is exactly as the command found it, no
    /// rejection budget was spent, and a corrected retry under the same
    /// operation id is still accepted.
    SubmissionRefused {
        /// The stable machine-readable refusal code.
        code: &'static str,
        /// Bounded human-readable detail.
        message: String,
    },
    /// A creation carried delegation provenance that violates its structural
    /// bounds.
    DelegationProvenanceInvalid {
        /// The validation failure detail.
        message: String,
    },
    /// A continuous-mode task was created without a goal binding.
    ContinuousWithoutGoal,
    /// An epoch task was created without the parent controller that admitted
    /// its wake.
    EpochWithoutParent,
    /// An admission on a continuous goal that never declared its epoch
    /// contract.
    EpochUndefined,
    /// A continuous goal whose epoch definition is not agent-owned (issue
    /// #238). An epoch is a finite child task and run, and only an
    /// agent-owned definition has a run: creation refuses such a goal, and
    /// a goal an earlier build created that way admits no wake.
    EpochNotAgentOwned {
        /// The epoch definition that is not agent-owned.
        definition: AgentTaskDefinitionId,
    },
    /// The goal contract itself refused the transition.
    Goal(AgentGoalError),
    /// A human-owned root whose goal names an evaluator and that has no
    /// epochs (issue #293). Under an evaluator only the evaluator's verdict
    /// decides the goal on its criteria, and only a run sends one; such a
    /// root never has a run of its own or an epoch's, so creation refuses it.
    GoalEvaluatorWithoutRun {
        /// The evaluator no run could reach.
        evaluator: crate::definition::AgentPolicyRef,
    },
    /// A goal command was delivered to a task that does not coordinate a goal.
    GoalNotCoordinated,
    /// A goal resume that widened nothing in the exhausted dimension.
    GoalResumeUnrelieved {
        /// The exhaustion still in force.
        exhaustion: AgentBudgetExhaustion,
    },
    /// A resume arrived at the door that does not own the wait on record: the
    /// gate's resume for a budget or stagnation park, or the goal's resume
    /// for an admission suspension.
    GoalWaitOwnedElsewhere {
        /// The wait reason's code.
        code: &'static str,
    },
    /// A criteria decision was commanded while the spec configures an
    /// evaluator: only the goal-evaluation exchange — whose sender fence and
    /// digest-bearing record are the attestation — may make one
    /// ([specification 8.3](../../../docs/plans/rakka-agent/spec.md)).
    GoalDecisionUnattested,
    /// The wake contract itself refused the command.
    Wake(AgentWakeError),
    /// The durable wake-timer store refused a re-wake parking.
    WakeTimer(AgentWakeTimerError),
    /// A wake command was delivered to a task that does not coordinate a
    /// continuous goal.
    WakeNotContinuous,
    /// A wake was delivered to a task that does not bind its goal.
    WakeGoalMismatch {
        /// The goal the wake was constructed for.
        offered: AgentGoalId,
    },
    /// A wake command's operation id disagrees with the one its own binding
    /// derives.
    WakeOperationMismatch,
    /// A schedule update whose revision does not move strictly forward.
    ScheduleNotMonotonic {
        /// The revision the update carried.
        offered: ScheduleRevision,
        /// The revision currently in force.
        current: ScheduleRevision,
    },
    /// A wake-policy update whose revision does not move strictly forward.
    WakePolicyNotNewer {
        /// The revision the update carried.
        offered: AgentRevisionNumber,
        /// The revision currently in force.
        current: AgentRevisionNumber,
    },
    /// An agent-owned task's id is too long to derive assignment run ids from.
    TaskIdTooLong {
        /// The task id's length, in bytes.
        length: usize,
        /// The longest id an agent-owned task may use, in bytes.
        maximum: usize,
    },
    /// The task's admission facts were not resolved before a decision.
    NotReady,
    /// A dependency would make the graph cyclic.
    DependencyCycle {
        /// The dependency that would close the cycle.
        dependency: AgentTaskId,
    },
    /// A dependency declaration exceeded the bounded ancestor depth.
    DependencyDepthExceeded {
        /// The depth the declaration carried.
        depth: usize,
        /// The maximum accepted depth.
        maximum: usize,
    },
    /// The task already declares as many dependencies as it may.
    DependencyLimitExceeded {
        /// The maximum number of dependencies.
        maximum: usize,
    },
    /// A dependency was redeclared or resolved with a conflicting value.
    DependencyConflict {
        /// The dependency in question.
        dependency: AgentTaskId,
    },
    /// An outcome was recorded for a dependency the task does not declare.
    UnknownDependency {
        /// The dependency in question.
        dependency: AgentTaskId,
    },
    /// Inline content exceeded the inline bound and belongs behind an artifact
    /// reference.
    ContentTooLarge {
        /// The size of the rejected content, in bytes.
        bytes: usize,
        /// The maximum accepted size, in bytes.
        maximum: usize,
    },
    /// The materialized task record would exceed its bound.
    MaterializedStateTooLarge {
        /// The size of the rejected record, in bytes.
        bytes: usize,
        /// The maximum accepted size, in bytes.
        maximum: usize,
    },
    /// A history sequence already holds a different entry.
    HistoryConflict {
        /// The contested sequence.
        sequence: AgentTaskHistorySequence,
    },
    /// The read cursor precedes the history the backend still retains, so
    /// resuming from it would silently skip entries
    /// ([specification 17.13](../../../docs/plans/rakka-agent/spec.md)). The
    /// reader resynchronizes from authoritative state and resumes at the floor.
    HistoryWindowExpired {
        /// The floor to resume from: the oldest sequence still retained at or
        /// past the reader's position, when anything is retained there.
        oldest_retained: Option<AgentTaskHistorySequence>,
    },
    /// The task owes its history sink more entries than it may hold, so it
    /// cannot transition again until the sink accepts them.
    HistoryBacklog {
        /// How many entries the task owes.
        pending: usize,
        /// The maximum it may owe.
        maximum: usize,
    },
    /// The agent's durable admission state could not be read.
    AgentRead {
        /// The agent whose state could not be read.
        agent: AgentId,
        /// The failure detail.
        message: String,
    },
    /// The deployment's work gate (issue #305) gave no usable answer about
    /// work for `agent`: it failed, or answered a hold code out of bound. A
    /// fault, not a refusal, and nothing was committed.
    ///
    /// Only a [`AgentTaskEntityCommand::CreateUnlessHeld`] creation returns
    /// it, because it cannot know whether to refuse. Everywhere else a fault
    /// decides nothing and fails nothing: the decision is skipped and asked
    /// again on the next settle pass.
    WorkGate {
        /// The agent the work was asked about.
        agent: AgentId,
        /// The gate's message, bounded like a refusal detail.
        message: String,
    },
    /// A result was decoded under a different task definition than it was
    /// accepted under.
    DefinitionMismatch {
        /// The definition and revision that were expected.
        expected: String,
        /// The definition and revision the record carried.
        actual: String,
    },
    /// A result was decoded under a different schema than it was accepted under.
    SchemaMismatch {
        /// The schema that was expected.
        expected: String,
        /// The schema the record carried.
        actual: String,
    },
    /// The accepted result is held behind an artifact reference and cannot be
    /// decoded without loading it.
    ResultBehindArtifact,
    /// A value could not be encoded.
    Encoding {
        /// The encoding failure detail.
        message: String,
    },
    /// A value could not be decoded.
    Decoding {
        /// The decoding failure detail.
        message: String,
    },
}

impl AgentTaskError {
    /// The stable machine-readable error code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Identity(error) => error.code(),
            Self::Schema(error) => error.code(),
            Self::Choreography(error) => error.code(),
            Self::Escrow(error) => error.code(),
            Self::Persistence(error) => error.code(),
            Self::InvalidDefinition { .. } => "invalid-task-definition",
            Self::NotCreated { .. } => "task-not-created",
            Self::AlreadyCreated { .. } => "task-already-created",
            Self::Terminal { .. } => "task-terminal",
            Self::MissingAssignee => "task-missing-assignee",
            Self::AgentTerminated { .. } => AGENT_TERMINATED_CODE,
            Self::WorkHeld { .. } => AGENT_WORK_HELD_CODE,
            Self::TeamNotAgentOwned => "task-team-not-agent-owned",
            Self::HandoffRefused { code, .. } => code,
            Self::SubmissionRefused { code, .. } => code,
            Self::TeamClaimRefused { code, .. } => code,
            Self::DelegationProvenanceInvalid { .. } => "task-delegation-provenance-invalid",
            Self::ContinuousWithoutGoal => "task-continuous-without-goal",
            Self::EpochWithoutParent => "task-epoch-without-parent",
            Self::EpochUndefined => "task-epoch-undefined",
            Self::EpochNotAgentOwned { .. } => "task-epoch-not-agent-owned",
            Self::Goal(error) => error.code(),
            Self::GoalEvaluatorWithoutRun { .. } => "task-goal-evaluator-without-run",
            Self::GoalNotCoordinated => "task-goal-not-coordinated",
            Self::GoalResumeUnrelieved { .. } => "task-goal-resume-unrelieved",
            Self::GoalWaitOwnedElsewhere { .. } => "task-goal-wait-owned-elsewhere",
            Self::GoalDecisionUnattested => "task-goal-decision-unattested",
            Self::Wake(error) => error.code(),
            Self::WakeTimer(error) => error.code(),
            Self::WakeNotContinuous => "task-wake-not-continuous",
            Self::WakeGoalMismatch { .. } => "task-wake-goal-mismatch",
            Self::WakeOperationMismatch => "task-wake-operation-mismatch",
            Self::ScheduleNotMonotonic { .. } => "task-schedule-not-monotonic",
            Self::WakePolicyNotNewer { .. } => "task-wake-policy-not-newer",
            Self::TaskIdTooLong { .. } => "task-id-too-long",
            Self::NotReady => "task-admission-not-resolved",
            Self::DependencyCycle { .. } => "task-dependency-cycle",
            Self::DependencyDepthExceeded { .. } => "task-dependency-depth-exceeded",
            Self::DependencyLimitExceeded { .. } => "task-dependency-limit-exceeded",
            Self::DependencyConflict { .. } => "task-dependency-conflict",
            Self::UnknownDependency { .. } => "task-unknown-dependency",
            Self::ContentTooLarge { .. } => "task-content-too-large",
            Self::MaterializedStateTooLarge { .. } => TASK_STATE_TOO_LARGE_CODE,
            Self::HistoryConflict { .. } => "task-history-conflict",
            Self::HistoryWindowExpired { .. } => "task-history-window-expired",
            Self::HistoryBacklog { .. } => "task-history-backlog",
            Self::AgentRead { .. } => "task-agent-read-failed",
            Self::WorkGate { .. } => "task-work-gate-failed",
            Self::DefinitionMismatch { .. } => "task-definition-mismatch",
            Self::SchemaMismatch { .. } => "task-schema-mismatch",
            Self::ResultBehindArtifact => "task-result-behind-artifact",
            Self::Encoding { .. } => "task-encoding-failed",
            Self::Decoding { .. } => "task-decoding-failed",
        }
    }
}

impl Display for AgentTaskError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity(error) => Display::fmt(error, f),
            Self::Schema(error) => Display::fmt(error, f),
            Self::Choreography(error) => Display::fmt(error, f),
            Self::Escrow(error) => Display::fmt(error, f),
            Self::Persistence(error) => Display::fmt(error, f),
            Self::InvalidDefinition { detail } => {
                write!(f, "the task definition is not bounded: {detail}")
            }
            Self::NotCreated { scope } => write!(f, "task {scope} is not created"),
            Self::AlreadyCreated { scope } => write!(f, "task {scope} is already created"),
            Self::Terminal { status } => write!(
                f,
                "the task is {status} and accepts no further transition"
            ),
            Self::MissingAssignee => {
                write!(f, "an agent-owned task must name the agent it is created for")
            }
            Self::AgentTerminated { agent } => write!(
                f,
                "agent {agent} is terminated, so no task may be created for it"
            ),
            Self::WorkHeld { agent, code } => write!(
                f,
                "the deployment's work gate holds work for agent {agent} ({code}), so the task \
                 was not created"
            ),
            Self::TeamNotAgentOwned => write!(
                f,
                "a board-governed creation requires an agent-owned definition; a human-owned \
                 task takes no assignee for a claim to name"
            ),
            Self::HandoffRefused { code, message } => {
                write!(f, "the handoff was refused ({code}): {message}")
            }
            Self::SubmissionRefused { code, message } => {
                write!(f, "the submission was refused ({code}): {message}")
            }
            Self::TeamClaimRefused { code, message } => {
                write!(f, "the team claim was refused ({code}): {message}")
            }
            Self::DelegationProvenanceInvalid { message } => {
                write!(f, "the creation's delegation provenance is invalid: {message}")
            }
            Self::ContinuousWithoutGoal => {
                write!(f, "a continuous-mode task must bind the goal its controller drives")
            }
            Self::EpochWithoutParent => write!(
                f,
                "an epoch task must bind the parent controller that admitted its wake"
            ),
            Self::EpochUndefined => write!(
                f,
                "the continuous goal declares no epoch contract, so no epoch can be admitted"
            ),
            Self::EpochNotAgentOwned { definition } => write!(
                f,
                "epoch definition {definition} is not agent-owned: an epoch is a child task \
                 and run, which only an agent-owned definition has"
            ),
            Self::Goal(error) => Display::fmt(error, f),
            Self::GoalEvaluatorWithoutRun { evaluator } => write!(
                f,
                "the goal names evaluator {evaluator}, but a human-owned root with no epochs \
                 never has a run to evaluate it, so its goal could never be decided on its \
                 criteria"
            ),
            Self::GoalNotCoordinated => write!(
                f,
                "a goal command addresses a task that does not coordinate a goal"
            ),
            Self::GoalResumeUnrelieved { exhaustion } => write!(
                f,
                "the resume leaves the goal exhausted: {exhaustion}"
            ),
            Self::GoalWaitOwnedElsewhere { code } => write!(
                f,
                "the wait on record ({code}) is owned by the other resume door"
            ),
            Self::GoalDecisionUnattested => write!(
                f,
                "the spec configures an evaluator, so a criteria decision may only arrive \
                 through the goal-evaluation exchange"
            ),
            Self::Wake(error) => Display::fmt(error, f),
            Self::WakeTimer(error) => Display::fmt(error, f),
            Self::WakeNotContinuous => write!(
                f,
                "a wake command addresses a task that does not coordinate a continuous goal"
            ),
            Self::WakeGoalMismatch { offered } => write!(
                f,
                "the wake was constructed for goal {offered}, which this task does not bind"
            ),
            Self::WakeOperationMismatch => write!(
                f,
                "the command's operation id is not the one its own wake binding derives"
            ),
            Self::ScheduleNotMonotonic { offered, current } => write!(
                f,
                "a schedule update must move strictly forward: revision {offered} does not follow {current}"
            ),
            Self::WakePolicyNotNewer { offered, current } => write!(
                f,
                "a wake-policy update must move strictly forward: revision {offered} does not follow {current}"
            ),
            Self::TaskIdTooLong { length, maximum } => write!(
                f,
                "the task id is {length} bytes, and an agent-owned task id may use at most {maximum} so the run ids derived from it stay valid"
            ),
            Self::NotReady => write!(
                f,
                "the agent's admission state was not resolved before the assignment decision"
            ),
            Self::DependencyCycle { dependency } => write!(
                f,
                "a dependency on {dependency} would make the task graph cyclic"
            ),
            Self::DependencyDepthExceeded { depth, maximum } => write!(
                f,
                "a dependency declared {depth} ancestors, which exceeds the maximum depth {maximum}"
            ),
            Self::DependencyLimitExceeded { maximum } => write!(
                f,
                "a task may declare at most {maximum} dependencies"
            ),
            Self::DependencyConflict { dependency } => write!(
                f,
                "dependency {dependency} was redeclared or resolved with a conflicting value"
            ),
            Self::UnknownDependency { dependency } => write!(
                f,
                "the task does not declare a dependency on {dependency}"
            ),
            Self::ContentTooLarge { bytes, maximum } => write!(
                f,
                "inline content is {bytes} bytes, which exceeds the {maximum} byte limit; it belongs behind an artifact reference"
            ),
            Self::MaterializedStateTooLarge { bytes, maximum } => write!(
                f,
                "the materialized task record is {bytes} bytes, which exceeds the {maximum} byte limit"
            ),
            Self::HistoryConflict { sequence } => write!(
                f,
                "history sequence {sequence} already holds a different entry"
            ),
            Self::HistoryWindowExpired { oldest_retained } => match oldest_retained {
                Some(oldest) => write!(
                    f,
                    "the history cursor precedes the retained window, which starts at sequence {oldest}; resynchronize from authoritative state"
                ),
                None => f.write_str(
                    "the history cursor precedes the retained window, which holds nothing; resynchronize from authoritative state",
                ),
            },
            Self::HistoryBacklog { pending, maximum } => write!(
                f,
                "the task owes its history sink {pending} entries, the most it may hold is {maximum}, and it may not transition again until the sink accepts them"
            ),
            Self::AgentRead { agent, message } => write!(
                f,
                "the durable admission state of agent {agent} could not be read: {message}"
            ),
            Self::WorkGate { agent, message } => write!(
                f,
                "the deployment's work gate gave no usable answer about work for agent {agent}: {message}"
            ),
            Self::DefinitionMismatch { expected, actual } => write!(
                f,
                "the result was accepted under task definition {actual} but was decoded as {expected}"
            ),
            Self::SchemaMismatch { expected, actual } => write!(
                f,
                "the result was accepted under schema {actual} but was decoded as {expected}"
            ),
            Self::ResultBehindArtifact => write!(
                f,
                "the accepted result is held behind an artifact reference and must be loaded through a bounded adapter"
            ),
            Self::Encoding { message } => write!(f, "a task value could not be encoded: {message}"),
            Self::Decoding { message } => write!(f, "a task value could not be decoded: {message}"),
        }
    }
}

impl Error for AgentTaskError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Identity(error) => Some(error),
            Self::Schema(error) => Some(error),
            Self::Choreography(error) => Some(error),
            Self::Escrow(error) => Some(error),
            Self::Persistence(error) => Some(error),
            Self::Wake(error) => Some(error),
            _ => None,
        }
    }
}

impl From<AgentWakeError> for AgentTaskError {
    fn from(error: AgentWakeError) -> Self {
        Self::Wake(error)
    }
}

impl From<AgentGoalError> for AgentTaskError {
    fn from(error: AgentGoalError) -> Self {
        Self::Goal(error)
    }
}

impl From<AgentIdentityError> for AgentTaskError {
    fn from(error: AgentIdentityError) -> Self {
        Self::Identity(error)
    }
}

impl From<AgentSchemaError> for AgentTaskError {
    fn from(error: AgentSchemaError) -> Self {
        Self::Schema(error)
    }
}

impl From<AgentChoreographyError> for AgentTaskError {
    fn from(error: AgentChoreographyError) -> Self {
        Self::Choreography(Box::new(error))
    }
}

impl From<AgentEscrowError> for AgentTaskError {
    fn from(error: AgentEscrowError) -> Self {
        Self::Escrow(error)
    }
}

impl From<DurableError> for AgentTaskError {
    fn from(error: DurableError) -> Self {
        Self::Persistence(error)
    }
}

impl From<AgentTaskError> for AgentChoreographyError {
    fn from(error: AgentTaskError) -> Self {
        match error {
            AgentTaskError::Identity(error) => Self::Identity(error),
            AgentTaskError::Schema(error) => Self::Schema(error),
            AgentTaskError::Choreography(error) => *error,
            AgentTaskError::Persistence(error) => Self::Persistence(error),
            other => Self::PayloadEncoding {
                message: other.to_string(),
            },
        }
    }
}

#[cfg(test)]
mod refused_epoch_creation_tests {
    use super::*;

    #[test]
    fn an_epoch_child_maps_back_to_its_wake() {
        let wake = AgentWakeId::new("wake-0f3a9c27b1d4").expect("a valid wake id");
        let child = epoch_escrow_child(&wake).expect("the child derives");
        assert_eq!(child.as_str(), "epoch-0f3a9c27b1d4-gen-1");
        assert_eq!(epoch_wake_for_escrow_child(&child), Some(wake));
    }

    #[test]
    fn a_non_epoch_child_maps_to_no_wake() {
        for id in ["task-1-gen-1", "epoch-x-gen-2", "epoch--gen-1"] {
            let child = AgentEscrowChildId::new(id).expect("a valid child id");
            assert_eq!(epoch_wake_for_escrow_child(&child), None, "{id}");
        }
    }
}

/// What a board task answers its team, for the team's own size tests: the real
/// answer, so the team counts what a task sends and not a copy of its format.
#[cfg(test)]
pub(crate) mod team_claim_answers {
    use super::*;

    /// Answers `envelope`, a claim or a release, as a task that already
    /// accepted the claim under `member` and whose run now waits for input,
    /// the longest of the statuses an answer names.
    pub(crate) fn after_acceptance(
        envelope: &AgentExchangeEnvelope,
        member: &AgentId,
    ) -> AgentExchangeResult {
        let command: crate::coordination::AgentTeamClaimCommand = envelope
            .payload()
            .decode(crate::coordination::AGENT_TEAM_CLAIM_PAYLOAD_TYPE)
            .expect("the claim decodes");
        let now = AgentTimestampMillis::new(1);
        // Not the task the envelope names: a board takes ids longer than a
        // task may have, and no answer to a claim carries the task's id.
        let scope = AgentTaskScope::new(
            command.team.tenant().clone(),
            AgentTaskId::new("board-task").expect("the task id is valid"),
        )
        .expect("the scope is valid");
        let schema = |id: &str| {
            AgentSchemaRef::new(
                AgentSchemaId::new(id).expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            )
        };
        let mut state = AgentTaskState::uncreated(scope, now);
        create_task(
            &mut state,
            &AgentOperationId::new(AgentOperationKind::TaskCreation, ["create"])
                .expect("the operation id derives"),
            AgentTaskCreation {
                definition: AgentTaskDefinition::new(
                    AgentTaskDefinitionId::new("triage").expect("the definition id is valid"),
                    "Triage one ticket.",
                    schema("in"),
                    schema("out"),
                )
                .expect("the definition is valid"),
                input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                    .expect("the input is inline-bounded"),
                assignee: None,
                team: Some(command.team.team().clone()),
                goal: None,
                goal_mode: Default::default(),
                goal_spec: None,
                parent: None,
                dependencies: Vec::new(),
                escrow: None,
                wake: None,
                delegation: None,
                telemetry: Default::default(),
            },
            now,
        )
        .expect("the board task creates");
        let task = state.task.as_mut().expect("the task exists");
        task.status = AgentTaskStatus::WaitingForInput;
        task.team_claim_fence = command.epoch;
        task.team_claim = Some(Box::new(AgentTaskTeamClaim {
            claim: command.claim.clone(),
            team: command.team.clone(),
            member: member.clone(),
            epoch: command.epoch,
            target_generation: None,
            status: AgentTaskTeamClaimStatus::Accepted,
            result_settled: true,
            recorded_at: now,
            settled_at: Some(now),
        }));
        apply_team_claim(&mut state, envelope, now)
    }
}

#[cfg(test)]
mod team_claim_bounds_tests {
    use super::*;
    use crate::coordination::{
        team_claim_id_for, team_claim_operation_id, AgentTeamClaimAction, AgentTeamClaimCommand,
        AGENT_TEAM_CLAIM_PAYLOAD_TYPE,
    };
    use crate::identity::{AgentTeamId, AgentTeamScope};

    #[test]
    fn a_claim_refused_for_bounds_persists_no_partial_mutation() {
        let tenant = TenantId::new("acme");
        let task_id = AgentTaskId::new("board-task").expect("the task id is valid");
        let scope =
            AgentTaskScope::new(tenant.clone(), task_id.clone()).expect("the scope is valid");
        let team_scope = AgentTeamScope::new(
            tenant.clone(),
            AgentTeamId::new("support-team").expect("the team id is valid"),
        )
        .expect("the team scope is valid");
        let member = AgentId::new("worker-a").expect("the member id is valid");

        let mut state = AgentTaskState::uncreated(scope.clone(), AgentTimestampMillis::new(1));
        let create_op = AgentOperationId::new(
            AgentOperationKind::TaskCreation,
            ["acme", "board-task", "1"],
        )
        .expect("the operation id derives");
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("triage").expect("the definition id is valid"),
            "Triage one ticket.",
            AgentSchemaRef::new(
                AgentSchemaId::new("in").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
            AgentSchemaRef::new(
                AgentSchemaId::new("out").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
        )
        .expect("the definition is valid");
        let creation = AgentTaskCreation {
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
            team: Some(team_scope.team().clone()),
            goal: None,
            goal_mode: Default::default(),
            goal_spec: None,
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        };
        create_task(
            &mut state,
            &create_op,
            creation,
            AgentTimestampMillis::new(1),
        )
        .expect("the board task creates");

        // Inflate the record to one byte under its cap, bypassing the
        // admission reserve the way a lifetime of zero-reserve growth would:
        // the recorded claim itself must push it over.
        {
            let task = state.task.as_mut().expect("the task exists");
            let size = task.materialized_size_bytes();
            let previous = task.definition.description.len();
            task.definition.description =
                "x".repeat(AGENT_TASK_MATERIALIZED_MAX_BYTES - 1 - size + previous);
        }

        let claim =
            team_claim_id_for(&team_scope, &task_id, &member, 1).expect("the claim id derives");
        let command = AgentTeamClaimCommand {
            team: team_scope.clone(),
            claim: claim.clone(),
            task: task_id,
            epoch: 1,
            action: AgentTeamClaimAction::Claim {
                member: member.clone(),
            },
            policy_revision: AgentRevisionNumber::INITIAL,
            lease_expires_at: AgentTimestampMillis::new(300_000),
        };
        let operation = team_claim_operation_id(&tenant, &claim).expect("the operation derives");
        let envelope = AgentExchangeEnvelope::new(
            operation.clone(),
            AgentExchangeKind::TeamClaim,
            AgentEntityAddress::Team(team_scope),
            AgentEntityAddress::Task(scope),
            AgentExchangePayload::encode(AGENT_TEAM_CLAIM_PAYLOAD_TYPE, &command)
                .expect("the payload encodes"),
            AgentCorrelationId::new(operation.as_str()),
            AgentTimestampMillis::new(2),
        )
        .expect("the envelope builds");

        let before = state.clone();
        let result = apply_team_claim(&mut state, &envelope, AgentTimestampMillis::new(2));
        assert_eq!(
            result.status().rejection_code(),
            Some("task-state-too-large"),
            "the oversized record refuses the claim"
        );
        assert_eq!(
            state, before,
            "a bounds refusal persists no partial mutation: the board treats \
             a definitive refusal as proof no claim was recorded"
        );
    }

    #[test]
    fn a_conversation_notice_refused_for_bounds_persists_no_partial_mutation() {
        let (tenant, task_id, scope, mut state) = board_task_world();
        // Inflate the record to one byte under its cap, so the recorded cell
        // itself must push it over.
        inflate_record_to(&mut state, AGENT_TASK_MATERIALIZED_MAX_BYTES - 1);
        let envelope = conversation_notice(
            &tenant,
            &task_id,
            &scope,
            "design-review",
            AgentTimestampMillis::new(2),
        );

        let before = state.clone();
        let result =
            apply_conversation_terminal(&mut state, &envelope, AgentTimestampMillis::new(2));
        assert_eq!(
            result.result().status().rejection_code(),
            Some("task-state-too-large"),
            "the oversized record refuses the notice"
        );
        assert_eq!(
            state, before,
            "a bounds refusal persists no partial mutation: the conversation \
             treats this refusal as proof nothing was recorded"
        );
    }

    #[test]
    fn a_conversation_notice_refused_on_the_reserve_converges_once_the_task_terminalizes() {
        // The receiver's own bound is what moves: a pre-terminal task is
        // charged the growth headroom its remaining lifecycle needs, and a
        // terminal one is charged nothing, so a record inside the reserve
        // window refuses the cell now and admits the byte-identical cell
        // once the task ends. That is why the shared classifier leaves
        // `task-state-too-large` outstanding — settling on it would quiesce
        // both ends over a refusal the receiver is about to stop making, and
        // the provenance would be lost for good.
        const SLACK: usize = 3 * 1024;
        const {
            assert!(
                SLACK < AGENT_TASK_STATE_GROWTH_RESERVE_BYTES,
                "the record must sit inside the reserve window and still under the cap"
            );
        }

        let (tenant, task_id, scope, mut state) = board_task_world();
        inflate_record_to(&mut state, AGENT_TASK_MATERIALIZED_MAX_BYTES - SLACK);
        let envelope = conversation_notice(
            &tenant,
            &task_id,
            &scope,
            "design-review",
            AgentTimestampMillis::new(2),
        );

        let pre_terminal = state.clone();
        let refused =
            apply_conversation_terminal(&mut state, &envelope, AgentTimestampMillis::new(2));
        assert_eq!(
            refused.result().status().rejection_code(),
            Some("task-state-too-large"),
            "a live task is charged the growth reserve its own lifecycle needs"
        );
        assert_eq!(state, pre_terminal, "the refusal recorded nothing");
        assert!(
            !crate::coordination::conversation_terminal_notice_refusal_settles(
                "task-state-too-large"
            ),
            "so the notice stays outstanding at the conversation, and the \
             receiver never memoizes it, instead of both ends quiescing"
        );

        // The task terminalizes. The growth the reserve was held for has
        // happened, the reserve drops to zero, and the same cell fits.
        state.task.as_mut().expect("the task exists").status = AgentTaskStatus::Completed;
        let accepted =
            apply_conversation_terminal(&mut state, &envelope, AgentTimestampMillis::new(3));
        assert!(
            accepted.result().is_accepted(),
            "the terminal task admits the very cell it just refused"
        );
        let task = state.task.as_ref().expect("the task exists");
        assert_eq!(
            task.conversation
                .as_deref()
                .expect("the provenance cell stands")
                .conversation
                .as_str(),
            "design-review"
        );
        assert_eq!(task.conversations, 1);
    }

    #[test]
    fn a_stale_notice_never_regresses_the_latest_conversation_cell() {
        // The cell is latest-only and `ended_at` is the only ordering the
        // task has, so it must be monotonic. An older conversation's notice
        // re-driven after its operation aged out of the bounded applied ring
        // — its reply lost, 64 exchanges ago on a task with dependents and
        // board traffic — must not take the cell back from a newer
        // conversation or re-count itself. `get_task` reassembles the public
        // echo from this cell on every read, so a regression heals the
        // projection to the wrong conversation for as long as the task lives.
        let (tenant, task_id, scope, mut state) = board_task_world();
        let early = conversation_notice(
            &tenant,
            &task_id,
            &scope,
            "design-review",
            AgentTimestampMillis::new(10),
        );
        let late = conversation_notice(
            &tenant,
            &task_id,
            &scope,
            "retro",
            AgentTimestampMillis::new(20),
        );

        for (envelope, at) in [(&early, 11), (&late, 21)] {
            assert!(
                apply_conversation_terminal(&mut state, envelope, AgentTimestampMillis::new(at))
                    .result()
                    .is_accepted(),
                "both conversations record in order"
            );
        }
        let task = state.task.as_ref().expect("the task exists");
        assert_eq!(
            task.conversation
                .as_deref()
                .expect("the cell stands")
                .conversation
                .as_str(),
            "retro"
        );
        assert_eq!(task.conversations, 2);

        // The older conversation re-drives past the applied window.
        let settled = state.clone();
        let replayed =
            apply_conversation_terminal(&mut state, &early, AgentTimestampMillis::new(30));
        assert!(
            replayed.result().is_accepted(),
            "a stale notice still settles — it simply records nothing"
        );
        assert_eq!(
            state, settled,
            "the cell and the counter stay exactly where the newer notice left them"
        );
    }

    #[test]
    fn a_notice_refused_on_the_dependency_ceiling_settles_definitively() {
        // `check_bounds` has two exits and they classify opposite ways. The
        // size bound relaxes when the task terminalizes, so it waits. The
        // dependency ceiling never does: the map only grows, and recording a
        // conversation cell does not touch it, so this refusal is identical
        // forever. Left unclassified it would re-run this arm — and the
        // durable write the accept path makes even under a refusal — on
        // every settle pass for the life of both entities.
        let (tenant, task_id, scope, mut state) = board_task_world();
        // A definition refresh that lowered the ceiling under a record
        // already holding a dependency; the record itself is well within its
        // size bound.
        {
            let task = state.task.as_mut().expect("the task exists");
            let upstream = AgentTaskId::new("upstream").expect("the task id is valid");
            task.dependencies.insert(
                upstream.clone(),
                AgentTaskDependency {
                    dependency: upstream,
                    policy: AgentDependencyFailurePolicy::default(),
                    outcome: None,
                    declared_by: AgentOperationId::new(
                        AgentOperationKind::TaskCreation,
                        ["acme", "board-task", "1"],
                    )
                    .expect("the operation id derives"),
                    declared_at: AgentTimestampMillis::new(1),
                    registration_settled: false,
                },
            );
            task.definition.limits.max_dependencies = 0;
        }

        let before = state.clone();
        let refusal = apply_conversation_terminal(
            &mut state,
            &conversation_notice(
                &tenant,
                &task_id,
                &scope,
                "design-review",
                AgentTimestampMillis::new(2),
            ),
            AgentTimestampMillis::new(3),
        );
        assert_eq!(
            refusal.result().status().rejection_code(),
            Some("task-dependency-limit-exceeded"),
            "the other bound exit answers under its own code"
        );
        assert_eq!(state, before, "and records nothing");
        assert!(
            crate::coordination::conversation_terminal_notice_refusal_settles(
                "task-dependency-limit-exceeded"
            ),
            "a bound this exchange can never satisfy is definitive, unlike \
             the size bound it merely has to wait out"
        );
        assert!(
            !crate::coordination::conversation_terminal_notice_refusal_settles(
                "task-state-too-large"
            ),
            "the two exits of one check must not classify the same way"
        );
    }

    /// One created, board-governed task and the coordinates its conversation
    /// notices are addressed with.
    fn board_task_world() -> (TenantId, AgentTaskId, AgentTaskScope, AgentTaskState) {
        let tenant = TenantId::new("acme");
        let task_id = AgentTaskId::new("board-task").expect("the task id is valid");
        let scope =
            AgentTaskScope::new(tenant.clone(), task_id.clone()).expect("the scope is valid");

        let mut state = AgentTaskState::uncreated(scope.clone(), AgentTimestampMillis::new(1));
        let create_op = AgentOperationId::new(
            AgentOperationKind::TaskCreation,
            ["acme", "board-task", "1"],
        )
        .expect("the operation id derives");
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("triage").expect("the definition id is valid"),
            "Triage one ticket.",
            AgentSchemaRef::new(
                AgentSchemaId::new("in").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
            AgentSchemaRef::new(
                AgentSchemaId::new("out").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
        )
        .expect("the definition is valid");
        let creation = AgentTaskCreation {
            definition,
            input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
            team: Some(AgentTeamId::new("support-team").expect("the id is valid")),
            goal: None,
            goal_mode: Default::default(),
            goal_spec: None,
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        };
        create_task(
            &mut state,
            &create_op,
            creation,
            AgentTimestampMillis::new(1),
        )
        .expect("the board task creates");
        (tenant, task_id, scope, state)
    }

    /// Pads the task's description until its materialized record measures
    /// exactly `bytes`, so a bound check lands where the test needs it.
    fn inflate_record_to(state: &mut AgentTaskState, bytes: usize) {
        let task = state.task.as_mut().expect("the task exists");
        let size = task.materialized_size_bytes();
        let previous = task.definition.description.len();
        task.definition.description = "x".repeat(bytes - size + previous);
        assert_eq!(
            task.materialized_size_bytes(),
            bytes,
            "the padding lands on the byte the test asked for"
        );
    }

    /// The terminal-notice envelope one conversation drives onto the task.
    fn conversation_notice(
        tenant: &TenantId,
        task_id: &AgentTaskId,
        task: &AgentTaskScope,
        conversation: &str,
        ended_at: AgentTimestampMillis,
    ) -> AgentExchangeEnvelope {
        let conversation_scope = crate::identity::AgentConversationScope::new(
            tenant.clone(),
            crate::identity::AgentConversationId::new(conversation)
                .expect("the conversation id is valid"),
        )
        .expect("the conversation scope is valid");
        let notice = crate::coordination::AgentConversationTerminalNotice {
            conversation: conversation_scope.clone(),
            task: task_id.clone(),
            status: crate::conversation::AgentConversationStatus::Ended,
            terminal_reason: crate::conversation::AgentConversationTerminalReason::RoundsComplete,
            rounds_completed: 1,
            turns_recorded: 2,
            ended_at,
        };
        let operation = crate::coordination::conversation_terminal_notice_operation_id(
            tenant,
            conversation_scope.conversation(),
        )
        .expect("the operation derives");
        AgentExchangeEnvelope::new(
            operation.clone(),
            AgentExchangeKind::ConversationTerminalNotice,
            AgentEntityAddress::Conversation(conversation_scope),
            AgentEntityAddress::Task(task.clone()),
            AgentExchangePayload::encode(
                crate::coordination::AGENT_CONVERSATION_TERMINAL_NOTICE_PAYLOAD_TYPE,
                &notice,
            )
            .expect("the payload encodes"),
            AgentCorrelationId::new(operation.as_str()),
            AgentTimestampMillis::new(2),
        )
        .expect("the envelope builds")
    }
}

#[cfg(test)]
mod epoch_result_tests {
    use rakka_agent_workflow::{AgentAuditEventId, PrincipalRef};

    use super::*;
    use crate::definition::AgentPolicyRef;
    use crate::definition::AgentRevisionProvenance;
    use crate::goal::AgentEpochSpec;
    use crate::wake::{AgentWakeOccurrence, AgentWakePolicy, AgentWakeTriggerKind};

    fn ts(at: u64) -> AgentTimestampMillis {
        AgentTimestampMillis::new(at)
    }

    fn schema(id: &str) -> AgentSchemaRef {
        AgentSchemaRef::new(
            AgentSchemaId::new(id).expect("the schema id is valid"),
            AgentRevisionNumber::INITIAL,
        )
    }

    fn definition() -> AgentTaskDefinition {
        AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("reconcile").expect("the definition id is valid"),
            "Reconcile one nightly window.",
            schema("epoch-input"),
            schema("epoch-result"),
        )
        .expect("the definition is valid")
    }

    fn continuous_mode() -> AgentGoalMode {
        let mut budget = AgentBudgetAllocation::unbounded();
        budget.set(crate::budget::AgentBudgetDimension::ModelCalls, Some(8));
        let policy =
            AgentWakePolicy::new([AgentWakeTriggerKind::DurableTimer], budget, Some(60_000))
                .expect("the policy is valid");
        let provenance = AgentRevisionProvenance {
            principal: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "test".to_string(),
                display_name: None,
            },
            accepted_at: ts(1),
            causation_id: AgentCausationId::new("cause-1"),
            audit_ref: AgentAuditEventId::new("audit-1"),
        };
        AgentGoalMode::Continuous(Box::new(crate::goal::AgentContinuousGoalSpec {
            schedule_revision: ScheduleRevision::INITIAL,
            wake_policy: AgentWakePolicyRevision::initial(policy, provenance)
                .expect("the revision is valid"),
            health_condition: AgentPolicyRef::new("health").expect("the policy ref is valid"),
            epoch: Some(Box::new(AgentEpochSpec {
                definition: definition(),
                assignee: AgentId::new("worker").expect("the agent id is valid"),
                observation_scope: None,
            })),
        }))
    }

    fn binding(due_at: u64) -> AgentWakeBinding {
        AgentWakeBinding::new(
            TenantId::new("acme"),
            AgentGoalId::new("nightly").expect("the goal id is valid"),
            ScheduleRevision::INITIAL,
            AgentWakeOccurrence::Scheduled { due_at: ts(due_at) },
            AgentWakeTriggerKind::DurableTimer,
            ts(due_at),
            AgentRevisionNumber::INITIAL,
        )
        .expect("the binding is valid")
    }

    #[test]
    fn a_refused_epoch_result_persists_no_partial_mutation() {
        let tenant = TenantId::new("acme");
        let scope = AgentTaskScope::new(
            tenant.clone(),
            AgentTaskId::new("root").expect("the task id is valid"),
        )
        .expect("the scope is valid");
        let mut state = AgentTaskState::uncreated(scope.clone(), ts(1));
        let create_op =
            AgentOperationId::new(AgentOperationKind::TaskCreation, ["acme", "root", "1"])
                .expect("the operation id derives");
        let creation = AgentTaskCreation {
            definition: definition().with_ownership(AgentTaskOwnership::Human),
            input: AgentTaskContent::inline(serde_json::json!({ "goal": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
            team: None,
            goal: Some(AgentGoalId::new("nightly").expect("the goal id is valid")),
            goal_mode: continuous_mode(),
            goal_spec: None,
            parent: None,
            dependencies: Vec::new(),
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        };
        create_task(&mut state, &create_op, creation, ts(1)).expect("the control task creates");

        // One occurrence admits and one parks behind it, so the epoch result
        // below has both an escrow settlement and a promotion to run.
        let first = binding(1_000);
        let admit_op = first
            .admission_operation_id()
            .expect("the admission id derives");
        admit_wake(&mut state, &admit_op, first.clone(), ts(1_010))
            .expect("the first occurrence admits");
        let second = binding(120_000);
        let admit_op = second
            .admission_operation_id()
            .expect("the admission id derives");
        admit_wake(&mut state, &admit_op, second, ts(120_010))
            .expect("the second occurrence parks");

        // Make the promotion fail *after* the settlement and the release have
        // already mutated: strip the epoch contract, so owing the promoted
        // occurrence's creation refuses `task-epoch-undefined` mid-sequence.
        {
            let task = state.task.as_mut().expect("the task exists");
            let AgentGoalMode::Continuous(spec) = &mut task.goal_mode else {
                panic!("the goal is continuous");
            };
            spec.epoch = None;
        }

        let before = state.clone();
        let wake = first.wake_id().clone();
        let epoch_task = epoch_task_id_for_wake(&wake).expect("the epoch task derives");
        let result = AgentEpochResult {
            wake: wake.clone(),
            task: epoch_task.clone(),
            status: AgentTaskStatus::Completed,
            consumed: AgentBudgetConsumption::zero(),
            result_digest: None,
            verdict: None,
        };
        let operation_id = epoch_result_operation_id(
            &tenant,
            &AgentGoalId::new("nightly").expect("the goal id is valid"),
            &wake,
        )
        .expect("the result operation id derives");
        let payload = AgentExchangePayload::encode(AGENT_EPOCH_RESULT_PAYLOAD_TYPE, &result)
            .expect("the result encodes");
        let envelope = AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::EpochResult,
            AgentEntityAddress::Task(
                AgentTaskScope::new(tenant, epoch_task).expect("the epoch scope is valid"),
            ),
            AgentEntityAddress::Task(scope),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            ts(200_000),
        )
        .expect("the envelope is valid");

        let transition = apply_epoch_result(&mut state, &envelope, ts(200_000));
        assert_eq!(
            transition.result().status().rejection_code(),
            Some("task-epoch-undefined"),
            "the mid-sequence failure refuses the exchange"
        );
        assert!(transition.owed().is_empty());
        assert_eq!(state, before, "a refusal persists no partial mutation");
    }

    /// An open epoch in the shape its root creates it (issue #293): a wake,
    /// the goal binding, no goal record, and an accepted assignment whose run
    /// reports to it. Returns the state and the run's scope.
    fn open_epoch() -> (AgentTaskState, AgentRunScope) {
        let (scope, mut task) = super::lifecycle_agent_tests::assigned_to_support();
        let generation = AgentAssignmentGeneration::new(1);
        let run = run_id_for_assignment(scope.task(), generation).expect("the run id derives");
        let agent = AgentId::new("support").expect("the agent id is valid");
        task.wake = Some(AgentWakeId::new("wake-0f3a9c27b1d4").expect("a valid wake id"));
        task.goal = Some(AgentGoalId::new("nightly").expect("the goal id is valid"));
        task.parent = Some(AgentTaskId::new("nightly-root").expect("the task id is valid"));
        task.status = AgentTaskStatus::InProgress;
        task.assignment = Some(AgentTaskAssignment {
            generation,
            agent: agent.clone(),
            run: run.clone(),
            status: AgentAssignmentStatus::Accepted,
            agent_definition_revision: AgentRevisionNumber::INITIAL,
            agent_settings_revision: AgentRevisionNumber::INITIAL,
            operation_id: assignment_operation_id(&scope, generation)
                .expect("the operation id derives"),
            assigned_at: ts(2),
        });
        let run_scope =
            AgentRunScope::new(scope.tenant().clone(), agent, run).expect("the scope is valid");
        let mut state = AgentTaskState::uncreated(scope, ts(1));
        state.task = Some(task);
        (state, run_scope)
    }

    fn verdict() -> crate::evaluation::AgentGoalEvaluationRecord {
        crate::evaluation::AgentGoalEvaluationRecord::new(
            AgentOperationId::new(
                AgentOperationKind::GoalEvaluation,
                ["acme", "support", "run", "t1", "s0", "g1"],
            )
            .expect("the record id derives"),
            AgentGoalId::new("nightly").expect("the goal id is valid"),
            AgentPolicyRef::new("nightly-evaluator").expect("the policy ref is valid"),
            crate::evaluation::AgentGoalEvaluationMethodKind::DeterministicAssertion,
            AgentRevisionNumber::INITIAL,
            crate::evaluation::AgentGoalEvaluationOutcome::Satisfied,
            "ok",
            Vec::new(),
            None,
            rakka_agent_workflow::AgentEffectId::new("effect-1"),
            crate::effect::AgentEffectGeneration::new(1),
            ts(3),
        )
        .expect("the record is valid")
    }

    /// The run's report of `record` to the task in `state`.
    fn report(
        state: &AgentTaskState,
        run: &AgentRunScope,
        record: &crate::evaluation::AgentGoalEvaluationRecord,
    ) -> AgentExchangeEnvelope {
        let operation_id = AgentOperationId::new(
            AgentOperationKind::GoalEvaluation,
            ["acme", "support", "report", "1"],
        )
        .expect("the operation id derives");
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::GoalEvaluation,
            AgentEntityAddress::Run(run.clone()),
            AgentEntityAddress::Task(state.scope.clone()),
            AgentExchangePayload::encode(AGENT_GOAL_EVALUATION_PAYLOAD_TYPE, record)
                .expect("the record encodes"),
            AgentCorrelationId::new(operation_id.as_str()),
            ts(4),
        )
        .expect("the envelope is valid")
    }

    /// An epoch that has ended keeps no verdict, even from a run its
    /// assignment still names: its result may already be owed, and the
    /// payload of an owed result must never change. No production end keeps
    /// the assignment today, so only a hand-built record reaches this.
    #[test]
    fn an_ended_epoch_keeps_no_verdict() {
        let (mut state, run) = open_epoch();
        state.task.as_mut().expect("the task exists").status = AgentTaskStatus::Failed;
        let envelope = report(&state, &run, &verdict());
        let transition = apply_goal_evaluation(&mut state, &envelope, ts(5));
        assert_eq!(
            transition.result().status().rejection_code(),
            Some("task-terminal")
        );
        assert!(state
            .task
            .as_ref()
            .expect("the task exists")
            .epoch_verdict
            .is_none());
    }

    /// A delegated child carries the goal binding but no wake: it is not an
    /// epoch, and its run's verdict is still not its to keep.
    #[test]
    fn a_delegated_child_still_refuses_a_verdict() {
        let (mut state, run) = open_epoch();
        state.task.as_mut().expect("the task exists").wake = None;
        let envelope = report(&state, &run, &verdict());
        let transition = apply_goal_evaluation(&mut state, &envelope, ts(5));
        assert_eq!(
            transition.result().status().rejection_code(),
            Some("task-goal-not-coordinated")
        );
    }

    /// The result an ended epoch owes its root carries the verdict it kept.
    #[test]
    fn an_ended_epochs_result_carries_its_kept_verdict() {
        let (mut state, _run) = open_epoch();
        let kept = verdict();
        {
            let task = state.task.as_mut().expect("the task exists");
            task.status = AgentTaskStatus::Completed;
            task.assignment = None;
            task.epoch_verdict = Some(Box::new(kept.clone()));
        }
        let envelope = owed_epoch_result(&state, ts(6))
            .expect("the result builds")
            .expect("an ended epoch with a closed ledger owes its result");
        let result: AgentEpochResult = envelope
            .payload()
            .decode(AGENT_EPOCH_RESULT_PAYLOAD_TYPE)
            .expect("the result decodes");
        assert_eq!(result.verdict.as_deref(), Some(&kept));
    }
}

#[cfg(test)]
mod digest_tests {
    use super::{AgentContentDigest, AgentDigestAlgorithm};
    use serde_json::json;

    #[test]
    fn a_digest_is_well_formed_only_in_its_algorithms_hex_form() {
        let of = |algorithm, value: &str| AgentContentDigest {
            algorithm,
            value: value.to_string(),
        };
        assert!(AgentContentDigest::sha256_of_bytes(b"x").is_well_formed());
        assert!(AgentContentDigest::of_bytes(b"x").is_well_formed());
        for malformed in [
            of(AgentDigestAlgorithm::Sha256, &"F".repeat(64)),
            of(AgentDigestAlgorithm::Sha256, &"f".repeat(63)),
            of(AgentDigestAlgorithm::Sha256, &"f".repeat(65)),
            of(
                AgentDigestAlgorithm::Sha256,
                &format!("{}g", "f".repeat(63)),
            ),
            of(AgentDigestAlgorithm::Sha256, ""),
            of(AgentDigestAlgorithm::Fnv1a128, &"f".repeat(64)),
            of(AgentDigestAlgorithm::Fnv1a128, &"é".repeat(16)),
        ] {
            assert!(!malformed.is_well_formed(), "{malformed}");
        }
    }

    #[test]
    fn sha256_matches_the_standard_vectors() {
        // FIPS 180-4 / RFC 6234 known-answer vectors.
        assert_eq!(
            AgentContentDigest::sha256_of_bytes(b"").value,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            AgentContentDigest::sha256_of_bytes(b"abc").value,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            AgentContentDigest::sha256_of_bytes(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            )
            .value,
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn the_cryptographic_digest_is_canonical_and_labelled() {
        let a = AgentContentDigest::sha256_of_json(&json!({"a": 1, "b": 2}));
        let b = AgentContentDigest::sha256_of_json(&json!({"b": 2, "a": 1}));
        assert_eq!(a, b, "key order must not change the digest");
        assert_eq!(a.algorithm, AgentDigestAlgorithm::Sha256);
        assert!(a.algorithm.is_cryptographic());
        assert!(!AgentDigestAlgorithm::Fnv1a128.is_cryptographic());
        assert_eq!(a.to_string(), format!("sha2-256:{}", a.value));
    }

    #[test]
    fn a_changed_argument_changes_the_cryptographic_digest() {
        let before = AgentContentDigest::sha256_of_json(&json!({"amount": 100}));
        let after = AgentContentDigest::sha256_of_json(&json!({"amount": 101}));
        assert_ne!(before, after);
    }
}

#[cfg(test)]
mod handoff_envelope_tests {
    //! The envelope a task's next assignment carries, at each state of a
    //! handoff (issue #142). No flow decides an assignment while a handoff
    //! is refused, so only a direct call can pin that a refused transfer
    //! gives no one an envelope.

    use super::*;
    use crate::delegation::AgentRunDelegationEnvelope;
    use crate::identity::{AgentHandoffId, KnowledgeSpaceId};

    /// A task with no goal, no delegation and no delegation ceilings on its
    /// definition: nothing gives it an envelope of its own.
    fn plain_task() -> (AgentTaskScope, AgentTask) {
        let scope = AgentTaskScope::new(
            TenantId::new("acme"),
            AgentTaskId::new("plain-task").expect("the task id is valid"),
        )
        .expect("the scope is valid");
        let mut state = AgentTaskState::uncreated(scope.clone(), AgentTimestampMillis::new(1));
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("triage").expect("the definition id is valid"),
            "Triage one ticket.",
            AgentSchemaRef::new(
                AgentSchemaId::new("in").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
            AgentSchemaRef::new(
                AgentSchemaId::new("out").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
        )
        .expect("the definition is valid");
        assert!(definition.delegation.is_none());
        create_task(
            &mut state,
            &AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                ["acme", "plain-task", "1"],
            )
            .expect("the operation id derives"),
            AgentTaskCreation {
                definition,
                input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                    .expect("the input is inline-bounded"),
                assignee: Some(AgentId::new("support").expect("the agent id is valid")),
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
            },
            AgentTimestampMillis::new(1),
        )
        .expect("the plain task creates");
        let task = state.task.expect("the task exists");
        (scope, task)
    }

    /// A handoff record at `status`, whose catalog statement is one space
    /// and one read capability.
    fn handoff(scope: &AgentTaskScope, status: AgentTaskHandoffStatus) -> AgentTaskHandoff {
        let generation = AgentAssignmentGeneration::new(1);
        AgentTaskHandoff {
            handoff: AgentHandoffId::new("handoff-1").expect("the handoff id is valid"),
            source_assignment: Box::new(AgentTaskAssignment {
                generation,
                agent: AgentId::new("support").expect("the agent id is valid"),
                run: run_id_for_assignment(scope.task(), generation).expect("the run id derives"),
                status: AgentAssignmentStatus::Accepted,
                agent_definition_revision: AgentRevisionNumber::INITIAL,
                agent_settings_revision: AgentRevisionNumber::INITIAL,
                operation_id: assignment_operation_id(scope, generation)
                    .expect("the operation id derives"),
                assigned_at: AgentTimestampMillis::new(2),
            }),
            target: AgentId::new("billing").expect("the agent id is valid"),
            target_generation: None,
            reason: "needs billing authority".to_string(),
            policy_revision: AgentRevisionNumber::INITIAL,
            context: Vec::new(),
            knowledge_spaces: BTreeSet::from([
                KnowledgeSpaceId::new("space-alpha").expect("the space id is valid")
            ]),
            read_capabilities: BTreeSet::from([
                crate::AgentCapabilityId::new("claims.read.a").expect("the capability is valid")
            ]),
            status,
            result_settled: false,
            recorded_at: AgentTimestampMillis::new(3),
            settled_at: None,
        }
    }

    #[test]
    fn a_plain_task_that_was_never_handed_off_has_no_envelope() {
        let (_, task) = plain_task();
        assert_eq!(delegation_envelope_for(&task), None);
    }

    #[test]
    fn a_handoff_in_progress_or_accepted_gives_a_plain_task_the_catalogs_statement() {
        for status in [
            AgentTaskHandoffStatus::Initiated,
            AgentTaskHandoffStatus::Accepted,
        ] {
            let (scope, mut task) = plain_task();
            let record = handoff(&scope, status);
            let expected = AgentRunDelegationEnvelope {
                knowledge_spaces: Some(record.knowledge_spaces.clone()),
                read_capabilities: Some(record.read_capabilities.clone()),
                ..Default::default()
            };
            task.handoff = Some(Box::new(record));

            assert_eq!(
                delegation_envelope_for(&task).as_deref(),
                Some(&expected),
                "the default envelope with the catalog's two statements and nothing else"
            );
        }
    }

    #[test]
    fn a_refused_handoff_gives_a_plain_task_no_envelope() {
        let (scope, mut task) = plain_task();
        task.handoff = Some(Box::new(handoff(
            &scope,
            AgentTaskHandoffStatus::Refused {
                code: "agent-not-instantiated".to_string(),
            },
        )));

        assert_eq!(delegation_envelope_for(&task), None);
    }
}

#[cfg(test)]
mod lifecycle_agent_tests {
    //! Which agent the settle pass reads to observe a termination (issue
    //! #231), over each posture of a constructed task. Every transition keeps
    //! a task's assignee and its assignment's agent equal, so only a direct
    //! call can pin that the assignment's agent is the one read.

    use super::*;
    use crate::definition::{AgentPolicyRef, AgentRevisionProvenance};
    use crate::goal::AgentEpochSpec;
    use crate::identity::{AgentHandoffId, AgentTeamClaimId, AgentTeamId, AgentTeamScope};
    use crate::wake::{AgentWakeOccurrence, AgentWakePolicy, AgentWakeTriggerKind};
    use rakka_agent_workflow::{AgentAuditEventId, PrincipalRef};

    fn agent(name: &str) -> AgentId {
        AgentId::new(name).expect("the agent id is valid")
    }

    /// An agent-owned task created for `support`, with no assignment yet.
    pub(super) fn assigned_to_support() -> (AgentTaskScope, AgentTask) {
        let scope = AgentTaskScope::new(
            TenantId::new("acme"),
            AgentTaskId::new("lifecycle-task").expect("the task id is valid"),
        )
        .expect("the scope is valid");
        let mut state = AgentTaskState::uncreated(scope.clone(), AgentTimestampMillis::new(1));
        let definition = AgentTaskDefinition::new(
            AgentTaskDefinitionId::new("triage").expect("the definition id is valid"),
            "Triage one ticket.",
            AgentSchemaRef::new(
                AgentSchemaId::new("in").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
            AgentSchemaRef::new(
                AgentSchemaId::new("out").expect("the schema id is valid"),
                AgentRevisionNumber::INITIAL,
            ),
        )
        .expect("the definition is valid");
        create_task(
            &mut state,
            &AgentOperationId::new(
                AgentOperationKind::TaskCreation,
                ["acme", "lifecycle-task", "1"],
            )
            .expect("the operation id derives"),
            AgentTaskCreation {
                definition,
                input: AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
                    .expect("the input is inline-bounded"),
                assignee: Some(agent("support")),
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
            },
            AgentTimestampMillis::new(1),
        )
        .expect("the task creates");
        let task = state.task.expect("the task exists");
        assert!(task.assignment.is_none());
        (scope, task)
    }

    fn assignment(scope: &AgentTaskScope, to: &str) -> AgentTaskAssignment {
        let generation = AgentAssignmentGeneration::new(1);
        AgentTaskAssignment {
            generation,
            agent: agent(to),
            run: run_id_for_assignment(scope.task(), generation).expect("the run id derives"),
            status: AgentAssignmentStatus::Accepted,
            agent_definition_revision: AgentRevisionNumber::INITIAL,
            agent_settings_revision: AgentRevisionNumber::INITIAL,
            operation_id: assignment_operation_id(scope, generation)
                .expect("the operation id derives"),
            assigned_at: AgentTimestampMillis::new(2),
        }
    }

    pub(super) fn handoff(
        scope: &AgentTaskScope,
        status: AgentTaskHandoffStatus,
    ) -> AgentTaskHandoff {
        AgentTaskHandoff {
            handoff: AgentHandoffId::new("handoff-1").expect("the handoff id is valid"),
            source_assignment: Box::new(assignment(scope, "support")),
            target: agent("billing"),
            target_generation: None,
            reason: "needs billing authority".to_string(),
            policy_revision: AgentRevisionNumber::INITIAL,
            context: Vec::new(),
            knowledge_spaces: BTreeSet::new(),
            read_capabilities: BTreeSet::new(),
            status,
            result_settled: false,
            recorded_at: AgentTimestampMillis::new(3),
            settled_at: None,
        }
    }

    pub(super) fn claim(status: AgentTaskTeamClaimStatus) -> AgentTaskTeamClaim {
        AgentTaskTeamClaim {
            claim: AgentTeamClaimId::new("claim-1").expect("the claim id is valid"),
            team: AgentTeamScope::new(
                TenantId::new("acme"),
                AgentTeamId::new("support-team").expect("the team id is valid"),
            )
            .expect("the team scope is valid"),
            member: agent("support"),
            epoch: 1,
            target_generation: None,
            status,
            result_settled: false,
            recorded_at: AgentTimestampMillis::new(3),
            settled_at: None,
        }
    }

    #[test]
    fn an_unassigned_task_reads_its_assignee() {
        let (_, task) = assigned_to_support();
        assert_eq!(task_lifecycle_agent(&task), Some(agent("support")));
    }

    #[test]
    fn an_assigned_task_reads_its_assignments_agent_not_its_assignee() {
        let (scope, mut task) = assigned_to_support();
        task.assignment = Some(assignment(&scope, "worker"));
        assert_eq!(task_lifecycle_agent(&task), Some(agent("worker")));
    }

    #[test]
    fn a_task_with_neither_reads_no_agent() {
        let (_, mut task) = assigned_to_support();
        task.assignee = None;
        assert_eq!(task_lifecycle_agent(&task), None);
    }

    #[test]
    fn a_terminal_task_reads_no_agent() {
        let (scope, mut task) = assigned_to_support();
        task.assignment = Some(assignment(&scope, "support"));
        task.status = AgentTaskStatus::Cancelled;
        assert_eq!(task_lifecycle_agent(&task), None);
    }

    #[test]
    fn a_task_with_a_marker_reads_no_agent() {
        let (scope, mut task) = assigned_to_support();
        task.assignment = Some(assignment(&scope, "support"));
        task.cancellation = Some(Box::new(AgentTaskCancellation {
            reason: AgentTaskTerminalReason::CancellationRequested {
                reason: "user".to_string(),
            },
            requested_at: AgentTimestampMillis::new(4),
        }));
        assert_eq!(task_lifecycle_agent(&task), None);
    }

    #[test]
    fn a_task_a_human_owns_reads_no_agent() {
        let (_, mut task) = assigned_to_support();
        task.definition = task
            .definition
            .clone()
            .with_ownership(AgentTaskOwnership::Human);
        assert_eq!(task_lifecycle_agent(&task), None);
    }

    #[test]
    fn a_pending_handoff_reads_no_agent_and_a_settled_one_does() {
        let (scope, mut task) = assigned_to_support();
        task.handoff = Some(Box::new(handoff(&scope, AgentTaskHandoffStatus::Initiated)));
        assert_eq!(task_lifecycle_agent(&task), None);

        task.handoff = Some(Box::new(handoff(
            &scope,
            AgentTaskHandoffStatus::Refused {
                code: "agent-not-active".to_string(),
            },
        )));
        assert_eq!(task_lifecycle_agent(&task), Some(agent("support")));
    }

    #[test]
    fn a_pending_claim_reads_no_agent_and_a_settled_one_does() {
        let (_, mut task) = assigned_to_support();
        task.team_claim = Some(Box::new(claim(AgentTaskTeamClaimStatus::Initiated)));
        assert_eq!(task_lifecycle_agent(&task), None);

        task.team_claim = Some(Box::new(claim(AgentTaskTeamClaimStatus::Accepted)));
        assert_eq!(task_lifecycle_agent(&task), Some(agent("support")));
    }

    // --- a handoff a goal's decision strands (issue #274) ------------------

    /// A goal decided for `reason`, from active.
    fn decided(reason: AgentGoalTerminalReason) -> AgentGoalState {
        let mut goal = agent_run_cap_tests::goal_state();
        let evaluation = reason.requires_evaluation().then(|| {
            Box::new(crate::goal::AgentGoalEvaluationRef {
                evaluator: AgentPolicyRef::new("ticket-evaluator")
                    .expect("the policy ref is valid"),
                criteria_revision: AgentRevisionNumber::INITIAL,
                evidence: None,
                digest: None,
                evaluation_id: None,
                method: None,
                evidence_items: Vec::new(),
            })
        });
        goal.decide(
            AgentGoalDecision {
                reason,
                evaluation,
                provenance: None,
                expected_status_revision: goal.status_revision(),
            },
            AgentTimestampMillis::new(5),
        )
        .expect("the goal is decided");
        goal
    }

    /// A task whose handoff waits for its target to be offered the task.
    fn handing_off(goal: Option<AgentGoalState>) -> (AgentTaskScope, AgentTask) {
        let (scope, mut task) = assigned_to_support();
        task.goal_state = goal.map(Box::new);
        task.handoff = Some(Box::new(handoff(&scope, AgentTaskHandoffStatus::Initiated)));
        (scope, task)
    }

    #[test]
    fn only_a_handoff_a_criteria_decision_strands_is_released() {
        let exhaustion = crate::budget::AgentBudgetExhaustion::new(
            crate::budget::AgentBudgetDimension::ModelCalls,
            10,
            10,
        );
        for (reason, released) in [
            (AgentGoalTerminalReason::CriteriaSatisfied, true),
            (AgentGoalTerminalReason::CriteriaNotMet, true),
            (
                AgentGoalTerminalReason::ExecutionFailed {
                    code: "tool-lost".to_string(),
                },
                true,
            ),
            (
                AgentGoalTerminalReason::BudgetExhausted { exhaustion },
                true,
            ),
            (
                AgentGoalTerminalReason::Stagnant {
                    trigger: crate::evaluation::AgentStagnationTrigger::NoProgress,
                    epochs: 3,
                },
                true,
            ),
            // These end the task itself, and its cancellation resolves the
            // handoff.
            (
                AgentGoalTerminalReason::CancellationRequested {
                    reason: "operator".to_string(),
                },
                false,
            ),
            (AgentGoalTerminalReason::RootTaskCancelled, false),
            (AgentGoalTerminalReason::Retired, false),
            (AgentGoalTerminalReason::DeadlineExpired, false),
            (AgentGoalTerminalReason::ScheduleExpired, false),
        ] {
            let code = reason.code();
            let (_, task) = handing_off(Some(decided(reason)));
            assert_eq!(handoff_stranded_by_goal(&task), released, "{code}");
        }
    }

    #[test]
    fn a_handoff_on_an_undecided_goal_is_not_stranded() {
        let active = agent_run_cap_tests::goal_state();
        let proposed =
            AgentGoalState::new(active.spec().clone(), false, AgentTimestampMillis::new(1));
        let mut waiting = active.clone();
        waiting
            .park(
                AgentGoalWaitReason::AdmissionSuspended,
                AgentTimestampMillis::new(4),
            )
            .expect("an active goal parks");
        for goal in [None, Some(proposed), Some(active), Some(waiting)] {
            let status = goal.as_ref().map(AgentGoalState::status);
            let (_, task) = handing_off(goal);
            assert!(!handoff_stranded_by_goal(&task), "{status:?}");
        }
    }

    #[test]
    fn a_handoff_that_is_settled_or_offered_is_not_stranded() {
        let goal = decided(AgentGoalTerminalReason::CriteriaNotMet);
        let (scope, mut task) = handing_off(Some(goal));
        assert!(handoff_stranded_by_goal(&task), "it waits");

        task.handoff
            .as_mut()
            .expect("the task hands off")
            .target_generation = Some(AgentAssignmentGeneration::new(2));
        assert!(!handoff_stranded_by_goal(&task), "its target was offered");

        task.handoff = Some(Box::new(handoff(
            &scope,
            AgentTaskHandoffStatus::Refused {
                code: "agent-not-active".to_string(),
            },
        )));
        assert!(!handoff_stranded_by_goal(&task), "it is settled");

        task.handoff = None;
        assert!(!handoff_stranded_by_goal(&task), "there is none");
    }

    // --- an idle continuous root (issue #236) -----------------------------

    fn wake_policy() -> AgentWakePolicy {
        let mut budget = AgentBudgetAllocation::unbounded();
        budget.set(crate::budget::AgentBudgetDimension::ModelCalls, Some(8));
        AgentWakePolicy::new([AgentWakeTriggerKind::DurableTimer], budget, Some(60_000))
            .expect("the policy is valid")
    }

    /// A continuous goal mode whose epochs go to `epoch_agent`, or with no
    /// epoch spec at all.
    pub(super) fn continuous_mode(epoch_agent: Option<&str>) -> AgentGoalMode {
        let provenance = AgentRevisionProvenance {
            principal: PrincipalRef {
                principal_type: "service".to_string(),
                principal_id: "test".to_string(),
                display_name: None,
            },
            accepted_at: AgentTimestampMillis::new(1),
            causation_id: AgentCausationId::new("cause-1"),
            audit_ref: AgentAuditEventId::new("audit-1"),
        };
        let (_, task) = assigned_to_support();
        AgentGoalMode::Continuous(Box::new(crate::goal::AgentContinuousGoalSpec {
            schedule_revision: ScheduleRevision::INITIAL,
            wake_policy: AgentWakePolicyRevision::initial(wake_policy(), provenance)
                .expect("the revision is valid"),
            health_condition: AgentPolicyRef::new("health").expect("the policy ref is valid"),
            epoch: epoch_agent.map(|assignee| {
                Box::new(AgentEpochSpec {
                    definition: task.definition.clone(),
                    assignee: agent(assignee),
                    observation_scope: None,
                })
            }),
        }))
    }

    /// A human-owned continuous root control task whose epochs go to
    /// `epoch-agent`, with an empty wake controller: nothing admitted.
    fn idle_control_root() -> AgentTask {
        let (_, mut task) = assigned_to_support();
        task.definition = task
            .definition
            .clone()
            .with_ownership(AgentTaskOwnership::Human);
        task.assignee = None;
        task.goal_mode = continuous_mode(Some("epoch-agent"));
        task.wake_controller = Some(AgentWakeControllerState::new());
        task
    }

    /// Admits one scheduled occurrence into `task`'s controller, which then
    /// lists it as active.
    fn admit_one(task: &mut AgentTask) {
        let binding = AgentWakeBinding::new(
            TenantId::new("acme"),
            AgentGoalId::new("nightly").expect("the goal id is valid"),
            ScheduleRevision::INITIAL,
            AgentWakeOccurrence::Scheduled {
                due_at: AgentTimestampMillis::new(1_000),
            },
            AgentWakeTriggerKind::DurableTimer,
            AgentTimestampMillis::new(1_000),
            AgentRevisionNumber::INITIAL,
        )
        .expect("the binding is valid");
        let controller = task
            .wake_controller
            .as_mut()
            .expect("the root has a controller");
        controller
            .admit(
                &wake_policy(),
                ScheduleRevision::INITIAL,
                binding,
                AgentTimestampMillis::new(1_010),
            )
            .expect("the occurrence admits");
        assert_eq!(controller.active().len(), 1, "the occurrence is active");
    }

    #[test]
    fn an_idle_control_root_names_its_epoch_agent() {
        let mut task = idle_control_root();
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            Some(agent("epoch-agent"))
        );
        task.wake_controller = None;
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            Some(agent("epoch-agent")),
            "a root with no controller is idle"
        );
    }

    #[test]
    fn an_active_occurrence_names_no_agent() {
        let mut task = idle_control_root();
        admit_one(&mut task);
        assert_eq!(idle_continuous_epoch_agent(&task), None);
    }

    #[test]
    fn an_ended_or_marked_root_names_no_agent() {
        let mut task = idle_control_root();
        task.status = AgentTaskStatus::Cancelled;
        assert_eq!(idle_continuous_epoch_agent(&task), None);

        let mut task = idle_control_root();
        task.cancellation = Some(Box::new(AgentTaskCancellation {
            reason: AgentTaskTerminalReason::CancellationRequested {
                reason: "user".to_string(),
            },
            requested_at: AgentTimestampMillis::new(4),
        }));
        assert_eq!(idle_continuous_epoch_agent(&task), None);
    }

    #[test]
    fn a_root_without_an_epoch_spec_names_no_agent() {
        let (_, task) = assigned_to_support();
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            None,
            "a task that is not continuous"
        );

        let mut task = idle_control_root();
        task.goal_mode = continuous_mode(None);
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            None,
            "a continuous root with no epoch spec"
        );
    }

    #[test]
    fn a_control_roots_assignee_is_not_an_agent_already_read() {
        // A human-owned root may carry an assignee, but the settle pass's
        // terminated-agent step reads none for a task that is not
        // agent-owned, so its epoch agent is read here even when it is that
        // assignee.
        let mut task = idle_control_root();
        task.assignee = Some(agent("epoch-agent"));
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            Some(agent("epoch-agent"))
        );
    }

    #[test]
    fn a_root_whose_gate_is_closed_names_no_agent() {
        // A retired or expired gate admits no epoch again, so the epoch
        // agent no longer bears on the root: it is left to its own
        // completion path.
        let mut task = idle_control_root();
        task.wake_controller
            .as_mut()
            .expect("the root has a controller")
            .retire_by_policy();
        assert_eq!(idle_continuous_epoch_agent(&task), None);
        assert_eq!(continuous_epoch_agent(&task), None);
    }

    // --- an epoch definition must be agent-owned (issue #238) --------------

    /// `task` with its epoch spec's definition owned by `ownership`.
    fn with_epoch_ownership(mut task: AgentTask, ownership: AgentTaskOwnership) -> AgentTask {
        if let AgentGoalMode::Continuous(spec) = &mut task.goal_mode {
            let epoch = spec.epoch.as_mut().expect("the root has an epoch spec");
            epoch.definition = epoch.definition.clone().with_ownership(ownership);
        }
        task
    }

    #[test]
    fn a_human_owned_epoch_is_named() {
        let task = with_epoch_ownership(idle_control_root(), AgentTaskOwnership::Human);
        assert_eq!(
            human_owned_epoch(&task).map(|definition| definition.definition_id.clone()),
            Some(task.definition.definition_id.clone())
        );
    }

    #[test]
    fn an_agent_owned_epoch_is_not_named() {
        let task = with_epoch_ownership(idle_control_root(), AgentTaskOwnership::Agent);
        assert!(human_owned_epoch(&task).is_none());
    }

    #[test]
    fn a_missing_epoch_spec_is_left_to_epoch_undefined() {
        let mut task = idle_control_root();
        task.goal_mode = continuous_mode(None);
        assert!(human_owned_epoch(&task).is_none());
    }

    #[test]
    fn a_finite_task_is_not_named() {
        let (_, task) = assigned_to_support();
        assert!(human_owned_epoch(&task).is_none());
    }

    #[test]
    fn an_agent_owned_root_names_only_a_distinct_epoch_agent() {
        // Assigned to `support`: its own agent is the assignment's.
        let (scope, mut task) = assigned_to_support();
        task.assignment = Some(assignment(&scope, "support"));
        task.wake_controller = Some(AgentWakeControllerState::new());
        task.goal_mode = continuous_mode(Some("support"));
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            None,
            "the settle pass already reads its own agent"
        );
        task.goal_mode = continuous_mode(Some("specialist"));
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            Some(agent("specialist"))
        );

        // Unassigned, its assignee `support`: the same.
        let (_, mut task) = assigned_to_support();
        task.wake_controller = Some(AgentWakeControllerState::new());
        task.goal_mode = continuous_mode(Some("support"));
        assert_eq!(idle_continuous_epoch_agent(&task), None);
        task.goal_mode = continuous_mode(Some("specialist"));
        assert_eq!(
            idle_continuous_epoch_agent(&task),
            Some(agent("specialist"))
        );
    }
}

#[cfg(test)]
mod work_hold_order_tests {
    //! Where a deployment's hold sits in the assignment decision (issue
    //! #305): after the exhausted limit, which resolves a pending handoff or
    //! board claim whatever the gate said. The task asks no gate once its
    //! assignments are spent, so no flow brings a hold to an exhausted task
    //! except a write that lands between the ask and the decision; only a
    //! direct call can pin the order.

    use super::lifecycle_agent_tests::{assigned_to_support, claim, handoff};
    use super::*;

    /// Readiness that admits `agent` for every path, a claim included.
    fn admitting(agent: &str) -> AgentAssignmentReadiness {
        AgentAssignmentReadiness {
            status: Some(AgentLifecycleStatus::Active),
            definition_revision: Some(AgentRevisionNumber::INITIAL),
            settings_revision: Some(AgentRevisionNumber::INITIAL),
            permits_task_definition: true,
            permits_operation_class: true,
            declares_required_skills: true,
            permits_team_coordination: true,
            admission_refusal: None,
            ..AgentAssignmentReadiness::not_instantiated(
                AgentId::new(agent).expect("the agent id is valid"),
            )
        }
    }

    /// `task` in its state, with every assignment it may take spent.
    fn exhausted(scope: AgentTaskScope, mut task: AgentTask) -> AgentTaskState {
        task.assignments = task.definition.limits.max_assignments;
        assert!(task.awaits_assignment());
        let mut state = AgentTaskState::uncreated(scope, AgentTimestampMillis::new(1));
        state.task = Some(task);
        state
    }

    fn held() -> AgentWorkAnswer {
        AgentWorkAnswer::Hold("monthly-allowance".to_string())
    }

    #[test]
    fn a_hold_on_an_exhausted_handoff_resolves_it_exhausted() {
        let (scope, mut task) = assigned_to_support();
        task.handoff = Some(Box::new(handoff(&scope, AgentTaskHandoffStatus::Initiated)));
        task.assignee = Some(AgentId::new("billing").expect("the agent id is valid"));
        let mut state = exhausted(scope, task);

        decide_assignment(
            &mut state,
            &admitting("billing"),
            &held(),
            AgentTimestampMillis::new(5),
        )
        .expect("the decision applies");

        let task = state.task.expect("the task exists");
        assert_eq!(
            task.handoff.expect("the transfer stands").status,
            AgentTaskHandoffStatus::Refused {
                code: "handoff-assignments-exhausted".to_string()
            }
        );
        assert!(task.last_refusal.is_none());
    }

    #[test]
    fn a_hold_on_an_exhausted_claim_resolves_it_exhausted() {
        let (scope, mut task) = assigned_to_support();
        task.team_claim = Some(Box::new(claim(AgentTaskTeamClaimStatus::Initiated)));
        let mut state = exhausted(scope, task);

        decide_assignment(
            &mut state,
            &admitting("support"),
            &held(),
            AgentTimestampMillis::new(5),
        )
        .expect("the decision applies");

        let task = state.task.expect("the task exists");
        assert_eq!(
            task.team_claim.expect("the claim stands").status,
            AgentTaskTeamClaimStatus::Refused {
                code: "team-claim-assignments-exhausted".to_string()
            }
        );
        assert!(task.last_refusal.is_none());
    }
}

#[cfg(test)]
mod wake_wait_tests {
    //! The wake wait's derived identity (issue #225): stored nowhere, so the
    //! park and its resolution must derive the same id from the same inputs
    //! and different ids from anything that names a different wait.

    use super::*;

    const PARENT: &str = "00-6cf7651916cd43dd8448eb211c803201-c7ad6b7169203401-01";

    fn scope(task: &str) -> AgentTaskScope {
        AgentTaskScope::new(
            TenantId::new("acme"),
            AgentTaskId::new(task).expect("the task id is valid"),
        )
        .expect("the scope is valid")
    }

    fn traced() -> AgentTelemetryContext {
        AgentTelemetryContext {
            trace_parent: Some(PARENT.to_string()),
            ..AgentTelemetryContext::default()
        }
    }

    #[test]
    fn the_wake_wait_identity_is_stable_for_the_same_inputs() {
        let first = wake_wait_span_identity(&scope("root"), &traced(), 3);
        let second = wake_wait_span_identity(&scope("root"), &traced(), 3);
        assert!(first.is_some(), "a traced root derives an identity");
        assert_eq!(first, second);
    }

    #[test]
    fn two_roots_under_one_context_derive_different_identities() {
        let one = wake_wait_span_identity(&scope("root-a"), &traced(), 0);
        let other = wake_wait_span_identity(&scope("root-b"), &traced(), 0);
        assert_ne!(
            one.map(|context| context.span_id),
            other.map(|context| context.span_id),
            "two roots created inside one request must not share a park id"
        );
    }

    #[test]
    fn the_next_admission_count_derives_a_different_identity() {
        let now = wake_wait_span_identity(&scope("root"), &traced(), 3);
        let next = wake_wait_span_identity(&scope("root"), &traced(), 4);
        assert_ne!(
            now.map(|context| context.span_id),
            next.map(|context| context.span_id)
        );
    }

    #[test]
    fn an_untraced_root_derives_no_identity() {
        assert_eq!(
            wake_wait_span_identity(&scope("root"), &AgentTelemetryContext::default(), 0),
            None
        );
    }
}

#[cfg(test)]
mod agent_run_cap_tests {
    //! Where the cap an assigned run's escrow records can bind, one row per
    //! arm of [`agent_run_cap`] (issue #257), and how the agent's figure
    //! composes with the deployment's and whose the cap is (issue #305).
    //! Every flow that reaches it debits a first grant first, and in most of
    //! them the first grant is already the cap's figure, so only a direct
    //! call can pin each arm.

    use super::*;
    use crate::definition::AgentPolicyRef;
    use crate::goal::{
        AgentGoalCriteria, AgentGoalExhaustionPolicy, AgentGoalObjective, AgentGoalSpec,
    };
    use rakka_agent_workflow::{AgentAuditEventId, PrincipalRef};

    /// An active goal record. The cap reads only whether the task holds one.
    pub(super) fn goal_state() -> AgentGoalState {
        let principal = PrincipalRef {
            principal_type: "user".to_string(),
            principal_id: "owner".to_string(),
            display_name: None,
        };
        let spec = AgentGoalSpec {
            owner: principal.clone(),
            objective: AgentGoalObjective {
                artifact: None,
                summary: "resolve one ticket".to_string(),
            },
            criteria: AgentGoalCriteria {
                source: AgentGoalCriteriaSource::Policy(
                    AgentPolicyRef::new("ticket-resolved").expect("the policy ref is valid"),
                ),
                revision: AgentRevisionNumber::INITIAL,
                digest: None,
            },
            priority: None,
            deadline: None,
            cancellation: None,
            allocation: AgentBudgetAllocation::unbounded(),
            limits: AgentBudgetLimits::unbounded(),
            delegation: None,
            fan_in: None,
            exhaustion: AgentGoalExhaustionPolicy::default(),
            allowed_skills: BTreeSet::new(),
            allowed_tools: BTreeSet::new(),
            allowed_workflows: BTreeSet::new(),
            knowledge_spaces: BTreeSet::new(),
            environments: BTreeSet::new(),
            evaluator: None,
            required_evidence: BTreeSet::new(),
            escalation: None,
            terminal_decision: None,
            stagnation: None,
            stagnation_policy: AgentGoalStagnationPolicy::default(),
            settings_revision: None,
            policy_revision: None,
        };
        let provenance = AgentRevisionProvenance {
            principal,
            accepted_at: AgentTimestampMillis::new(1),
            causation_id: AgentCausationId::new("cause-1"),
            audit_ref: AgentAuditEventId::new("audit-1"),
        };
        let revision =
            AgentGoalSpecRevision::initial(spec, provenance).expect("the goal spec is valid");
        AgentGoalState::new(revision, true, AgentTimestampMillis::new(1))
    }

    /// One case, in tool calls alone: every other dimension is unbounded
    /// everywhere, so only this one can bind.
    struct Row {
        name: &'static str,
        /// The agent's figure.
        agent: Option<u32>,
        /// The task definition's per-run request, when it declares one.
        asked: Option<u64>,
        /// The task's ledger allocation.
        ledger: Option<u64>,
        /// The task definition's ceiling.
        ceiling: Option<u32>,
        /// Whether the task holds a goal, whose ledger a resume can widen.
        goal: bool,
        /// The cap recorded, if any.
        cap: Option<u64>,
    }

    const ROWS: [Row; 11] = [
        Row {
            name: "the agent sets no figure",
            agent: None,
            asked: None,
            ledger: Some(20),
            ceiling: Some(20),
            goal: false,
            cap: None,
        },
        Row {
            name: "the task asks none for its runs",
            agent: Some(3),
            asked: Some(0),
            ledger: Some(20),
            ceiling: Some(20),
            goal: false,
            cap: None,
        },
        Row {
            name: "the task asks less than the figure of a wider ledger",
            agent: Some(3),
            asked: Some(1),
            ledger: Some(20),
            ceiling: Some(20),
            goal: false,
            cap: Some(3),
        },
        Row {
            name: "the task asks exactly the figure of a wider ledger",
            agent: Some(3),
            asked: Some(3),
            ledger: Some(20),
            ceiling: Some(20),
            goal: false,
            cap: Some(3),
        },
        Row {
            name: "the ledger is unbounded",
            agent: Some(3),
            asked: None,
            ledger: None,
            ceiling: None,
            goal: false,
            cap: Some(3),
        },
        Row {
            name: "a plain ledger holds exactly the figure",
            agent: Some(3),
            asked: None,
            ledger: Some(3),
            ceiling: Some(3),
            goal: false,
            cap: None,
        },
        Row {
            name: "a plain ledger below the figure, under a wider definition ceiling",
            agent: Some(3),
            asked: None,
            ledger: Some(2),
            ceiling: Some(20),
            goal: false,
            cap: None,
        },
        Row {
            name: "a goal's ledger below the figure, under a wider definition ceiling",
            agent: Some(3),
            asked: None,
            ledger: Some(2),
            ceiling: Some(20),
            goal: true,
            cap: Some(3),
        },
        Row {
            name: "a goal's ledger below the figure, under no definition ceiling",
            agent: Some(3),
            asked: None,
            ledger: Some(2),
            ceiling: None,
            goal: true,
            cap: Some(3),
        },
        Row {
            name: "a goal's ledger below the figure, under a definition ceiling at it",
            agent: Some(3),
            asked: None,
            ledger: Some(2),
            ceiling: Some(3),
            goal: true,
            cap: None,
        },
        Row {
            name: "a goal's ledger wider than the figure and than its definition ceiling",
            agent: Some(3),
            asked: None,
            ledger: Some(20),
            ceiling: Some(2),
            goal: true,
            cap: Some(3),
        },
    ];

    fn tool_calls(limit: Option<u64>) -> AgentBudgetAllocation {
        AgentBudgetAllocation {
            tool_calls: limit,
            ..AgentBudgetAllocation::unbounded()
        }
    }

    fn ceilings(limit: Option<u32>) -> AgentBudgetCeilings {
        AgentBudgetCeilings {
            max_tool_calls: limit,
            ..AgentBudgetCeilings::unbounded()
        }
    }

    #[test]
    fn the_cap_is_recorded_exactly_where_the_agents_figure_can_bind() {
        for row in ROWS {
            let (_, mut task) = super::lifecycle_agent_tests::assigned_to_support();
            let mut definition = task.definition.clone().with_budgets(ceilings(row.ceiling));
            if let Some(asked) = row.asked {
                definition = definition.with_run_allocation(tool_calls(Some(asked)));
            }
            task.definition = definition;
            task.escrow = AgentEscrowLedger::new(AgentBudgetGrant::new(
                tool_calls(row.ledger),
                AgentBudgetLimits::unbounded(),
            ));
            task.goal_state = row.goal.then(|| Box::new(goal_state()));
            let mut readiness = AgentAssignmentReadiness::not_instantiated(
                AgentId::new("support").expect("the agent id is valid"),
            );
            readiness.budgets = ceilings(row.agent);

            assert_eq!(
                agent_run_cap(&task, &readiness.budgets, None).map(|(cap, _)| cap),
                row.cap.map(|cap| tool_calls(Some(cap))),
                "{}",
                row.name
            );
        }
    }

    /// One composition case, in tool calls alone, on a plain ledger whose
    /// allocation and definition ceiling are `ledger`.
    struct Composed {
        name: &'static str,
        /// The agent's figure.
        agent: Option<u32>,
        /// The deployment's figure, when the gate said start under one.
        deployment: Option<u32>,
        /// The task's ledger allocation and definition ceiling.
        ledger: Option<u32>,
        /// The cap recorded, and whose figure it is.
        cap: Option<(u64, AgentRunCapBinder)>,
    }

    const COMPOSED: [Composed; 7] = [
        Composed {
            name: "only the agent sets a figure",
            agent: Some(3),
            deployment: None,
            ledger: None,
            cap: Some((3, AgentRunCapBinder::Agent)),
        },
        Composed {
            name: "only the deployment sets a figure",
            agent: None,
            deployment: Some(3),
            ledger: None,
            cap: Some((3, AgentRunCapBinder::Deployment)),
        },
        Composed {
            name: "the agent's figure is the smaller",
            agent: Some(3),
            deployment: Some(5),
            ledger: None,
            cap: Some((3, AgentRunCapBinder::Agent)),
        },
        Composed {
            name: "the deployment's figure is the smaller",
            agent: Some(5),
            deployment: Some(3),
            ledger: None,
            cap: Some((3, AgentRunCapBinder::Deployment)),
        },
        Composed {
            name: "the figures are equal",
            agent: Some(3),
            deployment: Some(3),
            ledger: None,
            cap: Some((3, AgentRunCapBinder::Both)),
        },
        Composed {
            name: "the deployment's figure binds under a ledger the agent's would not",
            agent: Some(30),
            deployment: Some(3),
            ledger: Some(20),
            cap: Some((3, AgentRunCapBinder::Deployment)),
        },
        Composed {
            name: "neither binds under a ledger at the smaller figure",
            agent: Some(30),
            deployment: Some(20),
            ledger: Some(20),
            cap: None,
        },
    ];

    /// The cap is the smaller of the agent's and the deployment's figures,
    /// whether it can bind is asked of that figure, and the binder says whose
    /// it is (issue #305).
    #[test]
    fn the_cap_takes_the_smaller_figure_and_says_whose_it_is() {
        for row in COMPOSED {
            let (_, mut task) = super::lifecycle_agent_tests::assigned_to_support();
            task.definition = task.definition.clone().with_budgets(ceilings(row.ledger));
            task.escrow = AgentEscrowLedger::new(AgentBudgetGrant::new(
                tool_calls(row.ledger.map(u64::from)),
                AgentBudgetLimits::unbounded(),
            ));
            task.goal_state = None;
            let deployment = row.deployment.map(|figure| ceilings(Some(figure)));

            assert_eq!(
                agent_run_cap(&task, &ceilings(row.agent), deployment.as_ref()),
                row.cap.map(|(figure, binder)| (
                    tool_calls(Some(figure)),
                    BTreeMap::from([(AgentBudgetDimension::ToolCalls, binder)]),
                )),
                "{}",
                row.name
            );
        }
    }
}
